from __future__ import annotations

import asyncio
import socket
import struct
import sys
from dataclasses import dataclass, field
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from repid._utils._typing import override
from repid.connections.amqp._uamqp._encode import performative_to_bytes
from repid.connections.amqp._uamqp.outcomes import Accepted
from repid.connections.amqp._uamqp.performatives import (
    CloseFrame,
    DispositionFrame,
    EmptyFrame,
    FlowFrame,
    OpenFrame,
    SASLMechanism,
)
from repid.connections.amqp.protocol import transport as transport_module
from repid.connections.amqp.protocol.events import EventEmitter
from repid.connections.amqp.protocol.transport import (
    AMQP_HEADER,
    SASL_HEADER,
    AmqpTransport,
    ConnectionClosedError,
    ConnectionTimeoutError,
    FrameError,
    IdleTimeoutError,
    TransportConfig,
    TransportError,
)

from .utils import FakeStreamReader, FakeStreamWriter


@dataclass(slots=True)
class RecordingWriter(FakeStreamWriter):
    writes: list[bytes] = field(default_factory=list)

    @override
    def write(self, data: bytes | bytearray | memoryview) -> None:
        self.writes.append(bytes(data))
        FakeStreamWriter.write(self, data)


def _connected_transport(writer: FakeStreamWriter) -> AmqpTransport:
    transport = AmqpTransport(TransportConfig(host="h", port=5672))
    transport.set_frame_size_limits(inbound=1 << 20, outbound=1 << 20)
    transport._writer = writer  # pyrefly: ignore[bad-assignment]
    return transport


def _disposition(delivery_id: int) -> DispositionFrame:
    return DispositionFrame(
        role=True,
        first=delivery_id,
        last=delivery_id,
        settled=True,
        state=Accepted(),
    )


def _encoded(*frames: DispositionFrame | FlowFrame) -> bytes:
    return b"".join(performative_to_bytes(frame, 0) for frame in frames)


async def test_amqp_transport_exchange_updates_diagnostics() -> None:
    frame = EmptyFrame()
    encoded = performative_to_bytes(frame, 3)
    reader = FakeStreamReader(bytearray(encoded))
    writer = FakeStreamWriter()
    transport = AmqpTransport(TransportConfig(host="broker.example", port=5673))
    transport.set_events(EventEmitter())

    with patch.object(
        asyncio,
        "open_connection",
        new_callable=AsyncMock,
        return_value=(reader, writer),
    ) as connect:
        await transport.connect()
        connect.assert_awaited_once_with(transport.host, transport.port, ssl=None)
        await transport.send_performative(3, frame)
        channel, response = await transport.read_frame()

    assert channel == 3
    assert isinstance(response, EmptyFrame)
    assert bytes(writer.data) == encoded
    assert transport.metrics.bytes_sent == transport.metrics.bytes_received == len(encoded)
    assert transport.metrics.frames_sent == transport.metrics.frames_received == 1
    assert transport.metrics.last_read_time > 0
    assert transport.metrics.last_write_time > 0
    await transport.close()
    assert writer.closed


async def test_amqp_transport_read_exactly_not_connected() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    with pytest.raises(ConnectionClosedError, match="Not connected"):
        await transport.read_exactly(8)


async def test_amqp_transport_write_not_connected() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    with pytest.raises(ConnectionClosedError, match="Not connected"):
        await transport.write(b"data")


async def test_amqp_transport_read_frame_not_connected() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    with pytest.raises(ConnectionClosedError, match="Not connected"):
        await transport.read_frame()


async def test_amqp_transport_send_performative_not_connected() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    with pytest.raises(ConnectionClosedError, match="Not connected"):
        await transport.send_performative(channel=0, performative=OpenFrame(container_id="test"))


def test_amqp_transport_validate_amqp_header() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    assert transport.validate_amqp_header(AMQP_HEADER) is True

    assert transport.validate_amqp_header(b"INVALID\x00") is False


def test_amqp_transport_validate_sasl_header() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    assert transport.validate_sasl_header(SASL_HEADER) is True

    assert transport.validate_sasl_header(b"INVALID\x00") is False


async def test_amqp_transport_context_manager_connect_failure() -> None:
    config = TransportConfig(host="localhost", port=5672, connect_timeout=0.01)

    with (
        patch.object(asyncio, "open_connection", side_effect=OSError("connection refused")),
        pytest.raises(TransportError, match="Could not connect"),
    ):
        async with AmqpTransport(config):
            pass


async def test_amqp_transport_context_manager_success() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    mock_reader = AsyncMock()
    mock_writer = MagicMock(close=MagicMock(), wait_closed=AsyncMock())

    async def mock_connect() -> None:
        transport._reader = mock_reader
        transport._writer = mock_writer

    with patch.object(transport, "connect", mock_connect):
        async with transport as t:
            assert t is transport
            assert transport._reader is mock_reader
            assert transport._writer is mock_writer

        mock_writer.close.assert_called_once()
        mock_writer.wait_closed.assert_called_once()


async def test_amqp_transport_read_frame_incomplete_header() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    mock_reader = AsyncMock()
    mock_reader.readexactly.side_effect = asyncio.IncompleteReadError(b"", 8)

    transport._reader = mock_reader

    with pytest.raises(ConnectionClosedError, match="Connection closed by server"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_invalid_size() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    mock_reader = AsyncMock()
    # Frame size 7 is invalid: it must cover the 8-byte header
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 7, 2, 0, 0)

    transport._reader = mock_reader

    with pytest.raises(FrameError, match="Invalid frame size"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_rejects_invalid_doff() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    mock_reader = AsyncMock()
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 8, 1, 0, 0)
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="data offset"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_rejects_size_smaller_than_doff() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    mock_reader = AsyncMock()
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 8, 3, 0, 0)
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="smaller than data offset"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_rejects_unknown_frame_type() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    mock_reader = AsyncMock()
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 8, 2, 2, 0)
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="Unknown frame type"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_rejects_oversized_frame() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    transport.set_max_frame_size(512)
    mock_reader = AsyncMock()
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 513, 2, 0, 0)
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="Frame too large"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_uses_inbound_limit() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    transport.set_frame_size_limits(inbound=2048, outbound=512)
    mock_reader = AsyncMock()
    mock_reader.readexactly.side_effect = [
        struct.pack(">IBBH", 1024, 2, 0, 0),
        asyncio.IncompleteReadError(b"", 1016),
    ]
    transport._reader = mock_reader

    with pytest.raises(ConnectionClosedError, match="Connection closed mid-frame"):
        await transport.read_frame()


async def test_amqp_transport_send_performative_uses_outbound_limit() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    transport.set_frame_size_limits(inbound=4096, outbound=512)

    with pytest.raises(FrameError, match="Frame too large"):
        await transport.send_performative(0, OpenFrame(container_id="x" * 600))


async def test_amqp_transport_read_frame_incomplete_body() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    mock_reader = AsyncMock()
    mock_reader.readexactly.side_effect = [
        struct.pack(">IBBH", 16, 2, 0, 0),  # Header
        asyncio.IncompleteReadError(b"", 8),  # Body incomplete
    ]

    transport._reader = mock_reader

    with pytest.raises(ConnectionClosedError, match="Connection closed mid-frame"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_empty_body() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    open_frame = OpenFrame(container_id="test")
    frame_bytes = performative_to_bytes(open_frame, channel=0)

    mock_reader = AsyncMock()
    header = frame_bytes[:8]
    body = frame_bytes[8:]

    mock_reader.readexactly.side_effect = [
        header,
        body,
    ]

    transport._reader = mock_reader

    channel, performative = await transport.read_frame()
    assert channel == 0
    assert isinstance(performative, OpenFrame)


async def test_amqp_transport_read_frame_header_only() -> None:
    config = TransportConfig(host="localhost", port=5672)
    transport = AmqpTransport(config)

    mock_reader = AsyncMock()
    mock_reader.readexactly.return_value = struct.pack(">IBBH", 8, 2, 0, 0)

    transport._reader = mock_reader

    channel, performative = await transport.read_frame()
    assert channel == 0
    assert isinstance(performative, EmptyFrame)


async def test_amqp_transport_read_frame_rejects_sasl_in_amqp_frame() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    frame_bytes = performative_to_bytes(
        SASLMechanism(sasl_server_mechanisms=["ANONYMOUS"]),
        channel=0,
    )
    frame_bytes = frame_bytes[:5] + b"\x00" + frame_bytes[6:]
    mock_reader = AsyncMock()
    mock_reader.readexactly.side_effect = [frame_bytes[:8], frame_bytes[8:]]
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="SASL performative received in AMQP frame"):
        await transport.read_frame()


async def test_amqp_transport_read_frame_rejects_amqp_in_sasl_frame() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    frame_bytes = performative_to_bytes(OpenFrame(container_id="test"), channel=0)
    frame_bytes = frame_bytes[:5] + b"\x01" + frame_bytes[6:]
    mock_reader = AsyncMock()
    mock_reader.readexactly.side_effect = [frame_bytes[:8], frame_bytes[8:]]
    transport._reader = mock_reader

    with pytest.raises(FrameError, match="AMQP performative received in SASL frame"):
        await transport.read_frame()


@patch.object(asyncio, "open_connection", new=AsyncMock(side_effect=TimeoutError))
async def test_transport_connect_timeout() -> None:
    config = TransportConfig(host="localhost", port=5672, connect_timeout=0.01)
    transport = AmqpTransport(config)

    with pytest.raises(ConnectionTimeoutError, match="Connection timed out"):
        await transport.connect()


async def test_pending_frame_is_never_sent_on_reconnected_transport() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    old_writer = MagicMock()
    new_writer = MagicMock()
    transport._writer = old_writer

    async with transport._write_lock:
        task = asyncio.create_task(transport.send_performative(1, EmptyFrame()))
        await asyncio.sleep(0)
        transport._writer = new_writer

    with pytest.raises(ConnectionClosedError, match="Not connected"):
        await task
    old_writer.write.assert_not_called()
    new_writer.write.assert_not_called()


@patch.object(
    asyncio,
    "open_connection",
    new=AsyncMock(
        side_effect=socket.gaierror(socket.EAI_NONAME, "Name or service not known"),
    ),
)
async def test_transport_connect_error() -> None:
    config = TransportConfig(
        host="invalid.host.that.does.not.exist",
        port=5672,
        connect_timeout=1.0,
    )
    transport = AmqpTransport(config)

    with pytest.raises(TransportError, match="Could not connect"):
        await transport.connect()


async def test_transport_connect_read_write_and_decode() -> None:
    writer = FakeStreamWriter()
    frame = performative_to_bytes(OpenFrame(container_id="x"), 1)
    reader = FakeStreamReader(bytearray(AMQP_HEADER + frame))

    async def fake_open_connection(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
        return reader, writer

    with patch.object(asyncio, "open_connection", fake_open_connection):
        transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
        await transport.connect()

        await transport.send_amqp_header()
        assert writer.data == AMQP_HEADER
        await transport.send_sasl_header()
        assert writer.data.endswith(SASL_HEADER)

        header = await transport.read_protocol_header()
        assert header == AMQP_HEADER

        channel, performative = await transport.read_frame()
        assert channel == 1
        assert isinstance(performative, OpenFrame)

        await transport.send_performative(1, CloseFrame())
        assert transport.metrics.frames_sent == 1

        await transport.close()
        assert transport.is_connected is False


async def test_transport_errors() -> None:
    async def fake_timeout(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
        raise TimeoutError

    with patch.object(asyncio, "open_connection", fake_timeout):
        transport = AmqpTransport(
            TransportConfig(host="localhost", port=5672, connect_timeout=0.01),
        )
        with pytest.raises(ConnectionTimeoutError):
            await transport.connect()

        with (
            patch.object(transport, "_reader", FakeStreamReader(bytearray(b"abc"))),
            pytest.raises(ConnectionClosedError),
        ):
            await transport.read_exactly(10)


def test_amqp_transport_keepalive_linux() -> None:
    config = TransportConfig(
        host="localhost",
        port=5672,
        tcp_keepalive_idle=60,
        tcp_keepalive_interval=10,
        tcp_keepalive_count=3,
    )
    transport = AmqpTransport(config)

    mock_socket = Mock()
    mock_writer = FakeStreamWriter()

    with (
        patch.object(transport, "_writer", mock_writer),
        patch.object(mock_writer, "get_extra_info", Mock(return_value=mock_socket)),
        patch.object(sys, "platform", "linux"),
        patch.object(socket, "SOL_SOCKET", 1, create=True),
        patch.object(socket, "SO_KEEPALIVE", 2, create=True),
        patch.object(socket, "IPPROTO_TCP", 6, create=True),
        patch.object(socket, "TCP_KEEPIDLE", 4, create=True),
        patch.object(socket, "TCP_KEEPINTVL", 5, create=True),
        patch.object(socket, "TCP_KEEPCNT", 6, create=True),
    ):
        transport._configure_keepalive()

        assert mock_socket.setsockopt.call_count >= 4


def test_amqp_transport_keepalive_darwin() -> None:
    config = TransportConfig(
        host="localhost",
        port=5672,
        tcp_keepalive_idle=60,
    )
    transport = AmqpTransport(config)

    mock_socket = Mock()
    mock_writer = FakeStreamWriter()

    with (
        patch.object(transport, "_writer", mock_writer),
        patch.object(mock_writer, "get_extra_info", Mock(return_value=mock_socket)),
        patch.object(sys, "platform", "darwin"),
        patch.object(socket, "SOL_SOCKET", 1, create=True),
        patch.object(socket, "SO_KEEPALIVE", 2, create=True),
        patch.object(socket, "IPPROTO_TCP", 6, create=True),
        patch.object(socket, "TCP_KEEPALIVE", 16, create=True),
    ):
        transport._configure_keepalive()

        assert mock_socket.setsockopt.call_count >= 2


def test_amqp_transport_keepalive_no_socket() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    mock_writer = FakeStreamWriter()

    with (
        patch.object(transport, "_writer", mock_writer),
        patch.object(mock_writer, "get_extra_info", Mock(return_value=None)),
    ):
        transport._configure_keepalive()


async def test_transport_connect_without_keepalive_and_close_twice() -> None:
    writer = FakeStreamWriter()
    reader = FakeStreamReader(bytearray())

    async def fake_open_connection(*_args: Any, **_kwargs: Any) -> tuple[Any, Any]:
        return reader, writer

    transport = AmqpTransport(TransportConfig(host="localhost", port=5672, tcp_keepalive=False))
    with (
        patch.object(asyncio, "open_connection", fake_open_connection),
        patch.object(transport, "_configure_keepalive") as configure,
    ):
        await transport.connect()

    configure.assert_not_called()
    await transport.close()
    # Closing again finds no writer and does nothing.
    await transport.close()
    assert transport.is_connected is False


def test_amqp_transport_keepalive_other_platform_only_enables_keepalive() -> None:
    transport = AmqpTransport(TransportConfig(host="localhost", port=5672))
    mock_socket = Mock()
    mock_writer = FakeStreamWriter()

    with (
        patch.object(transport, "_writer", mock_writer),
        patch.object(mock_writer, "get_extra_info", Mock(return_value=mock_socket)),
        patch.object(sys, "platform", "win32"),
    ):
        transport._configure_keepalive()

    mock_socket.setsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)


async def test_amqp_transport_idle_timeout_when_no_frame_arrives() -> None:
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=0.01))
    silence = asyncio.Event()

    async def wait_forever(_n: int) -> bytes:
        await silence.wait()
        raise AssertionError("unreachable")

    reader = MagicMock()
    reader.readexactly.side_effect = wait_forever
    transport._reader = reader

    with pytest.raises(IdleTimeoutError, match=r"No data received for 0\.01s"):
        await transport.read_frame()


async def test_amqp_transport_large_frame_trickling_in_is_not_idle() -> None:
    body = performative_to_bytes(
        OpenFrame(container_id="c", properties={"pad": "x" * 200_000}),
    )[8:]
    frame = struct.pack(">IBBH", 8 + len(body), 2, 0, 0) + body
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=0.05))
    transport.set_frame_size_limits(inbound=len(frame), outbound=len(frame))
    source = FakeStreamReader(bytearray(frame))
    chunk_sizes: list[int] = []

    async def slow_but_steady(n: int) -> bytes:
        # Each chunk arrives inside the idle timeout, but the whole frame takes longer.
        await asyncio.sleep(0.02)
        chunk_sizes.append(n)
        return await source.readexactly(n)

    reader = MagicMock()
    reader.readexactly.side_effect = slow_but_steady
    transport._reader = reader

    channel, performative = await transport.read_frame()

    assert channel == 0
    assert isinstance(performative, OpenFrame)
    assert len(chunk_sizes) >= 4  # header plus a body split into 64 KiB pieces


async def test_amqp_transport_writes_frames_of_one_cycle_together() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    frames = [_disposition(delivery_id) for delivery_id in range(3)]

    for frame in frames:
        await transport.send_performative(0, frame)

    # The first frame of a cycle goes out at once; the rest wait for the cycle to end.
    assert writer.writes == [_encoded(frames[0])]
    await asyncio.sleep(0)
    assert writer.writes == [_encoded(frames[0]), _encoded(frames[1], frames[2])]
    assert transport.metrics.frames_sent == 3

    # A new cycle starts over with an immediate write.
    await transport.send_performative(0, frames[0])
    assert writer.writes[-1] == _encoded(frames[0])


async def test_amqp_transport_writes_one_queued_frame_as_is() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    first, second = _disposition(0), _disposition(1)

    await transport.send_performative(0, first)
    await transport.send_performative(0, second)
    await asyncio.sleep(0)

    assert writer.writes == [_encoded(first), _encoded(second)]


async def test_amqp_transport_writes_flow_frames_at_once() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    first, second = _disposition(0), _disposition(1)
    flow = FlowFrame(next_incoming_id=0, incoming_window=1, next_outgoing_id=0, outgoing_window=1)

    await transport.send_performative(0, first)
    await transport.send_performative(0, second)
    await transport.send_performative(0, flow)

    # Credit is not held back, and the frames queued before it keep their order.
    assert writer.writes == [_encoded(first), _encoded(second, flow)]


async def test_amqp_transport_writes_queued_frames_past_the_coalesce_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    frames = [_disposition(delivery_id) for delivery_id in range(3)]
    monkeypatch.setattr(transport_module, "COALESCE_LIMIT", len(_encoded(frames[0])) * 2)

    for frame in frames:
        await transport.send_performative(0, frame)

    assert writer.writes == [_encoded(frames[0]), _encoded(frames[1], frames[2])]


async def test_amqp_transport_raw_write_follows_queued_frames() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    first, second = _disposition(0), _disposition(1)

    await transport.send_performative(0, first)
    await transport.send_performative(0, second)
    await transport.write(b"raw")

    assert writer.writes == [_encoded(first), _encoded(second), b"raw"]


async def test_amqp_transport_close_writes_queued_frames() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    first, second = _disposition(0), _disposition(1)

    await transport.send_performative(0, first)
    await transport.send_performative(0, second)
    await transport.close()

    assert writer.writes == [_encoded(first), _encoded(second)]
    assert writer.closed


async def test_amqp_transport_queued_frames_stay_with_their_connection() -> None:
    old, new = RecordingWriter(), RecordingWriter()
    transport = _connected_transport(old)
    first, second, third = _disposition(0), _disposition(1), _disposition(2)

    await transport.send_performative(0, first)
    await transport.send_performative(0, second)
    transport._writer = new  # pyrefly: ignore[bad-assignment]
    await transport.send_performative(0, third)

    assert old.writes == [_encoded(first), _encoded(second)]
    await asyncio.sleep(0)
    assert new.writes == [_encoded(third)]


async def test_amqp_transport_drops_frames_for_a_closing_connection() -> None:
    writer = RecordingWriter()
    transport = _connected_transport(writer)
    writer.closed = True

    await transport.send_performative(0, _disposition(0))
    await transport.send_performative(0, _disposition(1))
    await asyncio.sleep(0)

    assert writer.writes == []


def _silent_reader() -> MagicMock:
    silence = asyncio.Event()

    async def wait_forever(_n: int) -> bytes:
        await silence.wait()
        raise AssertionError("unreachable")

    reader = MagicMock()
    reader.readexactly.side_effect = wait_forever
    return reader


async def test_amqp_transport_canceled_read_is_not_an_idle_timeout() -> None:
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=60))
    transport._reader = _silent_reader()
    read = asyncio.create_task(transport.read_frame())
    await asyncio.sleep(0)

    read.cancel()

    with pytest.raises(asyncio.CancelledError):
        await read
    await transport.close()


async def test_amqp_transport_idle_timeout_yields_to_a_concurrent_cancel() -> None:
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=60))
    transport._reader = _silent_reader()
    read = asyncio.create_task(transport.read_frame())
    await asyncio.sleep(0)

    # The watchdog expires the read while something else cancels it as well.
    transport._idle_expired = True
    read.cancel()
    read.cancel()

    with pytest.raises(asyncio.CancelledError):
        await read
    await transport.close()


async def test_amqp_transport_idle_watchdog_rests_between_reads() -> None:
    frame = performative_to_bytes(EmptyFrame(), 0)
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=0.01))
    transport._reader = FakeStreamReader(bytearray(frame * 2))  # pyrefly: ignore[bad-assignment]

    await transport.read_frame()
    # No read waits when the watchdog fires, so it stands down until the next read.
    await asyncio.sleep(0.03)
    assert transport._idle_watchdog is None

    _channel, performative = await transport.read_frame()
    assert isinstance(performative, EmptyFrame)
    assert transport._idle_watchdog is not None
    await transport.close()
    assert transport._idle_watchdog is None


async def test_amqp_transport_reads_without_idle_timeout() -> None:
    frame = performative_to_bytes(EmptyFrame(), 0)
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=None))
    transport._reader = FakeStreamReader(bytearray(frame))  # pyrefly: ignore[bad-assignment]

    _channel, performative = await transport.read_frame()

    assert isinstance(performative, EmptyFrame)
    assert transport._idle_watchdog is None


async def test_amqp_transport_reads_again_after_an_idle_timeout() -> None:
    frame = performative_to_bytes(EmptyFrame(), 0)
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=0.01))
    reader = asyncio.StreamReader()
    transport._reader = reader

    with pytest.raises(IdleTimeoutError):
        await transport.read_frame()

    # The expired read consumed nothing and left no idle state behind.
    assert not transport._idle_expired
    assert transport._idle_reader is None
    reader.feed_data(frame)
    _channel, performative = await asyncio.wait_for(transport.read_frame(), 1)
    assert isinstance(performative, EmptyFrame)
    await transport.close()


async def test_amqp_transport_data_already_buffered_at_an_idle_timeout_is_kept() -> None:
    frame = performative_to_bytes(EmptyFrame(), 0)
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=60))
    reader = asyncio.StreamReader()
    transport._reader = reader
    read = asyncio.create_task(transport.read_frame())
    await asyncio.sleep(0)

    # Data and the watchdog's expiry land in the same cycle: the read times out, as with
    # asyncio.timeout, but the bytes stay buffered for the next read.
    reader.feed_data(frame)
    transport._idle_expired = True
    read.cancel()
    with pytest.raises(IdleTimeoutError):
        await read

    _channel, performative = await asyncio.wait_for(transport.read_frame(), 1)
    assert isinstance(performative, EmptyFrame)
    await transport.close()


async def test_amqp_transport_idle_timeout_needs_a_task() -> None:
    transport = AmqpTransport(TransportConfig(host="h", port=5672, idle_timeout=60))
    transport._reader = asyncio.StreamReader()

    with (
        patch.object(asyncio, "current_task", return_value=None),
        pytest.raises(RuntimeError, match="inside a task"),
    ):
        await transport.read_frame()
