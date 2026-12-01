from __future__ import annotations

import asyncio
import ssl
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import repid.connections.amqp.protocol.connection as connection_module
from repid.connections.amqp._uamqp.performatives import (
    BeginFrame,
    CloseFrame,
    OpenFrame,
    SASLChallenge,
    SASLInit,
    SASLMechanism,
    SASLOutcome,
)
from repid.connections.amqp.protocol.connection import (
    AmqpConnection,
    AuthenticationError,
    ConnectionConfig,
    ProtocolError,
)
from repid.connections.amqp.protocol.events import ConnectionEvent, EventData
from repid.connections.amqp.protocol.reconnect import ReconnectConfig
from repid.connections.amqp.protocol.session import Session
from repid.connections.amqp.protocol.states import (
    ConnectionState,
    ConnectionStateMachine,
    InvalidStateTransitionError,
    SessionState,
)
from repid.connections.amqp.protocol.transport import (
    AMQP_HEADER,
    SASL_HEADER,
    ConnectionClosedError,
    FrameError,
    IdleTimeoutError,
)

from .utils import FakeConnection, FakeSession, FakeTransport, _set_connection_open


async def test_connection_state_machine_tracks_transitions() -> None:
    state_machine = ConnectionStateMachine()
    transitions: list[tuple[ConnectionState, ConnectionState]] = []

    def listener(transition: Any) -> None:
        transitions.append((transition.from_state, transition.to_state))

    state_machine.add_listener(listener)

    await state_machine.transition("send_header")
    await state_machine.transition("recv_header")

    assert state_machine.state == ConnectionState.HDR_EXCH
    assert transitions == [
        (ConnectionState.START, ConnectionState.HDR_SENT),
        (ConnectionState.HDR_SENT, ConnectionState.HDR_EXCH),
    ]


def test_connection_state_machine_rejects_invalid_transition() -> None:
    state_machine = ConnectionStateMachine()

    with pytest.raises(InvalidStateTransitionError) as excinfo:
        state_machine.transition_sync("send_open")

    assert "Valid triggers" in str(excinfo.value)


async def test_connection_do_amqp_open_records_remote_params() -> None:
    config = ConnectionConfig(host="example.com", max_frame_size=2048)
    connection = AmqpConnection(config)
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[
            (
                0,
                OpenFrame(
                    container_id="remote-container",
                    max_frame_size=512,
                    channel_max=7,
                    idle_timeout=30,
                ),
            ),
        ],
    )

    with patch.object(connection, "_transport", transport):
        await connection._do_amqp_open()

        assert connection.state == ConnectionState.OPENED
    assert connection.is_usable
    assert connection.max_frame_size == 512
    assert connection._remote_container_id == "remote-container"
    assert connection._remote_idle_timeout == 30
    assert connection._remote_channel_max == 7
    assert transport.amqp_headers_sent == 1
    assert transport.inbound_max_frame_size == 2048
    assert transport.outbound_max_frame_size == 512
    assert isinstance(transport.sent_frames[0][1], OpenFrame)


async def test_connection_do_amqp_open_keeps_channel_max_zero() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[(0, OpenFrame(container_id="remote", channel_max=0))],
    )

    with patch.object(connection, "_transport", transport):
        await connection._do_amqp_open()

    assert connection._remote_channel_max == 0


async def test_connection_do_amqp_open_rejects_nonzero_channel() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[(1, OpenFrame(container_id="remote"))],
    )

    with (
        patch.object(connection, "_transport", transport),
        pytest.raises(ProtocolError, match="OPEN frame received on channel 1"),
    ):
        await connection._do_amqp_open()


async def test_connection_do_connect_starts_heartbeat_task() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)
    connection._remote_idle_timeout = 30

    with (
        patch.object(connection._transport, "connect", new_callable=AsyncMock),
        patch.object(connection, "_do_amqp_open", new_callable=AsyncMock),
        patch.object(connection, "_read_loop", new_callable=AsyncMock),
        patch.object(connection, "_heartbeat_loop", new_callable=AsyncMock),
    ):
        await connection._do_connect()

        assert connection._heartbeat_task is not None
        assert not connection._heartbeat_task.done()
        connection._heartbeat_task.cancel()
        assert connection._read_task is not None
        connection._read_task.cancel()


async def test_connection_do_connect_retries_with_sasl_when_server_requires_it() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)

    with (
        patch.object(connection._transport, "connect", new_callable=AsyncMock) as mock_connect,
        patch.object(connection._transport, "close", new_callable=AsyncMock) as mock_close,
        patch.object(
            connection,
            "_do_amqp_open",
            new_callable=AsyncMock,
            side_effect=[ProtocolError("Server requires SASL"), None],
        ) as mock_open,
        patch.object(connection, "_do_sasl_auth", new_callable=AsyncMock) as mock_sasl,
        patch.object(connection, "_read_loop", new_callable=AsyncMock),
    ):
        await connection._do_connect()

    assert mock_connect.await_count == 2
    mock_close.assert_awaited_once()
    mock_sasl.assert_awaited_once()
    assert mock_open.await_count == 2
    assert connection._read_task is not None
    connection._read_task.cancel()


async def test_connection_do_connect_reraises_protocol_error_with_credentials() -> None:
    connection = AmqpConnection(ConnectionConfig(host="example.com", username="guest"))

    with (
        patch.object(connection._transport, "connect", new_callable=AsyncMock),
        patch.object(connection, "_do_sasl_auth", new_callable=AsyncMock),
        patch.object(
            connection,
            "_do_amqp_open",
            new_callable=AsyncMock,
            side_effect=ProtocolError("Server requires SASL"),
        ),
        pytest.raises(ProtocolError, match="Server requires SASL"),
    ):
        await connection._do_connect()


async def test_connection_do_amqp_open_rejects_sasl_header() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)
    transport = FakeTransport(
        protocol_headers=[SASL_HEADER],
        frames=[],
    )

    with (
        patch.object(connection, "_transport", transport),
        pytest.raises(
            ProtocolError,
            match="Server requires SASL",
        ),
    ):
        await connection._do_amqp_open()


async def test_connection_send_performative_waits_for_response() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)
    transport = FakeTransport(protocol_headers=[], frames=[])

    with patch.object(connection, "_transport", transport):
        _set_connection_open(connection)

        async def wait_for_close() -> CloseFrame:
            result = await connection.send_performative(
                0,
                OpenFrame(container_id="local"),
                wait_for_response=lambda channel, frame: (
                    channel == 0 and isinstance(frame, CloseFrame)
                ),
            )
            assert isinstance(result, CloseFrame)
            return result

        task = asyncio.create_task(wait_for_close())
        # Ensure the task starts while the transport is still patched
        await asyncio.sleep(0)
        await connection._handle_performative(0, CloseFrame())
        await task

    assert isinstance(transport.sent_frames[0][1], OpenFrame)


async def test_connection_handle_performative_dispatches_session() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)

    with patch.object(connection, "_transport", FakeTransport(protocol_headers=[], frames=[])):
        session = Session(connection, channel=1)
        connection._sessions[1] = session

        await connection._handle_performative(
            1,
            BeginFrame(next_outgoing_id=0, incoming_window=1, outgoing_window=1),
        )

        assert session.state == SessionState.BEGIN_RCVD
        assert session._ready.is_set()


async def test_connection_handle_begin_uses_remote_channel_mapping() -> None:
    config = ConnectionConfig(host="example.com")
    connection = AmqpConnection(config)

    with patch.object(connection, "_transport", FakeTransport(protocol_headers=[], frames=[])):
        session = Session(connection, channel=2)
        connection._sessions[2] = session

        await connection._handle_performative(
            7,
            BeginFrame(remote_channel=2, next_outgoing_id=0, incoming_window=1, outgoing_window=1),
        )

        assert connection._sessions[7] is session
        assert session.state == SessionState.BEGIN_RCVD


async def test_connection_state_machine_is_open() -> None:
    csm = ConnectionStateMachine()
    assert not csm.is_open()

    await csm.transition("send_header")
    await csm.transition("recv_header")
    await csm.transition("send_open")
    await csm.transition("recv_open")
    assert csm.is_open()


async def test_connection_context_manager() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "connect", new_callable=AsyncMock),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=AMQP_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="server")),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        async with conn:
            assert conn.is_connected

        assert conn._stop_event.is_set()


async def test_connection_sasl_plain_authentication() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, SASLOutcome(code=0)),
            ],
        ),
    ):
        await conn._do_sasl_auth()

        calls = mock_send.call_args_list
        assert any(isinstance(args[0][1], SASLInit) for args in calls)

        init_call = next(args for args in calls if isinstance(args[0][1], SASLInit))
        sasl_init = init_call[0][1]
        assert sasl_init.mechanism == "PLAIN"
        assert sasl_init.initial_response == b"\x00guest\x00guest"


async def test_connection_sasl_external_with_ssl() -> None:
    ssl_context = ssl.create_default_context()

    config = ConnectionConfig(
        host="localhost",
        port=5671,
        ssl_context=ssl_context,
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["EXTERNAL", "PLAIN"])),
                (0, SASLOutcome(code=0)),
            ],
        ),
    ):
        await conn._do_sasl_auth()

        calls = mock_send.call_args_list
        init_call = next(args for args in calls if isinstance(args[0][1], SASLInit))
        sasl_init = init_call[0][1]
        assert sasl_init.mechanism == "EXTERNAL"
        assert sasl_init.initial_response == b""


async def test_connection_sasl_anonymous() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["ANONYMOUS"])),
                (0, SASLOutcome(code=0)),
            ],
        ),
    ):
        await conn._do_sasl_auth()

        calls = mock_send.call_args_list
        init_call = next(args for args in calls if isinstance(args[0][1], SASLInit))
        sasl_init = init_call[0][1]
        assert sasl_init.mechanism == "ANONYMOUS"
        assert sasl_init.initial_response is None


async def test_connection_sasl_authentication_failed() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="invalid",
        password="invalid",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, SASLOutcome(code=1)),  # Non-zero code = failure
            ],
        ),
        pytest.raises(AuthenticationError, match="SASL authentication failed"),
    ):
        await conn._do_sasl_auth()


async def test_connection_sasl_no_supported_mechanism() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, SASLMechanism(sasl_server_mechanisms=["SCRAM-SHA-256"])),
        ),
        pytest.raises(AuthenticationError, match="No supported SASL mechanism"),
    ):
        await conn._do_sasl_auth()


async def test_connection_sasl_challenge_not_supported() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, SASLChallenge(challenge=b"challenge-data")),
            ],
        ),
        pytest.raises(AuthenticationError, match="SASL Challenge"),
    ):
        await conn._do_sasl_auth()


async def test_connection_sasl_unexpected_frame() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, OpenFrame(container_id="wrong")),  # Wrong frame type
            ],
        ),
        pytest.raises(ProtocolError, match="Unexpected SASL frame"),
    ):
        await conn._do_sasl_auth()


async def test_connection_do_amqp_open_server_requires_sasl() -> None:
    config = ConnectionConfig(host="localhost", port=5672)  # No username/password
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        pytest.raises(ProtocolError, match="Server requires SASL"),
    ):
        await conn._do_amqp_open()


async def test_connection_do_amqp_open_invalid_protocol_header() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=b"INVALID!",
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=False,
        ),
        pytest.raises(ProtocolError, match="Unexpected protocol header"),
    ):
        await conn._do_amqp_open()


async def test_connection_do_amqp_open_unexpected_frame() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=AMQP_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, CloseFrame()),
        ),
        pytest.raises(ProtocolError, match="Expected OPEN"),
    ):
        await conn._do_amqp_open()


async def test_connection_read_loop_handles_connection_closed() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(
        conn._transport,
        "read_frame",
        new_callable=AsyncMock,
        side_effect=ConnectionClosedError("EOF"),
    ):
        await conn._read_loop()

        # Should exit cleanly without raising


async def test_connection_read_loop_handles_generic_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(
        conn._transport,
        "read_frame",
        new_callable=AsyncMock,
        side_effect=RuntimeError("Error"),
    ):
        await conn._read_loop()

        # Should exit cleanly


async def test_connection_read_loop_handles_frame_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=FrameError("bad frame"),
        ),
        patch.object(conn, "_handle_frame_error", new_callable=AsyncMock) as mock_handle,
    ):
        await conn._read_loop()

        mock_handle.assert_awaited_once()


async def test_connection_read_loop_cancelled() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(
        conn._transport,
        "read_frame",
        new_callable=AsyncMock,
        side_effect=asyncio.CancelledError(),
    ):
        await conn._read_loop()

        # Should exit cleanly without raising


async def test_connection_handle_close_frame() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_close(CloseFrame())

        assert any(isinstance(args[0][1], CloseFrame) for args in mock_send.call_args_list)


async def test_connection_handle_close_cancels_heartbeat_and_invalidates_sessions() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED
    conn._heartbeat_task = asyncio.create_task(asyncio.sleep(100))
    session = MagicMock()
    conn._sessions[1] = session

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_close(CloseFrame())

    assert conn._heartbeat_task is None
    session.invalidate.assert_called_once()
    assert conn._sessions == {}


async def test_connection_handle_frame_error_sends_close_with_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send:
        await conn._handle_frame_error(FrameError("bad frame"))

    mock_send.assert_awaited_once()
    await_args = mock_send.await_args
    assert await_args is not None
    channel, frame = await_args.args
    assert channel == 0
    assert isinstance(frame, CloseFrame)
    assert frame.error is not None
    assert frame.error.condition == "amqp:internal-error"
    assert frame.error.description == "bad frame"
    assert conn.state == ConnectionState.ERROR


async def test_connection_handle_close_from_unopened_state_marks_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "send_performative",
            new_callable=AsyncMock,
            side_effect=OSError("closed"),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_close(CloseFrame())

    assert conn.state == ConnectionState.ERROR


async def test_connection_create_session_not_connected() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    assert not conn.is_connected

    with pytest.raises(ConnectionError, match="Connection is not open"):
        await conn.create_session()


async def test_connection_create_session_no_free_channels() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED
    conn._remote_channel_max = 0  # Only channel 0 available

    fake_session = FakeSession(connection=FakeConnection(), channel=0)
    conn._sessions[0] = fake_session  # pyrefly: ignore[unsupported-operation]

    with pytest.raises(ConnectionError, match="No free channels"):
        await conn.create_session()


async def test_connection_max_frame_size_uses_remote_limit() -> None:
    config = ConnectionConfig(
        host="testhost",
        port=5673,
        max_frame_size=8192,
    )
    conn = AmqpConnection(config)

    conn._remote_max_frame_size = 4096
    assert conn.max_frame_size == 4096  # Should use min of local and remote


async def test_connection_handle_unexpected_close_skips_if_connected() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    await conn._handle_unexpected_close()

    assert conn._state_machine.state == ConnectionState.OPENED


async def test_connection_close_already_terminal() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.END

    with patch.object(conn._transport, "close", new_callable=AsyncMock) as mock_close:
        await conn.close()

        mock_close.assert_not_called()


async def test_connection_close_send_frame_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "send_performative",
            new_callable=AsyncMock,
            side_effect=OSError("Network error"),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock) as mock_close,
    ):
        await conn.close()
        mock_close.assert_called()


async def test_connection_remove_session() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    fake_session = FakeSession(connection=FakeConnection(), channel=1)
    conn._sessions[1] = fake_session  # pyrefly: ignore[unsupported-operation]

    conn._remove_session(1)

    assert 1 not in conn._sessions


async def test_connection_remove_session_ignores_missing_channel() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))

    conn._remove_session(1)

    assert conn._sessions == {}


async def test_connection_create_classmethod() -> None:
    conn = AmqpConnection.create(
        host="testhost",
        port=1234,
        username="user",
        password="pass",
        virtual_host="/vhost",
        max_frame_size=4096,
    )

    assert conn._config.host == "testhost"
    assert conn._config.port == 1234
    assert conn._config.username == "user"
    assert conn._config.password == "pass"
    assert conn._config.virtual_host == "/vhost"
    assert conn._config.max_frame_size == 4096


async def test_connection_connect_retry_exhausted() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True, max_attempts=2),
    )
    conn = AmqpConnection(config)
    errors: list[EventData] = []

    async def record_error(event: EventData) -> None:
        errors.append(event)

    conn.events.on(ConnectionEvent.ERROR, record_error)

    with (
        patch.object(
            conn._transport,
            "connect",
            new_callable=AsyncMock,
            side_effect=OSError("Connection refused"),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
        pytest.raises(ConnectionError, match="Connection failed after"),
    ):
        await conn.connect()

    assert len(errors) == 3
    assert all(event.connection_id == conn.connection_id for event in errors)
    assert all(event.details["error"] == "Connection refused" for event in errors)
    assert conn.metrics.metrics.errors == len(errors)
    assert conn.metrics.metrics.last_error_at is not None
    assert not conn.is_usable


async def test_connection_do_sasl_auth_invalid_sasl_header() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=b"BADHEADR",
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=False,
        ),
        pytest.raises(ProtocolError, match="Unexpected SASL header response"),
    ):
        await conn._do_sasl_auth()


async def test_connection_do_sasl_auth_unexpected_mechanism_frame() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="wrong")),
        ),
        pytest.raises(ProtocolError, match="Expected SASL-MECHANISMS"),
    ):
        await conn._do_sasl_auth()


async def test_connection_do_sasl_auth_invalid_amqp_header_after_sasl() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            side_effect=[SASL_HEADER, b"BADHEADR"],
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=False,
        ),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, SASLOutcome(code=0)),
            ],
        ),
        pytest.raises(ProtocolError, match="Unexpected AMQP header after SASL"),
    ):
        await conn._do_sasl_auth()


async def test_connection_do_connect_starts_read_loop() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "connect", new_callable=AsyncMock),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=AMQP_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="server")),
        ),
    ):
        await conn._do_connect()

        assert conn._read_task is not None
        assert not conn._read_task.done()

        conn._stop_event.set()
        conn._read_task.cancel()


async def test_connection_close_with_sessions() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    fake_session = FakeSession(connection=FakeConnection(), channel=1)
    conn._sessions[1] = fake_session  # pyrefly: ignore[unsupported-operation]

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn.close()

        # Sessions should be cleared (end() was called)


async def test_connection_handle_unexpected_close_invalidates_sessions() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.START

    fake_session = FakeSession(connection=FakeConnection(), channel=1)
    conn._sessions[1] = fake_session  # pyrefly: ignore[unsupported-operation]

    with (
        patch.object(conn._transport, "connect", new_callable=AsyncMock),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=AMQP_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="server")),
        ),
    ):
        await conn._handle_unexpected_close()

        assert 1 not in conn._sessions

        conn._stop_event.set()
        if conn._read_task:
            conn._read_task.cancel()


async def test_connection_handle_unexpected_close_reconnect_failed() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True, max_attempts=1),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.START

    with (
        patch.object(
            conn._transport,
            "connect",
            new_callable=AsyncMock,
            side_effect=OSError("Connection refused"),
        ) as mock_connect,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_unexpected_close()

        mock_connect.assert_called()


async def test_connection_handle_performative_no_session() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    assert len(conn._sessions) == 0

    await conn._handle_performative(
        1,
        BeginFrame(next_outgoing_id=0, incoming_window=100, outgoing_window=100),
    )

    # Should log warning but not crash


async def test_connection_send_performative_not_usable() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    assert not conn.is_usable

    with pytest.raises(ConnectionError, match="Connection is not usable"):
        await conn.send_performative(0, OpenFrame(container_id="test"))


async def test_connection_create_session_success() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED
    conn._remote_channel_max = 10

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="server")),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        session = await conn.create_session()

        assert session is not None
        assert len(conn._sessions) > 0


async def test_connection_create_session_uses_configured_session_window() -> None:
    config = ConnectionConfig(host="localhost", port=5672, session_window=12345)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send:
        session = await conn.create_session()

    assert session._incoming_window == 12345
    begin = mock_send.call_args.args[1]
    assert isinstance(begin, BeginFrame)
    assert begin.incoming_window == 12345


def test_connection_config_rejects_invalid_session_window() -> None:
    with pytest.raises(ValueError, match="session_window must be greater than 0"):
        ConnectionConfig(host="localhost", port=5672, session_window=0)


async def test_connection_do_connect_with_sasl_auth() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        username="guest",
        password="guest",
    )
    conn = AmqpConnection(config)

    with (
        patch.object(conn._transport, "connect", new_callable=AsyncMock),
        patch.object(conn._transport, "send_sasl_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=SASL_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_sasl_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (0, SASLMechanism(sasl_server_mechanisms=["PLAIN"])),
                (0, SASLOutcome(code=0)),
                (0, OpenFrame(container_id="server")),
            ],
        ),
    ):
        await conn._do_connect()

        assert conn._read_task is not None
        assert not conn._read_task.done()

        conn._stop_event.set()
        conn._read_task.cancel()


async def test_connection_read_loop_with_unexpected_close() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(
        conn._transport,
        "read_frame",
        new_callable=AsyncMock,
        side_effect=RuntimeError("Network error"),
    ):
        await conn._read_loop()

        conn._stop_event.set()


async def test_connection_read_loop_triggers_unexpected_close_handler() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=RuntimeError("Network error"),
        ),
        patch.object(conn, "_handle_unexpected_close", new_callable=AsyncMock) as mock_handle,
    ):
        await conn._read_loop()

        assert mock_handle.called


async def test_connection_handle_unexpected_close_with_general_exception() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True, max_attempts=1),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.START

    with (
        patch.object(
            conn._transport,
            "connect",
            new_callable=AsyncMock,
            side_effect=RuntimeError("Unexpected error"),
        ) as mock_connect,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_unexpected_close()

        mock_connect.assert_called()


async def test_connection_handle_unexpected_close_emit_exception() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.START

    with (
        patch.object(conn._transport, "connect", new_callable=AsyncMock),
        patch.object(conn._transport, "send_amqp_header", new_callable=AsyncMock),
        patch.object(
            conn._transport,
            "read_protocol_header",
            new_callable=AsyncMock,
            return_value=AMQP_HEADER,
        ),
        patch.object(
            conn._transport,
            "validate_amqp_header",
            new_callable=MagicMock,
            return_value=True,
        ),
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            return_value=(0, OpenFrame(container_id="server")),
        ),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        original_emit = conn._emit
        call_count = [0]

        async def mock_emit(event: Any, details: Any = None) -> None:
            call_count[0] += 1
            if call_count[0] == 2:
                raise RuntimeError("Emit failed")
            return await original_emit(event, details)

        with patch.object(conn, "_emit", side_effect=mock_emit):
            await conn._handle_unexpected_close()


async def test_connection_handle_performative_unexpected_open() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    await conn._handle_performative(0, OpenFrame(container_id="unexpected"))


async def test_connection_handle_close_with_error_and_reconnect() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=True),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    close_frame = CloseFrame()
    close_frame.error = {"condition": "amqp:connection:forced"}

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
        patch.object(conn, "_reconnect_after_close", new_callable=AsyncMock) as mock_reconnect,
    ):
        await conn._handle_close(close_frame)
        mock_reconnect.assert_called()


async def test_connection_reconnect_after_close_logs_connection_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with patch.object(
        conn,
        "connect",
        new_callable=AsyncMock,
        side_effect=ConnectionError("refused"),
    ) as mock_connect:
        await conn._reconnect_after_close()

    mock_connect.assert_awaited_once()


async def test_connection_reconnect_after_close_emits_reconnected() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with (
        patch.object(conn, "connect", new_callable=AsyncMock) as mock_connect,
        patch.object(conn, "_emit", new_callable=AsyncMock) as mock_emit,
    ):
        await conn._reconnect_after_close()

    mock_connect.assert_awaited_once()
    mock_emit.assert_awaited_once_with(ConnectionEvent.RECONNECTED)


async def test_connection_reconnect_after_close_logs_unexpected_error() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    with patch.object(
        conn,
        "connect",
        new_callable=AsyncMock,
        side_effect=RuntimeError("boom"),
    ) as mock_connect:
        await conn._reconnect_after_close()

    mock_connect.assert_awaited_once()


async def test_connection_send_performative_waiter_removed() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(conn._transport, "send_performative", new_callable=AsyncMock):
        with pytest.raises(asyncio.TimeoutError):
            await conn.send_performative(
                0,
                OpenFrame(container_id="test"),
                wait_for_response=lambda *_: False,
                timeout=0.001,
            )

        assert len(conn._waiters) == 0


async def test_connection_send_performative_without_response() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send:
        result = await conn.send_performative(0, OpenFrame(container_id="test"))

        assert result is None
        mock_send.assert_called_once()


async def test_connection_incoming_task_property() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    assert conn._incoming_task is None

    task = asyncio.create_task(asyncio.sleep(0))
    conn._read_task = task
    assert conn._incoming_task is task

    task.cancel()


async def test_connection_read_loop_unexpected_close_with_reconnect_disabled() -> None:
    config = ConnectionConfig(
        host="localhost",
        port=5672,
        reconnect=ReconnectConfig(enabled=False),
    )
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=RuntimeError("Network error"),
        ),
        patch.object(conn, "_handle_unexpected_close", new_callable=AsyncMock) as mock_handle,
    ):
        await conn._read_loop()

        if not conn._stop_event.is_set() and not conn._state_machine.is_open():
            mock_handle.assert_called()


async def test_connection_read_loop_finally_block_with_close_rcvd_state() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.CLOSE_RCVD

    with patch.object(
        conn._transport,
        "read_frame",
        new_callable=AsyncMock,
        side_effect=RuntimeError("Network error"),
    ):
        await conn._read_loop()


async def test_connection_read_loop_processes_frames() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)

    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            conn._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=[
                (1, BeginFrame(next_outgoing_id=0, incoming_window=100, outgoing_window=100)),
                ConnectionClosedError("EOF"),
            ],
        ),
        patch.object(conn, "_handle_performative", new_callable=AsyncMock) as mock_handle,
    ):
        await conn._read_loop()
        mock_handle.assert_called_once()


async def test_connection_heartbeat_loop_no_timeout() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._remote_idle_timeout = 0

    with patch.object(asyncio, "sleep", new_callable=AsyncMock) as mock_sleep:
        await conn._heartbeat_loop()
        mock_sleep.assert_not_called()


async def test_connection_heartbeat_loop_sends_frame() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._remote_idle_timeout = 2000  # 2 seconds, interval = 1.0
    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(time, "monotonic", side_effect=[1.0, 1.0, 1.0]),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(asyncio, "sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        conn._transport.metrics.last_write_time = 0.0

        original_send = mock_send.side_effect

        async def side_effect(*args: Any, **kwargs: Any) -> Any:
            conn._stop_event.set()
            if original_send:
                return original_send(*args, **kwargs)
            return None

        mock_send.side_effect = side_effect

        with patch.object(
            connection_module.logger,
            "debug",
        ) as mock_logger:
            await conn._heartbeat_loop()
            mock_logger.assert_called_once_with("connection.heartbeat.sent")

        mock_send.assert_called_once()
        mock_sleep.assert_not_called()


async def test_connection_heartbeat_loop_sleeps() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._remote_idle_timeout = 2000  # 2 seconds, interval = 1.0
    conn._state_machine._state = ConnectionState.OPENED

    # last_write_time stays at 0.0 and monotonic() returns 0.5, so every check sees a recent
    # write (0.5 < interval) and sleeps instead of sending; the third call stops the loop.
    calls = 0

    def monotonic_side_effect() -> float:
        nonlocal calls
        calls += 1
        if calls == 3:
            conn._stop_event.set()
        return 0.5

    with (
        patch.object(time, "monotonic", side_effect=monotonic_side_effect),
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as mock_send,
        patch.object(asyncio, "sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        conn._transport.metrics.last_write_time = 0.0

        await conn._heartbeat_loop()

        mock_send.assert_not_called()
        assert mock_sleep.call_count == 2


async def test_connection_heartbeat_loop_handles_exception() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._remote_idle_timeout = 2000  # 2 seconds, interval = 1.0
    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(time, "monotonic", side_effect=[1.0, 1.0]),
        patch.object(
            conn._transport,
            "send_performative",
            new_callable=AsyncMock,
            side_effect=Exception("Network error"),
        ) as mock_send,
        patch.object(asyncio, "sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        conn._transport.metrics.last_write_time = 0.0

        await conn._heartbeat_loop()

        mock_send.assert_called_once()
        mock_sleep.assert_not_called()
        # Loop should break on exception


async def test_connection_heartbeat_loop_cancelled() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._remote_idle_timeout = 2000  # 2 seconds, interval = 1.0
    conn._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(time, "monotonic", side_effect=[1.0, 1.0]),
        patch.object(
            conn._transport,
            "send_performative",
            new_callable=AsyncMock,
            side_effect=asyncio.CancelledError(),
        ) as mock_send,
        patch.object(asyncio, "sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        conn._transport.metrics.last_write_time = 0.0

        await conn._heartbeat_loop()

        mock_send.assert_called_once()
        mock_sleep.assert_not_called()
        # Loop should catch CancelledError and exit cleanly


async def test_connection_close_cancels_heartbeat_task() -> None:
    config = ConnectionConfig(host="localhost", port=5672)
    conn = AmqpConnection(config)
    conn._state_machine._state = ConnectionState.OPENED

    async def dummy_task() -> None:
        await asyncio.sleep(10)

    mock_task = asyncio.create_task(dummy_task())
    conn._heartbeat_task = mock_task

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock),
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn.close()

        assert mock_task.cancelled()
        assert conn._heartbeat_task is None


async def test_connection_connect_after_stop_does_nothing() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._stop_event.set()

    with patch.object(conn, "_do_connect", new_callable=AsyncMock) as do_connect:
        await conn.connect()

    do_connect.assert_not_awaited()


async def test_connection_do_amqp_open_keeps_defaults_when_remote_omits_limits() -> None:
    connection = AmqpConnection(ConnectionConfig(host="example.com"))
    max_frame_size = connection._remote_max_frame_size
    channel_max = connection._remote_channel_max
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[
            (
                0,
                # Decoded frames leave fields the peer omitted as None.
                OpenFrame(
                    container_id="remote",
                    max_frame_size=None,  # pyrefly: ignore[bad-argument-type]
                    channel_max=None,  # pyrefly: ignore[bad-argument-type]
                ),
            ),
        ],
    )

    with patch.object(connection, "_transport", transport):
        await connection._do_amqp_open()

    assert connection._remote_max_frame_size == max_frame_size
    assert connection._remote_channel_max == channel_max


async def test_connection_close_before_open_skips_close_frame() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.HDR_SENT

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as send,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn.close()

    send.assert_not_awaited()
    assert conn.state == ConnectionState.ERROR


async def test_connection_close_after_remote_close_ends_cleanly() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.CLOSE_RCVD

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as send,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn.close()

    send.assert_awaited_once()
    assert conn.state == ConnectionState.END


@pytest.mark.parametrize("error", [ConnectionClosedError("EOF"), RuntimeError("Error")])
async def test_connection_read_loop_error_after_stop_keeps_state(error: Exception) -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.OPENED

    async def read_frame() -> tuple[int, Any]:
        # close() stops the connection while a read is in flight.
        conn._stop_event.set()
        raise error

    with patch.object(conn._transport, "read_frame", side_effect=read_frame):
        await conn._read_loop()

    assert conn.state == ConnectionState.OPENED


async def test_connection_handle_performative_resolves_only_matching_pending_waiters() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    loop = asyncio.get_running_loop()
    unmatched: asyncio.Future[Any] = loop.create_future()
    already_done: asyncio.Future[Any] = loop.create_future()
    already_done.set_result("earlier")
    conn._waiters.extend(
        [
            (lambda *_: False, unmatched),
            (lambda *_: True, already_done),
        ],
    )

    await conn._handle_performative(0, OpenFrame(container_id="remote"))

    assert not unmatched.done()
    assert already_done.result() == "earlier"
    assert conn._waiters == [(conn._waiters[0][0], unmatched)]


async def test_connection_handle_frame_error_after_stop_when_not_usable() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.HDR_SENT
    conn._stop_event.set()

    with patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as send:
        await conn._handle_frame_error(FrameError("bad frame"))

    send.assert_not_awaited()
    assert conn.state == ConnectionState.HDR_SENT


async def test_connection_handle_close_after_own_close_does_not_reply() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.CLOSE_SENT

    with (
        patch.object(conn._transport, "send_performative", new_callable=AsyncMock) as send,
        patch.object(conn._transport, "close", new_callable=AsyncMock),
    ):
        await conn._handle_close(CloseFrame())

    send.assert_not_awaited()


async def test_connection_create_session_skips_used_channels() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    conn._state_machine._state = ConnectionState.OPENED
    conn._remote_channel_max = 3
    for channel in (0, 1):
        conn._sessions[channel] = FakeSession(  # pyrefly: ignore[unsupported-operation]
            connection=FakeConnection(),
            channel=channel,
        )

    with patch.object(Session, "begin", new_callable=AsyncMock):
        session = await conn.create_session()

    assert session.channel == 2
    assert conn._next_channel == 3


async def test_connection_remove_session_keeps_other_sessions() -> None:
    conn = AmqpConnection(ConnectionConfig(host="localhost", port=5672))
    kept = FakeSession(connection=FakeConnection(), channel=1)
    removed = FakeSession(connection=FakeConnection(), channel=2)
    conn._sessions[1] = kept  # pyrefly: ignore[unsupported-operation]
    conn._sessions[2] = removed  # pyrefly: ignore[unsupported-operation]

    conn._remove_session(2)

    assert conn._sessions == {1: kept}


def test_connection_config_rejects_invalid_idle_timeout() -> None:
    with pytest.raises(ValueError, match="idle_timeout must be greater than 0"):
        ConnectionConfig(host="localhost", idle_timeout=0)


@pytest.mark.parametrize(
    ("idle_timeout", "advertised"),
    [
        pytest.param(2.5, 1250, id="half_the_threshold_in_ms"),
        pytest.param(None, None, id="disabled"),
    ],
)
async def test_connection_open_advertises_idle_timeout(
    idle_timeout: float | None,
    advertised: int | None,
) -> None:
    connection = AmqpConnection(ConnectionConfig(host="h", idle_timeout=idle_timeout))
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[(0, OpenFrame(container_id="remote"))],
    )

    with patch.object(connection, "_transport", transport):
        await connection._do_amqp_open()

    sent = transport.sent_frames[0][1]
    assert isinstance(sent, OpenFrame)
    assert sent.idle_timeout == advertised


async def test_connection_open_rejects_max_frame_size_below_spec_minimum() -> None:
    connection = AmqpConnection(ConnectionConfig(host="h"))
    transport = FakeTransport(
        protocol_headers=[AMQP_HEADER],
        frames=[(0, OpenFrame(container_id="remote", max_frame_size=511))],
    )

    with (
        patch.object(connection, "_transport", transport),
        pytest.raises(ProtocolError, match="max-frame-size 511 is below the spec minimum of 512"),
    ):
        await connection._do_amqp_open()


@pytest.mark.parametrize(
    ("username", "password", "expected"),
    [
        pytest.param("u", "p", "PLAIN", id="credentials_win_over_tls"),
        pytest.param("u", None, "EXTERNAL", id="no_password_uses_certificate"),
    ],
)
async def test_connection_sasl_mechanism_choice_with_tls(
    username: str,
    password: str | None,
    expected: str,
) -> None:
    connection = AmqpConnection(
        ConnectionConfig(
            host="h",
            username=username,
            password=password,
            ssl_context=ssl.create_default_context(),
        ),
    )
    transport = FakeTransport(protocol_headers=[], frames=[(0, SASLOutcome(code=0))])

    with patch.object(connection, "_transport", transport):
        await connection._sasl_authenticate(["EXTERNAL", "PLAIN"])

    sasl_init = transport.sent_frames[0][1]
    assert isinstance(sasl_init, SASLInit)
    assert sasl_init.mechanism == expected


async def test_connection_read_loop_closes_silent_peer_after_idle_timeout() -> None:
    connection = AmqpConnection(ConnectionConfig(host="h", idle_timeout=0.01))
    connection._state_machine._state = ConnectionState.OPENED

    with (
        patch.object(
            connection._transport,
            "read_frame",
            new_callable=AsyncMock,
            side_effect=IdleTimeoutError("silent"),
        ),
        patch.object(
            connection._transport,
            "send_performative",
            new_callable=AsyncMock,
        ) as send,
        patch.object(connection._transport, "close", new_callable=AsyncMock) as close_transport,
        patch.object(connection, "_handle_unexpected_close", new_callable=AsyncMock),
    ):
        await connection._read_loop()

    send.assert_awaited_once()
    close = send.call_args.args[1]
    assert isinstance(close, CloseFrame)
    assert close.error is not None
    assert close.error.condition == "amqp:resource-limit-exceeded"
    close_transport.assert_awaited_once()
    assert connection.state == ConnectionState.ERROR


def test_connection_passes_idle_timeout_to_transport() -> None:
    connection = AmqpConnection(ConnectionConfig(host="h", idle_timeout=4.0))

    assert connection._transport._config.idle_timeout == 4.0


async def test_connection_idle_timeout_on_stopping_connection_sends_nothing() -> None:
    connection = AmqpConnection(ConnectionConfig(host="h", idle_timeout=0.01))
    connection._state_machine._state = ConnectionState.ERROR
    connection._stop_event.set()

    with (
        patch.object(
            connection._transport,
            "send_performative",
            new_callable=AsyncMock,
        ) as send,
        patch.object(connection._transport, "close", new_callable=AsyncMock),
    ):
        await connection._handle_idle_timeout()

    send.assert_not_awaited()
    assert connection.state == ConnectionState.ERROR


@pytest.mark.parametrize("subscribe", ["none", "global", "specific"])
async def test_connection_frame_events_reach_handlers_and_metrics(subscribe: str) -> None:
    connection = AmqpConnection(ConnectionConfig(host="example.com"))
    seen: list[ConnectionEvent] = []

    def record(event_data: EventData) -> None:
        seen.append(event_data.event)

    if subscribe == "global":
        connection.events.on_all(record)
    elif subscribe == "specific":
        connection.events.on(ConnectionEvent.FRAME_SENT, record)
        connection.events.on(ConnectionEvent.FRAME_RECEIVED, record)

    with patch.object(connection, "_transport", FakeTransport(protocol_headers=[], frames=[])):
        _set_connection_open(connection)
        await connection.send_performative(0, OpenFrame(container_id="local"))
        await connection._handle_performative(0, OpenFrame(container_id="remote"))

    # Metrics count every frame whether or not anything else listens to frame events.
    metrics = connection.metrics.metrics
    assert metrics.frames_sent == 1
    assert metrics.frames_received == 1
    assert metrics.last_frame_sent_at is not None
    assert metrics.last_frame_received_at is not None
    frame_events = [
        e for e in seen if e in {ConnectionEvent.FRAME_SENT, ConnectionEvent.FRAME_RECEIVED}
    ]
    expected: list[ConnectionEvent] = (
        [] if subscribe == "none" else [ConnectionEvent.FRAME_SENT, ConnectionEvent.FRAME_RECEIVED]
    )
    assert frame_events == expected


async def test_connection_frames_are_not_counted_once_metrics_are_unsubscribed() -> None:
    connection = AmqpConnection(ConnectionConfig(host="example.com"))
    connection.events.off_all(connection.metrics.handle_event)

    with patch.object(connection, "_transport", FakeTransport(protocol_headers=[], frames=[])):
        _set_connection_open(connection)
        await connection.send_performative(0, OpenFrame(container_id="local"))
        await connection._handle_performative(0, OpenFrame(container_id="remote"))

    assert connection.metrics.metrics.frames_sent == 0
    assert connection.metrics.metrics.frames_received == 0
