from __future__ import annotations

import asyncio
import builtins
from dataclasses import dataclass, field
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import repid.connections.amqp.protocol.session as session_module
from repid.connections.amqp._uamqp.message import Properties
from repid.connections.amqp._uamqp.outcomes import Accepted, DeliveryState
from repid.connections.amqp._uamqp.performatives import (
    AttachFrame,
    BeginFrame,
    DetachFrame,
    DispositionFrame,
    EndFrame,
    FlowFrame,
    TransferFrame,
)
from repid.connections.amqp.protocol import links
from repid.connections.amqp.protocol.connection import (
    AmqpConnection,
)
from repid.connections.amqp.protocol.links import ReceiverLink, SenderLink, _ReceivedHeaders
from repid.connections.amqp.protocol.session import Session, SessionError
from repid.connections.amqp.protocol.states import (
    LinkState,
    SessionState,
)

from .utils import FakeConnection


async def test_session_end_already_terminal() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._state_machine._state = SessionState.UNMAPPED

    await session.end()
    assert session._state_machine.is_terminal()


async def test_session_end_link_detach_error() -> None:
    @dataclass(slots=True)
    class FakeLinkWithDetachError:
        name: str = "test-link"
        _handle: int = 0
        _remote_handle: int | None = None

        async def detach(self) -> None:
            raise OSError("Detach failed")

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    link = FakeLinkWithDetachError()
    session._links["test-link"] = link  # pyrefly: ignore[unsupported-operation]

    await session.end()
    assert len(connection.sent) > 0


async def test_session_handle_unknown_performative() -> None:
    @dataclass
    class UnknownPerformative:
        pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.handle_performative(UnknownPerformative())


async def test_session_handle_attach_missing_handle() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    attach = AttachFrame(name="test-link", handle=0, role=True)
    attach.handle = None  # pyrefly: ignore[bad-assignment]

    await session._handle_attach(attach)


async def test_session_handle_attach_unknown_link() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    attach = AttachFrame(name="unknown-link", handle=5, role=True)
    await session._handle_attach(attach)


async def test_session_handle_detach_missing_handle() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    detach = DetachFrame(handle=0)
    detach.handle = None  # pyrefly: ignore[bad-assignment]

    await session._handle_detach(detach)


async def test_session_create_sender_link_alias() -> None:
    @dataclass(slots=True)
    class MockSenderLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    def fake_sender_link(_session: Any, name: str, _address: str, handle: int) -> MockSenderLink:
        return MockSenderLink(name=name, _handle=handle)

    with patch.object(links, "SenderLink", fake_sender_link):
        link = await session.create_sender_link("test-address", "test-sender")
        assert link.name == "test-sender"


async def test_session_create_receiver_link_alias() -> None:
    @dataclass(slots=True)
    class MockReceiverLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    async def callback(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        _delivery_id: int,
        _tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    def fake_receiver_link(
        _session: Any,
        name: str,
        _address: str,
        handle: int,
        _callback: Any,
        prefetch: int = 100,  # noqa: ARG001
        credit_batch: int = 1,  # noqa: ARG001
    ) -> MockReceiverLink:
        return MockReceiverLink(name=name, _handle=handle)

    with patch.object(links, "ReceiverLink", fake_receiver_link):
        link = await session.create_receiver_link("test-address", "test-receiver", callback)
        assert link.name == "test-receiver"


async def test_session_remove_link() -> None:
    @dataclass(slots=True)
    class MockLink:
        name: str = "test-link"
        _handle: int = 5
        _remote_handle: int | None = 10
        state: LinkState = LinkState.DETACHED

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    link = MockLink()
    session._links["test-link"] = link  # pyrefly: ignore[unsupported-operation]
    session._links_by_handle[5] = link  # pyrefly: ignore[unsupported-operation]
    session._links_by_remote_handle[10] = link  # pyrefly: ignore[unsupported-operation]

    session._remove_link(link)  # pyrefly: ignore[bad-argument-type]

    assert "test-link" not in session._links
    assert 5 not in session._links_by_handle
    assert 10 not in session._links_by_remote_handle


async def test_session_end_send_frame_error() -> None:
    @dataclass(slots=True)
    class FailingConnection:
        max_frame_size: int = 1024
        sent: list[tuple[int, Any]] = field(default_factory=list)
        is_connected: bool = True

        async def send_performative(self, channel: int, performative: Any) -> None:
            if isinstance(performative, EndFrame):
                raise OSError("Network error")
            self.sent.append((channel, performative))

        def _remove_session(self, channel: int) -> None:
            pass

    connection = FailingConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    await session.end()


async def test_session_handle_attach_bytes_name() -> None:
    @dataclass(slots=True)
    class MockLink:
        name: str = "test-link"
        _handle: int = 0
        _remote_handle: int | None = None

        async def _handle_attach(self, attach: AttachFrame) -> None:
            pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    link = MockLink()
    session._links["test-link"] = link  # pyrefly: ignore[unsupported-operation]

    attach = AttachFrame(name="test-link", handle=5, role=True)
    attach.name = b"test-link"  # pyrefly: ignore[bad-assignment]

    await session._handle_attach(attach)

    assert 5 in session._links_by_remote_handle


async def test_session_handle_transfer_missing_handle() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    transfer = TransferFrame(handle=0, delivery_id=1)
    transfer.handle = None  # pyrefly: ignore[bad-assignment]

    await session._handle_transfer(transfer)


async def test_session_create_sender_not_mapped() -> None:
    @dataclass(slots=True)
    class MockSenderLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session._state_machine.transition("send_begin")

    def fake_sender_link(_session: Any, name: str, _address: str, handle: int) -> MockSenderLink:
        return MockSenderLink(name=name, _handle=handle)

    with patch.object(links, "SenderLink", fake_sender_link):
        create_task = asyncio.create_task(session.create_sender("test-address"))

        await asyncio.sleep(0)
        assert not create_task.done()

        await session._state_machine.transition("recv_begin")
        session._ready.set()

        link = await create_task
        assert link.name.startswith("sender-test-address")


async def test_session_create_receiver_not_mapped() -> None:
    @dataclass(slots=True)
    class MockReceiverLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    async def callback(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        _delivery_id: int,
        _tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session._state_machine.transition("send_begin")

    def fake_receiver_link(
        _session: Any,
        name: str,
        _address: str,
        handle: int,
        _callback: Any,
        prefetch: int = 100,  # noqa: ARG001
        credit_batch: int = 1,  # noqa: ARG001
    ) -> MockReceiverLink:
        return MockReceiverLink(name=name, _handle=handle)

    with patch.object(links, "ReceiverLink", fake_receiver_link):
        create_task = asyncio.create_task(session.create_receiver("test-address", callback))

        await asyncio.sleep(0)
        assert not create_task.done()

        await session._state_machine.transition("recv_begin")
        session._ready.set()

        link = await create_task
        assert link.name.startswith("receiver-test-address")


async def test_session_create_sender_default_name() -> None:
    @dataclass(slots=True)
    class MockSenderLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    def fake_sender_link(_session: Any, name: str, _address: str, handle: int) -> MockSenderLink:
        return MockSenderLink(name=name, _handle=handle)

    with patch.object(links, "SenderLink", fake_sender_link):
        link = await session.create_sender("test-address", name=None)
        assert link.name == "sender-test-address-0"


async def test_session_create_receiver_default_name() -> None:
    @dataclass(slots=True)
    class MockReceiverLink:
        name: str
        _handle: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    async def callback(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        _delivery_id: int,
        _tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    def fake_receiver_link(
        _session: Any,
        name: str,
        _address: str,
        handle: int,
        _callback: Any,
        prefetch: int = 100,  # noqa: ARG001
        credit_batch: int = 1,  # noqa: ARG001
    ) -> MockReceiverLink:
        return MockReceiverLink(name=name, _handle=handle)

    with patch.object(links, "ReceiverLink", fake_receiver_link):
        link = await session.create_receiver("test-address", callback, name=None)
        assert link.name == "receiver-test-address-0"


async def test_session_create_sender_not_usable_race() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    # Simulate invalidation after mapping: wait_ready passes because _ready is set,
    # but is_usable is False, which triggers the error.
    session._ready.set()  # Set ready so wait_ready succeeds immediately
    session._state_machine.reset(SessionState.UNMAPPED)

    with pytest.raises(SessionError, match="not usable"):
        await session.create_sender("test-address")


async def test_session_create_receiver_not_usable_race() -> None:
    async def callback(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        _delivery_id: int,
        _tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")
    await session._state_machine.transition("recv_begin")

    session._ready.set()  # Set ready so wait_ready succeeds immediately
    session._state_machine.reset(SessionState.UNMAPPED)

    with pytest.raises(SessionError, match="not usable"):
        await session.create_receiver("test-address", callback)


async def test_session_begin_and_end() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.begin()
    assert isinstance(connection.sent[0][1], BeginFrame)

    session._state_machine.transition_sync("recv_begin")

    class DummyLink:
        name = "link"
        _handle = 0
        _remote_handle: int | None = None

        async def detach(self) -> None:
            raise OSError("detach failed")

    session._links["link"] = cast(SenderLink | ReceiverLink, DummyLink())
    await session.end()


async def test_session_begin_uses_configured_incoming_window() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1, incoming_window=12345)

    await session.begin()

    begin = connection.sent[0][1]
    assert isinstance(begin, BeginFrame)
    assert begin.incoming_window == 12345


@pytest.mark.parametrize(
    ("prefetches", "incoming_window"),
    [
        pytest.param([10], 10, id="10_10"),
        pytest.param([2**31, 2**31], 2**32 - 1, id="2_31_2_31_2_32_1"),
    ],
)
async def test_session_receiver_prefetch_raises_incoming_window(
    prefetches: list[int],
    incoming_window: int,
) -> None:
    @dataclass(slots=True)
    class MockReceiverLink:
        session: Session
        name: str
        _address: str
        _handle: int
        _callback: Any
        prefetch: int = 0
        _remote_handle: int | None = None

        async def attach(self) -> None:
            pass

        async def wait_ready(self) -> None:
            pass

        async def detach(self) -> None:
            pass

    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1, incoming_window=4)
    await session.begin()
    session._state_machine.transition_sync("recv_begin")
    connection.sent.clear()

    def fake_receiver_link(  # noqa: PLR0917
        session: Session,
        name: str,
        address: str,
        handle: int,
        callback: Any,
        prefetch: int = 100,
        credit_batch: int = 1,  # noqa: ARG001
    ) -> MockReceiverLink:
        return MockReceiverLink(session, name, address, handle, callback, prefetch)

    with patch.object(links, "ReceiverLink", fake_receiver_link):
        for index, prefetch in enumerate(prefetches):
            await session.create_receiver(f"queue-{index}", lambda *_args: None, prefetch=prefetch)

        assert session._incoming_window == incoming_window
        flow = connection.sent[-1][1]
        assert isinstance(flow, FlowFrame)
        assert flow.handle is None
        assert flow.incoming_window == incoming_window


@pytest.mark.parametrize(
    "detach_error",
    [
        pytest.param(None, id="none"),
        pytest.param(RuntimeError("detach failed"), id="runtimeerror_detach_failed"),
    ],
)
async def test_session_receiver_startup_timeout_removes_link(
    detach_error: RuntimeError | None,
) -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session.begin()
    session._state_machine.transition_sync("recv_begin")

    with (
        patch.object(ReceiverLink, "wait_ready", side_effect=TimeoutError),
        patch.object(ReceiverLink, "detach", side_effect=detach_error),
        pytest.raises(TimeoutError),
    ):
        await session.create_receiver("queue", lambda *_args: None)

    assert not session._links
    assert not session._links_by_handle


async def test_session_cancelled_after_receiver_attach_write_detaches_peer_link() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session.begin()
    session._state_machine.transition_sync("recv_begin")
    connection.sent.clear()
    attach_written = asyncio.Event()
    attach_drained = asyncio.Event()
    send_performative = connection.send_performative

    async def send(channel: int, performative: Any) -> None:
        await send_performative(channel, performative)
        if isinstance(performative, AttachFrame):
            attach_written.set()
            await attach_drained.wait()
        elif isinstance(performative, DetachFrame):
            # The peer can reply to ATTACH while the local DETACH is draining.
            await session.handle_performative(AttachFrame(name="rx", handle=2, role=False))
            await session.handle_performative(DetachFrame(handle=2, closed=True))

    with patch.object(connection, "send_performative", AsyncMock(side_effect=send)):
        starting = asyncio.create_task(
            session.create_receiver("queue", lambda *_args: None, name="rx", prefetch=1),
        )
        try:
            await asyncio.wait_for(attach_written.wait(), 1)
            starting.cancel()
            await asyncio.sleep(0)
        finally:
            attach_drained.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(starting, 1)

    assert [type(frame) for _, frame in connection.sent] == [AttachFrame, DetachFrame]
    assert not session._links
    assert not session._links_by_handle
    assert not session._links_by_remote_handle


async def test_session_handle_attach_detach_flow_disposition() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.begin()
    session._state_machine.transition_sync("recv_begin")

    class FakeLinkForAttach:
        name = "test-link"
        _remote_handle: int | None = None
        detached = False

        async def _handle_attach(self, _attach: AttachFrame) -> None:
            pass

        async def _handle_detach(self, _detach: DetachFrame) -> None:
            self.detached = True

        async def _handle_flow(self, _flow: FlowFrame) -> None:
            pass

        def invalidate(self) -> None:
            self.detached = True

    attach = AttachFrame(name="test-link", handle=5, role=False, source=None, target=None)
    link = FakeLinkForAttach()
    session._links["test-link"] = cast(SenderLink | ReceiverLink, link)
    await session.handle_performative(attach)
    assert link._remote_handle == 5
    assert session._links_by_remote_handle[5] == link

    flow = FlowFrame(
        next_incoming_id=10,
        incoming_window=100,
        next_outgoing_id=1,
        outgoing_window=50,
    )
    await session.handle_performative(flow)

    flow_link = FlowFrame(
        handle=5,
        next_incoming_id=10,
        incoming_window=100,
        next_outgoing_id=1,
        outgoing_window=50,
    )
    await session.handle_performative(flow_link)

    disposition = DispositionFrame(role=True, first=1, settled=True)
    await session.handle_performative(disposition)

    detach = DetachFrame(handle=5)
    await session.handle_performative(detach)
    assert link.detached

    attach_unknown = AttachFrame(name="unknown", handle=10, role=False, source=None, target=None)
    await session.handle_performative(attach_unknown)

    detach_unknown = DetachFrame(handle=99)
    await session.handle_performative(detach_unknown)


async def test_session_disposition_dispatches_to_sender_link() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    sender = SenderLink(session, "sender", "address", 0)
    settlement: asyncio.Future[DeliveryState | None] = asyncio.Future()
    sender._unsettled[3] = settlement
    accepted = Accepted()
    session._links["sender"] = sender

    await session._handle_disposition(
        DispositionFrame(role=True, first=3, settled=True, state=accepted),
    )

    assert settlement.result() is accepted


async def test_session_handle_transfer_and_invalidate() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.begin()
    session._state_machine.transition_sync("recv_begin")

    transferred: list[Any] = []

    class FakeReceiverForTest:
        def __init__(self) -> None:
            self._remote_handle: int | None = 3
            self.detached = False

        async def _handle_transfer(self, frame: TransferFrame) -> None:
            transferred.append(frame)

        def invalidate(self) -> None:
            self.detached = True

    fake_receiver = FakeReceiverForTest()

    original_isinstance = isinstance

    def mock_isinstance(obj: Any, classinfo: Any) -> bool:
        if obj is fake_receiver and classinfo is ReceiverLink:
            return True
        return original_isinstance(obj, classinfo)

    with patch.object(builtins, "isinstance", mock_isinstance):
        session._links["receiver"] = cast(SenderLink | ReceiverLink, fake_receiver)
        session._links_by_remote_handle[3] = cast(SenderLink | ReceiverLink, fake_receiver)

        transfer = TransferFrame(handle=3, delivery_id=1, delivery_tag=b"tag1")
        await session.handle_performative(transfer)
        assert len(transferred) == 1

        transfer_unknown = TransferFrame(handle=99, delivery_id=2, delivery_tag=b"tag2")
        await session.handle_performative(transfer_unknown)

        class FakeSenderForTest:
            def __init__(self) -> None:
                self._remote_handle: int | None = 4

            def invalidate(self) -> None:
                pass

        fake_sender = FakeSenderForTest()
        session._links["sender"] = cast(SenderLink | ReceiverLink, fake_sender)
        session._links_by_remote_handle[4] = cast(SenderLink | ReceiverLink, fake_sender)
        transfer_sender = TransferFrame(handle=4, delivery_id=3, delivery_tag=b"tag3")
        await session.handle_performative(transfer_sender)

        session.invalidate()
        assert session.state == SessionState.UNMAPPED
        assert fake_receiver.detached


async def test_session_sends_flow_before_incoming_window_exhaustion() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._incoming_window = 4
    session._incoming_flow_threshold = 2

    await session.begin()
    session._state_machine.transition_sync("recv_begin")
    connection.sent.clear()

    class FakeReceiverForFlow:
        async def _handle_transfer(self, _frame: TransferFrame) -> None:
            return None

    fake_receiver = FakeReceiverForFlow()
    original_isinstance = isinstance

    def mock_isinstance(obj: Any, classinfo: Any) -> bool:
        if obj is fake_receiver and classinfo is ReceiverLink:
            return True
        return original_isinstance(obj, classinfo)

    with patch.object(builtins, "isinstance", mock_isinstance):
        session._links_by_remote_handle[3] = cast(SenderLink | ReceiverLink, fake_receiver)

        await session.handle_performative(TransferFrame(handle=3, delivery_id=1, delivery_tag=b"1"))
        assert connection.sent == []

        await session.handle_performative(TransferFrame(handle=3, delivery_id=2, delivery_tag=b"2"))

        assert len(connection.sent) == 1
        channel, flow = connection.sent[0]
        assert channel == 1
        assert isinstance(flow, FlowFrame)
        assert flow.handle is None
        assert flow.next_incoming_id == 2
        assert flow.incoming_window == 4


async def test_session_rejects_transfer_beyond_incoming_window() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._incoming_window = 1
    session._incoming_flow_threshold = 10

    await session._record_incoming_transfer()

    with pytest.raises(SessionError, match="incoming window"):
        await session._record_incoming_transfer()


async def test_session_remote_incoming_window_clamps_when_exhausted() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._next_outgoing_id = 11

    flow = FlowFrame(
        next_incoming_id=10,
        incoming_window=1,
        next_outgoing_id=0,
        outgoing_window=100,
    )
    await session._handle_flow(flow)

    assert session._remote_incoming_window == 0


async def test_session_wait_for_remote_incoming_window_timeout_clears_event() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._remote_incoming_window = 0
    session._remote_incoming_window_available.set()

    with pytest.raises(asyncio.TimeoutError):
        await session.wait_for_remote_incoming_window(timeout=0.01)

    assert not session._remote_incoming_window_available.is_set()


def test_session_consume_remote_incoming_window_clears_empty_event() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._remote_incoming_window = 0
    session._remote_incoming_window_available.set()

    session.consume_remote_incoming_window()

    assert not session._remote_incoming_window_available.is_set()


def test_session_consume_remote_incoming_window_decrements_available_window() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._remote_incoming_window = 2
    session._remote_incoming_window_available.set()

    session.consume_remote_incoming_window()

    assert session._remote_incoming_window == 1
    assert session._remote_incoming_window_available.is_set()


def test_session_allocate_outgoing_delivery_id_increments() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    assert session.allocate_outgoing_delivery_id() == 0
    assert session.allocate_outgoing_delivery_id() == 1


async def test_session_handle_begin_clears_empty_remote_incoming_window() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session.begin()
    session._remote_incoming_window_available.set()

    await session.handle_performative(
        BeginFrame(next_outgoing_id=0, incoming_window=0, outgoing_window=100),
    )

    assert session._remote_incoming_window == 0
    assert not session._remote_incoming_window_available.is_set()


async def test_session_wait_ready_timeout() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.begin()

    with pytest.raises(asyncio.TimeoutError):
        await session.wait_ready(timeout=0.01)


async def test_session_handle_end_various_states() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session.begin()
    session._state_machine.transition_sync("recv_begin")

    end = EndFrame()
    await session.handle_performative(end)


@patch.object(
    session_module.Session,
    "wait_ready",
    side_effect=asyncio.TimeoutError,
)
async def test_session_create_sender_not_ready(_mock_wait_ready: MagicMock) -> None:  # noqa: PT019
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    with pytest.raises((SessionError, asyncio.TimeoutError)):
        await session.create_sender("queue", name="test-sender")


async def test_session_wait_for_remote_incoming_window_returns_when_flow_opens_it() -> None:
    session = Session(cast(AmqpConnection, FakeConnection()), channel=1)
    # With room available it returns at once.
    session._remote_incoming_window = 1
    await session.wait_for_remote_incoming_window(timeout=0.01)

    session._remote_incoming_window = 0
    waiting = asyncio.create_task(session.wait_for_remote_incoming_window(timeout=1))
    await asyncio.sleep(0)
    await session._handle_flow(
        FlowFrame(next_incoming_id=0, incoming_window=5, next_outgoing_id=0, outgoing_window=100),
    )
    await waiting

    assert session._remote_incoming_window == 5
    assert session._remote_incoming_window_available.is_set()


async def test_session_flow_without_next_incoming_id_keeps_remote_incoming_window() -> None:
    session = Session(cast(AmqpConnection, FakeConnection()), channel=1)
    window = session._remote_incoming_window

    await session._handle_flow(FlowFrame(incoming_window=0, next_outgoing_id=4, outgoing_window=10))

    assert session._remote_incoming_window == window
    assert session._remote_outgoing_window == 10


async def test_session_unmapped_incoming_window_growth_sends_no_flow() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)

    await session._ensure_incoming_window(session._incoming_window + 10)

    assert connection.sent == []


async def test_session_end_before_mapped_sends_no_end_frame() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    await session._state_machine.transition("send_begin")

    await session.end()

    assert not any(isinstance(frame, EndFrame) for _, frame in connection.sent)


async def test_session_end_reply_after_own_end_is_not_answered() -> None:
    connection = FakeConnection()
    session = Session(cast(AmqpConnection, connection), channel=1)
    session._state_machine.reset(SessionState.END_SENT)

    await session.handle_performative(EndFrame())

    assert connection.sent == []
    assert session._state_machine.state == SessionState.UNMAPPED


async def test_session_disposition_from_remote_sender_is_not_dispatched() -> None:
    session = Session(cast(AmqpConnection, FakeConnection()), channel=1)
    sender = SenderLink(session, "sender", "address", 0)
    settlement: asyncio.Future[DeliveryState | None] = asyncio.Future()
    sender._unsettled[3] = settlement
    session._links["sender"] = sender

    await session._handle_disposition(DispositionFrame(role=False, first=3, settled=True))

    assert not settlement.done()
