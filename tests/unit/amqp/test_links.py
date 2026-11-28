from __future__ import annotations

import asyncio
import json
from typing import Any, cast
from unittest.mock import Mock, patch

import pytest

import repid.connections.amqp.protocol.links as links_module
from repid.connections.amqp._uamqp._encode import message_to_transfer_frames
from repid.connections.amqp._uamqp.message import Message, Properties
from repid.connections.amqp._uamqp.outcomes import Accepted, DeliveryState
from repid.connections.amqp._uamqp.performatives import (
    AttachFrame,
    DetachFrame,
    DispositionFrame,
    FlowFrame,
    TransferFrame,
)
from repid.connections.amqp.protocol.links import (
    Link,
    LinkError,
    ReceiverLink,
    SenderLink,
    Subscription,
    _ReceivedHeaders,
)
from repid.connections.amqp.protocol.states import LinkState
from repid.connections.amqp.protocol.transport import AmqpTransport, TransportConfig

from .utils import (
    FakeConnection,
    FakeSession,
)


async def test_link_without_attach_implementation_sends_no_frames(session: Any) -> None:
    class UnsupportedLink(Link):
        async def attach(self) -> None:
            await super().attach()

        async def _handle_flow(self, flow: FlowFrame) -> None:  # noqa: ARG002
            return None

    link = UnsupportedLink(session, "unsupported", "queue", 0, role=False)
    with pytest.raises(NotImplementedError):
        await link.attach()

    assert session.connection.sent == []
    assert not link.is_usable


async def test_sender_link_flow_consumed_credit() -> None:
    session = Mock()
    link = SenderLink(session, "name", "addr", 0)
    link._delivery_count = 12
    link._link_credit = 5

    flow = FlowFrame(
        handle=0,
        delivery_count=10,
        link_credit=10,
        next_incoming_id=0,
        incoming_window=100,
        next_outgoing_id=0,
        outgoing_window=100,
    )
    await link._handle_flow(flow)

    assert link._link_credit == 8


async def test_sender_link_flow_zero_credit() -> None:
    session = Mock()
    link = SenderLink(session, "name", "addr", 0)
    link._credit_available.set()

    flow = FlowFrame(
        handle=0,
        link_credit=0,
        next_incoming_id=0,
        incoming_window=0,
        next_outgoing_id=0,
        outgoing_window=0,
    )
    await link._handle_flow(flow)

    assert not link._credit_available.is_set()


async def test_receiver_process_message_types() -> None:
    session = Mock()
    link = ReceiverLink(session, "name", "addr", 0, Mock())
    link._callback = Mock()

    with patch.object(
        links_module,
        "transfer_frames_to_message",
    ) as mock_conv:
        msg_str = Message(value="hello")
        mock_conv.return_value = msg_str
        link._incoming_transfers = [TransferFrame(handle=0, delivery_id=1, delivery_tag=b"1")]
        await link._process_message()
        link._callback.assert_called_with(b"hello", None, 1, b"1", link, None)

        msg_obj = Message(value={"k": "v"})
        mock_conv.return_value = msg_obj
        link._incoming_transfers = [TransferFrame(handle=0, delivery_id=2, delivery_tag=b"2")]
        await link._process_message()
        link._callback.assert_called_with(b'{"k": "v"}', None, 2, b"2", link, None)

        msg_head = Message(value=b"b", application_properties={"h": "v"})
        mock_conv.return_value = msg_head
        link._incoming_transfers = [TransferFrame(handle=0, delivery_id=3, delivery_tag=b"3")]
        await link._process_message()
        args = link._callback.call_args[0]
        assert args[1] == {"h": "v"}

        msg_seq = Message(sequence=[["x", 1]])
        mock_conv.return_value = msg_seq
        link._incoming_transfers = [TransferFrame(handle=0, delivery_id=4, delivery_tag=b"4")]
        await link._process_message()
        link._callback.assert_called_with(b'[["x", 1]]', None, 4, b"4", link, None)

        msg_empty = Message()
        mock_conv.return_value = msg_empty
        link._incoming_transfers = [TransferFrame(handle=0, delivery_id=5, delivery_tag=b"5")]
        await link._process_message()
        link._callback.assert_called_with(b"", None, 5, b"5", link, None)


async def test_transport_configure_keepalive_no_writer() -> None:
    config = TransportConfig("localhost", 5672)
    transport = AmqpTransport(config)
    transport._configure_keepalive()
    # verify no error and return (implicit coverage)


@pytest.fixture
def session() -> Any:
    connection = FakeConnection(max_frame_size=512)
    return FakeSession(connection=connection, channel=1)


@pytest.fixture
def sender(session: Any) -> SenderLink:
    return SenderLink(session, "test-sender", "test-queue", 0)


@pytest.fixture
def receiver(session: Any) -> ReceiverLink:
    return ReceiverLink(session, "test-receiver", "test-queue", 0, lambda *_: None)


async def test_sender_link_attach(sender: SenderLink) -> None:
    await sender.attach()

    assert sender.state == LinkState.ATTACH_SENT

    assert len(cast(Any, sender.session.connection).sent) == 1
    attach = cast(Any, sender.session.connection).sent[0][1]
    assert isinstance(attach, AttachFrame)
    assert attach.target is not None
    assert attach.target.address == sender.address
    assert attach.name == sender.name
    assert attach.handle == sender.handle

    attach_response = AttachFrame(
        name="test-sender",
        handle=1,
        role=True,
        source=None,
        target=None,
    )
    await sender._handle_attach(attach_response)

    assert sender.state == LinkState.ATTACHED
    assert sender.is_attached
    assert sender.is_usable


async def test_sender_link_send_message(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    sender._link_credit = 10
    sender._credit_available.set()

    payload = b"hello world"
    await sender.send(payload)

    assert len(cast(Any, sender.session.connection).sent) == 1
    frame = cast(Any, sender.session.connection).sent[0][1]
    assert isinstance(frame, TransferFrame)
    assert not frame.more
    assert frame.settled is True


async def test_sender_link_send_waits_for_credit(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    assert sender.link_credit == 0
    assert not sender._credit_available.is_set()

    send_task = asyncio.create_task(sender.send(b"hello"))

    await asyncio.sleep(0.01)
    assert not send_task.done()

    flow = FlowFrame(
        next_incoming_id=0,
        incoming_window=100,
        next_outgoing_id=0,
        outgoing_window=100,
        handle=0,
        delivery_count=0,
        link_credit=1,
    )
    await sender._handle_flow(flow)

    await send_task

    assert sender.link_credit == 0
    assert not sender._credit_available.is_set()

    assert len(cast(Any, sender.session.connection).sent) == 1
    frame = cast(Any, sender.session.connection).sent[0][1]
    assert isinstance(frame, TransferFrame)


async def test_sender_link_send_waits_for_remote_session_window(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")
    sender._link_credit = 1
    sender._credit_available.set()
    sender.session._remote_incoming_window = 0

    send_task = asyncio.create_task(sender.send(b"hello", _timeout=0.05))
    await asyncio.sleep(0.01)
    assert not send_task.done()

    sender.session._remote_incoming_window = 1
    sender.session._remote_incoming_window_available.set()

    await send_task
    assert sender.session._remote_incoming_window == 0
    assert len(cast(Any, sender.session.connection).sent) == 1
    assert isinstance(cast(Any, sender.session.connection).sent[0][1], TransferFrame)


async def test_sender_link_unsettled_send_waits_for_accepted_disposition(
    sender: SenderLink,
) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")
    sender._link_credit = 1
    sender._credit_available.set()

    send_task = asyncio.create_task(sender.send(b"hello", settled=False, _timeout=0.5))
    await asyncio.sleep(0)

    assert not send_task.done()
    assert 0 in sender._unsettled

    await sender._handle_disposition(
        DispositionFrame(role=True, first=0, settled=True, state=Accepted()),
    )

    await send_task
    assert sender._unsettled == {}


async def test_sender_link_unsettled_send_rejects_non_accepted_disposition(
    sender: SenderLink,
) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")
    sender._link_credit = 1
    sender._credit_available.set()

    send_task = asyncio.create_task(sender.send(b"hello", settled=False, _timeout=0.5))
    await asyncio.sleep(0)

    await sender._handle_disposition(DispositionFrame(role=True, first=0, settled=True))

    with pytest.raises(LinkError, match="Delivery was not accepted"):
        await send_task


async def test_sender_link_unsettled_send_timeout_clears_unsettled(
    sender: SenderLink,
) -> None:
    future: asyncio.Future[DeliveryState | None] = asyncio.Future()
    sender._unsettled[0] = future

    with pytest.raises(LinkError, match="Timeout waiting for delivery settlement"):
        await sender._wait_for_delivery_settlement(0, future, 0.01)

    assert sender._unsettled == {}


async def test_sender_link_discard_unsettled_delivery_cancels_future(sender: SenderLink) -> None:
    future: asyncio.Future[DeliveryState | None] = asyncio.Future()
    sender._unsettled[0] = future

    sender._discard_unsettled_delivery(0, future)

    assert sender._unsettled == {}
    assert future.cancelled()


async def test_sender_link_unsettled_delivery_ids_are_session_scoped(session: Any) -> None:
    sender_one = SenderLink(session, "sender-one", "queue-one", 0)
    sender_two = SenderLink(session, "sender-two", "queue-two", 1)
    for sender in (sender_one, sender_two):
        sender._state_machine.transition_sync("send_attach")
        sender._state_machine.transition_sync("recv_attach")
        sender._link_credit = 1
        sender._credit_available.set()

    send_one = asyncio.create_task(sender_one.send(b"one", settled=False, _timeout=0.5))
    send_two = asyncio.create_task(sender_two.send(b"two", settled=False, _timeout=0.5))
    for _ in range(3):
        await asyncio.sleep(0)

    sent_frames = [
        frame for _, frame in session.connection.sent if isinstance(frame, TransferFrame)
    ]
    assert [frame.delivery_id for frame in sent_frames] == [0, 1]
    assert 0 in sender_one._unsettled
    assert 1 in sender_two._unsettled

    disposition = DispositionFrame(role=True, first=0, settled=True, state=Accepted())
    await sender_one._handle_disposition(disposition)
    await sender_two._handle_disposition(disposition)

    await send_one
    assert not send_two.done()

    await sender_two._handle_disposition(
        DispositionFrame(role=True, first=1, settled=True, state=Accepted()),
    )
    await send_two


async def test_sender_link_send_timeout_waiting_for_session_window(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")
    sender._link_credit = 1
    sender._credit_available.set()

    with (
        patch.object(
            sender.session,
            "wait_for_remote_incoming_window",
            side_effect=asyncio.TimeoutError,
        ),
        pytest.raises(LinkError, match="Timeout waiting for session window"),
    ):
        await sender.send(b"hello", _timeout=0.01)

    assert sender.link_credit == 1
    assert sender._credit_available.is_set()


async def test_sender_link_send_timeout_waiting_for_credit(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    assert sender.link_credit == 0

    with pytest.raises(LinkError, match="Timeout waiting for link credit"):
        await sender.send(b"hello", _timeout=0.01)


async def test_sender_link_send_large_message(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    sender._link_credit = 10
    sender._credit_available.set()

    # Small max frame size forces fragmentation
    sender.session.connection.max_frame_size = 64  # pyrefly: ignore[read-only]

    payload = b"x" * 100
    await sender.send(payload)

    assert len(cast(Any, sender.session.connection).sent) > 1

    for _, frame in cast(Any, sender.session.connection).sent[:-1]:
        assert isinstance(frame, TransferFrame)
        assert frame.more is True

    last_frame = cast(Any, sender.session.connection).sent[-1][1]
    assert isinstance(last_frame, TransferFrame)
    assert frame.more is True  # previous frame has more=True


async def test_sender_link_flow_control(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    assert sender.link_credit == 0

    flow = FlowFrame(
        next_incoming_id=0,
        incoming_window=100,
        next_outgoing_id=0,
        outgoing_window=100,
        handle=0,
        delivery_count=0,
        link_credit=10,
    )
    await sender._handle_flow(flow)

    assert sender.link_credit == 10

    flow.delivery_count = 0
    flow.link_credit = 5
    await sender._handle_flow(flow)

    assert sender.link_credit == 5


async def test_sender_link_not_usable(sender: SenderLink) -> None:
    with pytest.raises(LinkError):
        await sender.send(b"test")


async def test_receiver_link_attach(receiver: ReceiverLink) -> None:
    await receiver.attach()

    assert receiver.state == LinkState.ATTACH_SENT
    assert len(cast(Any, receiver.session.connection).sent) == 1

    attach_response = AttachFrame(
        name="test-receiver",
        handle=1,
        role=False,
        source=None,
        target=None,
    )
    await receiver._handle_attach(attach_response)

    assert receiver.state == LinkState.ATTACHED

    connection = cast(Any, receiver.session.connection)
    assert len(connection.sent) == 2
    assert isinstance(connection.sent[1][1], FlowFrame)


async def test_receiver_link_uses_remote_initial_delivery_count(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    attach_response = AttachFrame(
        name="test-receiver",
        handle=1,
        role=False,
        source=None,
        target=None,
        initial_delivery_count=42,
    )
    await receiver._handle_attach(attach_response)

    assert receiver._delivery_count == 42
    flow = cast(Any, receiver.session.connection).sent[-1][1]
    assert isinstance(flow, FlowFrame)
    assert flow.delivery_count == 42


async def test_receiver_link_receive_message(receiver: ReceiverLink) -> None:
    received = []

    def on_message(
        body: bytes,
        headers: _ReceivedHeaders | None,
        _delivery_id: int,
        _delivery_tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        received.append((body, headers))

    receiver._callback = on_message

    msg = Message(data=[b"test-data"])
    frames = list(message_to_transfer_frames(msg, 512, 0, b"0", True))

    await receiver._handle_transfer(frames[0])

    assert len(received) == 1
    assert received[0][0] == b"test-data"


async def test_receiver_link_discards_aborted_transfer(receiver: ReceiverLink) -> None:
    receiver._callback = Mock()
    transfer = TransferFrame(
        handle=0,
        delivery_id=1,
        delivery_tag=b"1",
        aborted=True,
        payload=b"bad",
    )

    await receiver._handle_transfer(transfer)

    receiver._callback.assert_not_called()
    assert receiver._incoming_transfers == []


async def test_receiver_link_aborted_transfer_replenishes_credit(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()
    receiver._prefetch = 4
    receiver._link_credit = 3

    transfer = TransferFrame(
        handle=0,
        delivery_id=1,
        delivery_tag=b"1",
        aborted=True,
    )

    await receiver._handle_transfer(transfer)

    assert receiver.link_credit == 3
    assert isinstance(cast(Any, receiver.session.connection).sent[-1][1], FlowFrame)


async def test_receiver_link_aborted_transfer_with_no_credit(receiver: ReceiverLink) -> None:
    receiver._callback = Mock()
    receiver._link_credit = 0

    await receiver._handle_transfer(TransferFrame(handle=0, delivery_id=1, aborted=True))

    assert receiver.link_credit == 0
    assert cast(Any, receiver.session.connection).sent == []


async def test_receiver_link_aborted_continuation_releases_first_delivery_credit(
    receiver: ReceiverLink,
) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()
    receiver._prefetch = 2
    receiver._link_credit = 2

    await receiver._handle_transfer(
        TransferFrame(handle=0, delivery_id=7, delivery_tag=b"7", more=True),
    )
    assert receiver.link_credit == 1

    await receiver._handle_transfer(TransferFrame(handle=0, aborted=True))

    assert receiver.link_credit == 2
    assert receiver._incoming_transfers == []
    assert receiver._credit_pending_delivery_ids == set()


async def test_receiver_link_send_disposition(receiver: ReceiverLink) -> None:
    await receiver._send_disposition(42, Accepted())

    sent = cast(Any, receiver.session.connection).sent
    assert isinstance(sent[-1][1], DispositionFrame)
    assert sent[-1][1].first == 42
    assert receiver._delivery_settled_by_callback is True


async def test_receiver_link_settle_delivery_sends_disposition_and_releases_credit(
    receiver: ReceiverLink,
) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()
    receiver._prefetch = 1
    receiver._link_credit = 0
    receiver._credit_pending_delivery_ids.add(42)

    await receiver.settle_delivery(42, Accepted())

    sent = cast(Any, receiver.session.connection).sent
    assert isinstance(sent[0][1], DispositionFrame)
    assert isinstance(sent[1][1], FlowFrame)
    assert receiver.link_credit == 1


@pytest.mark.parametrize(
    "close_mode",
    [
        pytest.param("detach", id="detach"),
        pytest.param("remote_detach", id="remote_detach"),
        pytest.param("invalidate", id="invalidate"),
    ],
)
async def test_receiver_link_closure_disables_late_settlement(
    receiver: ReceiverLink,
    close_mode: str,
) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    receiver._credit_pending_delivery_ids.add(42)
    receiver._link_credit = 0

    if close_mode == "detach":
        await receiver.detach()
    elif close_mode == "remote_detach":
        await receiver._handle_detach(DetachFrame(handle=receiver.handle, closed=True))
    else:
        receiver.invalidate()

    sent = cast(Any, receiver.session.connection).sent
    sent.clear()
    await receiver.settle_delivery(42, Accepted())
    assert receiver._credit_pending_delivery_ids == set()
    assert sent == []


async def test_receiver_link_multi_frame_uses_first_transfer_delivery_metadata(
    receiver: ReceiverLink,
) -> None:
    received: list[tuple[int, bytes]] = []

    def on_message(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        delivery_id: int,
        delivery_tag: bytes,
        _link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        received.append((delivery_id, delivery_tag))

    receiver._callback = on_message
    msg = Message(data=[b"x" * 200])
    frames = list(
        message_to_transfer_frames(
            msg,
            64,
            0,
            b"first-tag",
            123,
            settled=True,
        ),
    )
    assert len(frames) > 1
    assert frames[-1].delivery_id is None
    assert frames[-1].delivery_tag is None

    for frame in frames:
        await receiver._handle_transfer(frame)

    assert received == [(123, b"first-tag")]


async def test_receiver_link_flow_echo(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()

    flow = FlowFrame(
        next_incoming_id=0,
        incoming_window=100,
        next_outgoing_id=0,
        outgoing_window=100,
        handle=0,
        delivery_count=0,
        link_credit=10,
        echo=True,
    )
    await receiver._handle_flow(flow)

    assert len(cast(Any, receiver.session.connection).sent) == 1
    assert isinstance(cast(Any, receiver.session.connection).sent[0][1], FlowFrame)


async def test_receiver_link_credit_replenish(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()

    receiver._prefetch = 4
    receiver._link_credit = 4

    def defer_credit(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        delivery_id: int,
        _delivery_tag: bytes,
        link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        link.defer_delivery_credit(delivery_id)

    receiver._callback = defer_credit

    msg = Message(data=[b"test"])
    frames = list(message_to_transfer_frames(msg, 512, 0, delivery_tag=b"0", delivery_id=0))

    await receiver._handle_transfer(frames[0])

    # Credit is consumed by receipt and held while processing is deferred.
    assert receiver.link_credit == 3
    assert len(cast(Any, receiver.session.connection).sent) == 0

    await receiver.release_delivery_credit(0)

    assert receiver.link_credit == 4
    assert len(receiver.session.connection.sent) == 1  # pyrefly: ignore[missing-attribute]
    assert isinstance(receiver.session.connection.sent[-1][1], FlowFrame)  # pyrefly: ignore[bad-index]


async def test_receiver_link_advertises_restored_credit_in_batches(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    sent = cast(Any, receiver.session.connection).sent
    sent.clear()
    # Restored credit is advertised two deliveries at a time.
    receiver._prefetch = 8
    receiver._link_credit = 8
    receiver._credit_batch = 2

    def defer_credit(
        _body: bytes,
        _headers: _ReceivedHeaders | None,
        delivery_id: int,
        _delivery_tag: bytes,
        link: ReceiverLink,
        _properties: Properties | None,
    ) -> None:
        link.defer_delivery_credit(delivery_id)

    receiver._callback = defer_credit
    for delivery_id in range(3):
        await receiver._handle_transfer(
            TransferFrame(handle=0, delivery_id=delivery_id, delivery_tag=b"t"),
        )
    assert receiver.link_credit == 5

    await receiver.release_delivery_credit(0)
    assert receiver.link_credit == 6
    assert sent == []

    await receiver.release_delivery_credit(1)
    assert len(sent) == 1
    flow = sent[0][1]
    assert isinstance(flow, FlowFrame)
    assert flow.link_credit == 7
    assert flow.delivery_count == 3

    # Any FLOW advertises the absolute credit, so restored credit counts from it.
    await receiver._handle_flow(
        FlowFrame(
            next_incoming_id=0,
            incoming_window=1,
            next_outgoing_id=0,
            outgoing_window=1,
            handle=0,
            echo=True,
        ),
    )
    await receiver.release_delivery_credit(2)
    assert len(sent) == 2
    assert receiver.link_credit == 8


async def test_receiver_link_prefetch_one_replenishes_credit(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()
    receiver._prefetch = 1
    receiver._link_credit = 1

    msg = Message(data=[b"test"])
    frames = list(message_to_transfer_frames(msg, 512, 0, delivery_tag=b"0", delivery_id=0))

    await receiver._handle_transfer(frames[0])

    assert receiver.link_credit == 1
    assert len(receiver.session.connection.sent) == 1  # pyrefly: ignore[missing-attribute]
    flow = receiver.session.connection.sent[-1][1]  # pyrefly: ignore[bad-index]
    assert isinstance(flow, FlowFrame)
    assert flow.link_credit == 1


async def test_receiver_process_message_callback_async(receiver: ReceiverLink) -> None:
    future: asyncio.Future[bytes] = asyncio.Future()

    async def on_message(body: bytes, *_: Any) -> None:
        future.set_result(body)

    receiver._callback = on_message

    msg = Message(data=[b"async-test"])
    frames = list(message_to_transfer_frames(msg, 512, 0, b"0", True))

    await receiver._handle_transfer(frames[0])

    result = await future
    assert result == b"async-test"


async def test_receiver_process_message_json_body(receiver: ReceiverLink) -> None:
    received = []
    receiver._callback = lambda body, *_: received.append(body)

    data = json.dumps({"key": "value"}).encode()
    msg = Message(data=[data])
    frames = list(message_to_transfer_frames(msg, 512, 0, b"0", True))

    await receiver._handle_transfer(frames[0])

    assert len(received) == 1
    assert json.loads(received[0].decode()) == {"key": "value"}


async def test_receiver_process_message_str_body(receiver: ReceiverLink) -> None:
    received = []
    receiver._callback = lambda body, *_: received.append(body)

    msg = Message(data=[b"string-body"])
    frames = list(message_to_transfer_frames(msg, 512, 0, b"0", True))

    await receiver._handle_transfer(frames[0])

    assert received[0] == b"string-body"


async def test_receiver_process_message_error(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    receiver.session.connection.sent.clear()  # pyrefly: ignore[missing-attribute]

    receiver._callback = Mock(side_effect=ValueError("Callback error"))
    receiver._prefetch = receiver._link_credit = 4

    msg = Message(data=[b"data"])
    frames = list(message_to_transfer_frames(msg, 512, 0, delivery_tag=b"0", delivery_id=0))

    await receiver._handle_transfer(frames[0])

    assert len(receiver._incoming_transfers) == 0
    assert receiver._delivery_count == 1
    assert receiver.link_credit == receiver._prefetch
    assert len(receiver.session.connection.sent) == 1  # pyrefly: ignore[missing-attribute]


async def test_link_detach(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    await sender.detach()

    assert sender.state == LinkState.DETACH_SENT
    assert len(cast(Any, sender.session.connection).sent) == 1
    assert isinstance(cast(Any, sender.session.connection).sent[0][1], DetachFrame)

    await sender._handle_detach(DetachFrame(handle=0, closed=True))

    assert sender.state == LinkState.DETACHED
    assert sender.closed


async def test_link_detach_remote_initiated(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    await sender._handle_detach(DetachFrame(handle=0, closed=True))

    assert len(cast(Any, sender.session.connection).sent) == 1
    assert isinstance(cast(Any, sender.session.connection).sent[0][1], DetachFrame)

    assert sender.state == LinkState.DETACHED


async def test_link_detach_already_detached(sender: SenderLink) -> None:
    sender._state_machine.reset(LinkState.DETACHED)

    await sender.detach()

    assert len(sender.session.connection.sent) == 0  # pyrefly: ignore[missing-attribute]


async def test_link_detach_error(sender: SenderLink) -> None:
    sender._state_machine.transition_sync("send_attach")
    sender._state_machine.transition_sync("recv_attach")

    with patch.object(sender.session.connection, "send_performative", Mock(side_effect=OSError)):
        await sender.detach()
    # Should swallow error

    # Should still remove link
    # (Checking if _remove_link was called on session - easiest via checking session.links if we had it populated)
    # But here we just check no unexpected raise


async def test_link_invalidate(sender: SenderLink) -> None:
    wait_task = asyncio.create_task(sender.wait_ready())

    sender.invalidate()

    assert sender.state == LinkState.DETACHED
    assert sender._invalidated

    with pytest.raises(LinkError, match="invalidated"):
        await wait_task


async def test_link_wait_ready_timeout(sender: SenderLink) -> None:
    with pytest.raises(asyncio.TimeoutError):
        await sender.wait_ready(timeout=0.01)


async def test_subscription(receiver: ReceiverLink) -> None:
    sub = Subscription(receiver)

    assert sub.link is receiver
    assert not sub.is_active  # Connection not connected in fixture usually

    receiver.session.connection.is_connected = True  # pyrefly: ignore[read-only]
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")  # make usable

    assert sub.is_active

    await sub.cancel()
    assert receiver.state == LinkState.DETACH_SENT


async def test_receiver_set_credit(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    receiver.session.connection.sent.clear()  # pyrefly: ignore[missing-attribute]

    await receiver.set_credit(500)

    assert receiver.link_credit == 500
    assert len(receiver.session.connection.sent) == 1  # pyrefly: ignore[missing-attribute]
    assert isinstance(receiver.session.connection.sent[0][1], FlowFrame)  # pyrefly: ignore[bad-index]


async def test_receiver_set_credit_rejects_negative_credit(receiver: ReceiverLink) -> None:
    with pytest.raises(ValueError, match="credit must be non-negative"):
        await receiver.set_credit(-1)


async def test_link_wait_ready_returns_once_attached(sender: SenderLink) -> None:
    sender._ready.set()

    await sender.wait_ready(timeout=0.01)

    assert not sender._invalidated


async def test_link_detach_while_detach_in_flight_sends_nothing(sender: SenderLink) -> None:
    sender._state_machine.reset(LinkState.DETACH_SENT)

    with patch.object(sender.session, "_remove_link") as remove_link:
        await sender.detach()

    assert cast(Any, sender.session.connection).sent == []
    remove_link.assert_called_once_with(sender)


async def test_sender_link_flow_without_credit_keeps_credit() -> None:
    link = SenderLink(Mock(), "name", "addr", 0)
    link._link_credit = 5

    await link._handle_flow(
        FlowFrame(
            handle=0,
            link_credit=None,
            next_incoming_id=0,
            incoming_window=100,
            next_outgoing_id=0,
            outgoing_window=100,
        ),
    )

    assert link._link_credit == 5


async def test_receiver_link_flow_without_echo_sends_nothing(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()

    await receiver._handle_flow(
        FlowFrame(
            next_incoming_id=0,
            incoming_window=100,
            next_outgoing_id=0,
            outgoing_window=100,
            handle=0,
            delivery_count=0,
            link_credit=10,
        ),
    )

    assert cast(Any, receiver.session.connection).sent == []


def test_receiver_empty_list_body_is_empty_bytes() -> None:
    assert ReceiverLink._body_to_bytes([]) == b""


async def test_receiver_link_release_at_full_prefetch_sends_no_flow(receiver: ReceiverLink) -> None:
    receiver._state_machine.transition_sync("send_attach")
    receiver._state_machine.transition_sync("recv_attach")
    cast(Any, receiver.session.connection).sent.clear()
    receiver._prefetch = 10
    receiver._link_credit = 10
    receiver._credit_pending_delivery_ids.add(7)

    await receiver.release_delivery_credit(7)

    assert receiver.link_credit == 10
    assert cast(Any, receiver.session.connection).sent == []


def test_receiver_link_rejects_a_credit_batch_below_one(receiver: ReceiverLink) -> None:
    with pytest.raises(ValueError, match="credit_batch must be at least 1"):
        ReceiverLink(receiver.session, "r", "addr", 1, receiver._callback, credit_batch=0)
