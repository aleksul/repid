from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable

import pytest

from repid.connections.abc import MessageAction, ReceivedMessageT, ServerT, SubscriberT
from repid.data import MessageData
from tests.intake import callback_intake
from tests.integration.brokers import BROKERS, CONTRACT_CHANNELS

CHANNEL, REPLY_CHANNEL = CONTRACT_CHANNELS
RUN_HEADER = "x-repid-contract-run"
DELIVERY_TIMEOUT = 10.0

Settle = Callable[[ReceivedMessageT], Awaitable[None]]


class Inbox:
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self._deliveries: dict[str, asyncio.Queue[ReceivedMessageT]] = {
            channel: asyncio.Queue() for channel in CONTRACT_CHANNELS
        }

    def headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        return {**(extra or {}), RUN_HEADER: self.run_id}

    def message(
        self,
        payload: bytes,
        *,
        headers: dict[str, str] | None = None,
        content_type: str | None = None,
        reply_to: str | None = None,
    ) -> MessageData:
        return MessageData(
            payload=payload,
            headers=self.headers(headers),
            content_type=content_type,
            reply_to=reply_to,
        )

    async def handle(self, message: ReceivedMessageT) -> None:
        # Leftovers of earlier or failed tests share the channels; settle them out of the way.
        if (message.headers or {}).get(RUN_HEADER) != self.run_id:
            await message.ack()
            return
        await self._deliveries[message.channel].put(message)

    async def next(self, channel: str = CHANNEL) -> ReceivedMessageT:
        return await asyncio.wait_for(self._deliveries[channel].get(), DELIVERY_TIMEOUT)


@pytest.fixture(
    params=[
        pytest.param(target, id=target, marks=pytest.mark.integration_target(name=target))
        for target in BROKERS
    ],
)
def broker_name(request: pytest.FixtureRequest) -> str:
    name: str = request.param
    return name


@pytest.fixture
def broker(request: pytest.FixtureRequest, broker_name: str) -> ServerT:
    # Brokers start from a sync fixture, which cannot run inside an async one.
    server: ServerT = request.getfixturevalue(f"{broker_name}_connection")
    return server


@pytest.fixture
async def contract_server(broker: ServerT) -> AsyncGenerator[ServerT, None]:
    async with broker.connection():
        yield broker


@pytest.fixture
def inbox() -> Inbox:
    return Inbox(uuid.uuid4().hex)


@pytest.fixture
async def subscriber(
    contract_server: ServerT,
    inbox: Inbox,
) -> AsyncGenerator[SubscriberT, None]:
    subscriber = await contract_server.subscribe(
        intake=callback_intake(dict.fromkeys(CONTRACT_CHANNELS, inbox.handle)),
    )
    yield subscriber
    await subscriber.close()


def _supports_native_reply(server: ServerT) -> bool:
    return server.capabilities["supports_native_reply"]


async def _publish(server: ServerT, message: MessageData, channel: str = CHANNEL) -> None:
    await server.publish(channel=channel, message=message)


async def _assert_only_marker_follows(server: ServerT, inbox: Inbox) -> None:
    await _publish(server, inbox.message(b"marker"))
    delivery = await inbox.next()
    await delivery.ack()
    assert delivery.payload == b"marker"


@pytest.mark.usefixtures("subscriber")
@pytest.mark.parametrize(
    ("payload", "headers", "content_type"),
    [
        pytest.param(b"payload", {"x-custom": "value"}, "text/plain", id="custom_headers"),
        pytest.param(b'{"key": 1}', None, "application/json", id="json"),
        pytest.param(b"", None, None, id="empty_payload"),
        pytest.param(bytes(range(256)), None, "application/octet-stream", id="binary_payload"),
    ],
)
async def test_contract_publish_round_trips_message(
    *,
    contract_server: ServerT,
    inbox: Inbox,
    payload: bytes,
    headers: dict[str, str] | None,
    content_type: str | None,
) -> None:
    await _publish(
        contract_server,
        inbox.message(payload, headers=headers, content_type=content_type),
    )

    delivery = await inbox.next()
    await delivery.ack()

    assert (delivery.channel, delivery.payload, delivery.headers, delivery.content_type) == (
        CHANNEL,
        payload,
        inbox.headers(headers),
        content_type,
    )


@pytest.mark.usefixtures("subscriber")
async def test_contract_publish_preserves_reply_to(
    contract_server: ServerT,
    inbox: Inbox,
) -> None:
    await _publish(contract_server, inbox.message(b"request", reply_to=REPLY_CHANNEL))

    delivery = await inbox.next()
    await delivery.ack()

    assert (delivery.headers, delivery.reply_to) == (inbox.headers(), REPLY_CHANNEL)


@pytest.mark.usefixtures("subscriber")
async def test_contract_message_ids_are_unique(contract_server: ServerT, inbox: Inbox) -> None:
    await _publish(contract_server, inbox.message(b"first"))
    await _publish(contract_server, inbox.message(b"second"))

    deliveries = [await inbox.next(), await inbox.next()]
    for delivery in deliveries:
        await delivery.ack()

    ids = {delivery.message_id for delivery in deliveries}
    assert None not in ids
    assert len(ids) == 2


@pytest.mark.usefixtures("subscriber")
async def test_contract_ack_is_not_redelivered(contract_server: ServerT, inbox: Inbox) -> None:
    await _publish(contract_server, inbox.message(b"job"))

    delivery = await inbox.next()
    await delivery.ack()

    assert delivery.action is MessageAction.acked
    await _assert_only_marker_follows(contract_server, inbox)


@pytest.mark.usefixtures("subscriber")
async def test_contract_reject_redelivers_message(contract_server: ServerT, inbox: Inbox) -> None:
    await _publish(contract_server, inbox.message(b"job", headers={"x-custom": "value"}))

    first = await inbox.next()
    await first.reject()
    redelivered = await inbox.next()
    await redelivered.ack()

    assert first.action is MessageAction.rejected
    assert (redelivered.payload, redelivered.headers) == (b"job", first.headers)


@pytest.mark.usefixtures("subscriber")
@pytest.mark.parametrize(
    "address",
    [pytest.param("channel", id="explicit_channel"), pytest.param("reply_to", id="reply_to")],
)
async def test_contract_native_reply_settles_and_publishes_reply(
    contract_server: ServerT,
    inbox: Inbox,
    address: str,
) -> None:
    if not _supports_native_reply(contract_server):
        pytest.skip("the broker has no native reply")
    reply_to = REPLY_CHANNEL if address == "reply_to" else None
    await _publish(contract_server, inbox.message(b"request", reply_to=reply_to))

    request_message = await inbox.next()
    await request_message.reply(
        payload=b"response",
        headers=inbox.headers({"x-reply": "yes"}),
        content_type="text/plain",
        channel=REPLY_CHANNEL if address == "channel" else None,
    )
    reply = await inbox.next(REPLY_CHANNEL)
    await reply.ack()

    assert request_message.action is MessageAction.replied
    assert (reply.payload, reply.headers, reply.content_type) == (
        b"response",
        inbox.headers({"x-reply": "yes"}),
        "text/plain",
    )
    await _assert_only_marker_follows(contract_server, inbox)


@pytest.mark.usefixtures("subscriber")
async def test_contract_reply_without_native_support_leaves_message_unsettled(
    contract_server: ServerT,
    inbox: Inbox,
) -> None:
    if _supports_native_reply(contract_server):
        pytest.skip("the broker replies natively")
    await _publish(contract_server, inbox.message(b"request"))
    delivery = await inbox.next()

    with pytest.raises(NotImplementedError, match="does not support native replies"):
        await delivery.reply(payload=b"response", channel=REPLY_CHANNEL)

    assert not delivery.is_acted_on
    await delivery.ack()


async def _ack(message: ReceivedMessageT) -> None:
    await message.ack()


async def _nack(message: ReceivedMessageT) -> None:
    await message.nack()


async def _reject(message: ReceivedMessageT) -> None:
    await message.reject()


async def _reply(message: ReceivedMessageT) -> None:
    await message.reply(payload=b"reply", channel=REPLY_CHANNEL)


SETTLEMENTS: dict[MessageAction, Settle] = {
    MessageAction.acked: _ack,
    MessageAction.nacked: _nack,
    MessageAction.rejected: _reject,
    MessageAction.replied: _reply,
}


@pytest.mark.usefixtures("subscriber")
@pytest.mark.parametrize(
    "action",
    [pytest.param(action, id=action.value) for action in SETTLEMENTS],
)
async def test_contract_first_settlement_is_final(
    contract_server: ServerT,
    inbox: Inbox,
    action: MessageAction,
) -> None:
    settlements = SETTLEMENTS.copy()
    if not _supports_native_reply(contract_server):
        if action is MessageAction.replied:
            pytest.skip("the broker has no native reply")
        del settlements[MessageAction.replied]
    await _publish(contract_server, inbox.message(b"job"))
    delivery = await inbox.next()

    await settlements[action](delivery)
    for settle in settlements.values():
        await settle(delivery)

    assert delivery.is_acted_on
    assert delivery.action is action


async def test_contract_paused_subscriber_delivers_after_resume(
    contract_server: ServerT,
    inbox: Inbox,
    subscriber: SubscriberT,
) -> None:
    await subscriber.pause()
    await _publish(contract_server, inbox.message(b"while paused"))
    await subscriber.resume()

    delivery = await inbox.next()
    await delivery.ack()

    assert delivery.payload == b"while paused"


async def test_contract_server_connection_lifecycle(contract_server: ServerT) -> None:
    assert contract_server.is_connected

    await contract_server.disconnect()
    disconnected = contract_server.is_connected
    await contract_server.connect()

    assert not disconnected
    assert contract_server.is_connected
