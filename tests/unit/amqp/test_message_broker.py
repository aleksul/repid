from __future__ import annotations

import asyncio
import contextlib
import ssl
import sys
from collections.abc import Coroutine
from typing import Any, ClassVar, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from repid import Channel, Concurrency, Repid, Router
from repid._utils._typing import override
from repid.connections.abc import MessageAction, ReceivedMessageT, SentMessageT
from repid.connections.amqp import helpers, message_broker
from repid.connections.amqp._uamqp.message import Header, Properties
from repid.connections.amqp._uamqp.outcomes import Accepted, Rejected, Released
from repid.connections.amqp._uamqp.performatives import DispositionFrame
from repid.connections.amqp.helpers import AmqpReceivedMessage
from repid.connections.amqp.message_broker import AmqpServer
from repid.connections.amqp.protocol import ManagedSession, ReceiverLink
from repid.connections.amqp.protocol.connection import (
    AmqpConnection,
    ConnectionConfig,
)
from repid.connections.amqp.protocol.links import _ReceiverCallback
from repid.connections.amqp.protocol.managed import ReceiverPool, SenderPool
from repid.connections.amqp.protocol.session import DEFAULT_SESSION_WINDOW
from repid.connections.amqp.subscriber import AmqpSubscriber
from repid.data import MessageData
from tests.intake import callback_intake

from .utils import (
    FakeConnection,
    FakeManagedConnection,
    FakeReceiverLink,
    FakeSession,
    FakeSessionForPools,
)

ReceiverSettlementState = Accepted | Rejected | Released


async def _unused_publisher(**_kwargs: object) -> None:
    pass


class FakeReceiverLinkCreditMixin:
    session: FakeSession
    released_delivery_id: int

    def is_delivery_settled(self, _delivery_id: int) -> bool:
        return False

    async def _send_disposition(self, delivery_id: int, state: ReceiverSettlementState) -> None:
        disp = DispositionFrame(
            role=True,
            first=delivery_id,
            last=delivery_id,
            settled=True,
            state=state,
        )
        await self.session.connection.send_performative(self.session.channel, disp)

    async def release_delivery_credit(self, delivery_id: int) -> None:
        self.released_delivery_id = delivery_id

    async def settle_delivery(self, delivery_id: int, state: ReceiverSettlementState) -> None:
        if not self.is_delivery_settled(delivery_id):
            await self._send_disposition(delivery_id, state)
        await self.release_delivery_credit(delivery_id)


async def test_message_broker_not_connected_publish() -> None:
    broker = AmqpServer("amqp://localhost:5672")
    broker._managed_session = None
    with pytest.raises(ConnectionError, match="Not connected"):
        await broker.publish(
            channel="test",
            message=MessageData(payload=b"x", headers=None, content_type=None),
        )


async def test_message_broker_not_connected_subscribe() -> None:
    broker = AmqpServer("amqp://localhost:5672")
    broker._managed_session = None
    with pytest.raises(ConnectionError, match="Not connected"):
        await broker.subscribe(
            intake=callback_intake({"test": lambda _x: asyncio.sleep(0)}),
        )


async def test_amqp_server_publish_subscribe_and_disconnect() -> None:
    server = AmqpServer("amqp://user:pass@localhost:5672/vhost")

    class DummyConnection:
        def __init__(self, _config: ConnectionConfig) -> None:
            self.is_connected = False

        async def connect(self) -> None:
            self.is_connected = True

        async def close(self) -> None:
            self.is_connected = False

    class DummyManagedSession:
        def __init__(self, _connection: Any) -> None:
            self.sender_pool = cast(SenderPool, object())
            self.receiver_pool = cast(ReceiverPool, object())
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    async def fake_create(*_args: Any, **_kwargs: Any) -> AmqpSubscriber:
        return cast(AmqpSubscriber, object())

    with (
        patch.object(message_broker, "AmqpConnection", DummyConnection),
        patch.object(message_broker, "ManagedSession", DummyManagedSession),
        patch.object(message_broker.AmqpSubscriber, "create", fake_create),
    ):
        await server.connect()
        assert server.is_connected is True

        server._managed_session = DummyManagedSession(object())  # pyrefly: ignore[bad-assignment]
        sender_calls: list[dict[str, Any]] = []

        class DummySenderPool:
            async def send(self, address: str, payload: bytes, **_kwargs: Any) -> None:
                sender_calls.append({"address": address, "payload": payload})

        managed_session = cast(ManagedSession, server._managed_session)
        cast(Any, managed_session).sender_pool = DummySenderPool()

        await server.publish(
            channel="queue",
            message=MessageData(payload=b"data", headers=None, content_type=None),
        )
        await server.publish(
            channel="queue",
            message=MessageData(payload=b"data", headers=None, content_type=None),
            server_specific_parameters={"to": "/direct"},
        )

        assert sender_calls[0]["address"].endswith("/queues/queue")
        assert sender_calls[1]["address"] == "/direct"

        advanced_session = server.managed_session
        assert advanced_session is not None
        await advanced_session.sender_pool.send("/custom/topic", b"advanced")
        assert sender_calls[2] == {"address": "/custom/topic", "payload": b"advanced"}

        await server.subscribe(
            intake=callback_intake({"queue": lambda _msg: asyncio.sleep(0)}),
        )
        await server.disconnect()
        assert server.is_connected is False


async def test_amqp_subscriber_create_pause_resume_and_close() -> None:
    received: list[bytes] = []
    receiver_links: list[FakeReceiverLink] = [FakeReceiverLink(handle=5)]

    class DummyReceiverPool:
        def __init__(self) -> None:
            self.subscriptions: list[tuple[str, Any, str, str]] = []
            self.unsubscribed: list[str] = []

        async def subscribe(
            self,
            address: str,
            callback: Any,
            name: str,
            prefetch: int = 100,  # noqa: ARG002
            *,
            subscription_key: str,
            credit_batch: int = 1,  # noqa: ARG002
        ) -> FakeReceiverLink:
            self.subscriptions.append((address, callback, name, subscription_key))
            return receiver_links[0]

        async def unsubscribe(self, address: str) -> None:
            self.unsubscribed.append(address)

    class DummyManagedSession:
        def __init__(self) -> None:
            self.receiver_pool = DummyReceiverPool()
            self.connection = FakeConnection()

        async def get_session(self) -> FakeSession:
            return FakeSession(connection=self.connection, channel=4)

    async def callback(msg: ReceivedMessageT) -> None:
        converted = MessageData(
            payload=msg.payload,
            headers=msg.headers,
            content_type=msg.content_type,
        )
        assert converted == MessageData(payload=b"data")
        received.append(converted.payload)

    managed = DummyManagedSession()

    intake = callback_intake({"queue": callback})
    subscriber = await AmqpSubscriber.create(
        managed_session=cast(ManagedSession, managed),
        intake=intake,
        prefetch_by_queue={"queue": 100},
        naming_strategy=lambda q: f"/queues/{q}",
        publish_fn=_unused_publisher,
    )

    address, wrapped_callback, _name, key = managed.receiver_pool.subscriptions[0]
    await subscriber.pause()

    wrapped_callback(b"data", None, 1, b"tag", receiver_links[0])
    await asyncio.sleep(0)
    assert received == []

    # Resuming submits the held delivery at once.
    await subscriber.resume()
    await intake.join()

    assert received == [b"data"]
    assert address == "/queues/queue"

    await subscriber.close()
    await subscriber.resume()
    assert not subscriber.is_active
    assert managed.receiver_pool.unsubscribed == [key]


async def test_amqp_received_message_headers_and_ack_nack_reply() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()

    published: list[tuple[str, MessageData]] = []

    async def publish_fn(*, channel: str, message: MessageData, **_kwargs: Any) -> None:
        published.append((channel, message))

    msg = AmqpReceivedMessage(
        payload=b"data",
        headers={b"a": b"1", "b": "2"},
        link=cast(Any, link),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="queue",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
    )

    assert msg.headers == {"a": "1", "b": "2"}

    await msg.ack()
    await msg.nack()
    await msg.reply(payload=b"reply")

    assert msg.is_acted_on is True
    assert msg.action == MessageAction.acked
    assert len(connection.sent) == 1
    assert published == []  # reply is no-op after ack


async def test_amqp_received_message_reply_waits_for_a_suspending_publish() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    published: list[str] = []

    async def publish_fn(*, channel: str, **_kwargs: Any) -> None:
        # The reply's publish suspends, so settlement cannot complete at once.
        await asyncio.sleep(0)
        published.append(channel)

    msg = AmqpReceivedMessage(
        payload=b"data",
        headers={},
        link=cast(Any, FakeReceiverLinkWithSession()),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="queue",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
    )

    await msg.reply(payload=b"reply", channel="replies")

    assert published == ["replies"]
    assert msg.action == MessageAction.replied
    assert isinstance(connection.sent[0][1], DispositionFrame)


async def test_amqp_received_message_nack() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )
    await msg.nack()
    await msg.nack()
    assert msg._action == MessageAction.nacked


@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager tasks need Python 3.12")
async def test_amqp_received_message_settles_without_scheduling_when_nothing_suspends() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, FakeReceiverLinkWithSession()),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )
    loop = asyncio.get_running_loop()
    scheduled: list[object] = []
    original_create_task = loop.create_task

    def track_create_task(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        scheduled.append(coro)
        return original_create_task(coro)

    with patch.object(loop, "create_task", side_effect=track_create_task):
        await msg.ack()

    assert scheduled == []
    assert msg.action == MessageAction.acked
    assert isinstance(connection.sent[0][1], DispositionFrame)


async def test_amqp_received_message_returns_at_once_for_a_finished_settlement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    def run_to_completion(coro: Coroutine[Any, Any, None]) -> asyncio.Future[None]:
        # Stands in for an eager task whose settlement never suspended.
        finished: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        with contextlib.suppress(StopIteration):
            coro.send(None)
            raise AssertionError("settlement suspended")
        finished.set_result(None)
        return finished

    monkeypatch.setattr(helpers, "_start_settlement", run_to_completion)
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, FakeReceiverLinkWithSession()),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    await msg.ack()

    assert msg.action == MessageAction.acked
    assert isinstance(connection.sent[0][1], DispositionFrame)


async def test_amqp_received_message_concurrent_settlement_sends_one_disposition() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    await asyncio.gather(msg.ack(), msg.nack())

    assert msg.action == MessageAction.acked
    assert len(connection.sent) == 1
    assert isinstance(connection.sent[0][1], DispositionFrame)


async def test_amqp_received_message_presettled_ack_sends_no_disposition() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

        @override
        def is_delivery_settled(self, _delivery_id: int) -> bool:
            return True

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    await msg.ack()

    assert msg.action == MessageAction.acked
    assert connection.sent == []
    assert link.released_delivery_id == 123


async def test_amqp_received_message_reject() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={},
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )
    await msg.reject()
    await msg.reject()
    assert msg._action == MessageAction.rejected


async def test_amqp_received_message_properties() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers={"key": "value"},
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test-channel",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    assert msg.content_type is None
    assert msg.reply_to is None
    assert msg.channel == "test-channel"
    assert msg.message_id is None
    assert msg.is_acted_on is False
    assert msg.keep_alive_interval is None

    await msg.ack()
    assert msg.is_acted_on is True


async def test_amqp_received_message_uses_link_send_disposition() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeLinkWithDisposition(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeLinkWithDisposition()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=123,
        delivery_tag=b"tag",
        channel_name="test-channel",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    await msg.ack()

    assert isinstance(connection.sent[0][1], DispositionFrame)
    assert link.released_delivery_id == 123


async def test_amqp_received_message_bytes_message_id() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()

    def make_msg(props: Properties) -> AmqpReceivedMessage:
        return AmqpReceivedMessage(
            payload=b"test",
            headers=None,
            link=cast(Any, link),
            delivery_id=1,
            delivery_tag=b"tag",
            channel_name="q",
            managed_session=cast(ManagedSession, object()),
            publish_fn=_unused_publisher,
            properties=props,
        )

    assert make_msg(Properties(message_id=b"my-bytes-id")).message_id == "my-bytes-id"
    assert make_msg(Properties(message_id=42)).message_id == "42"


async def test_amqp_received_message_reply_to() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
        properties=Properties(reply_to="reply-to"),
    )

    assert msg.reply_to == "reply-to"


async def test_amqp_received_message_properties_content_type_none() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
        properties=Properties(content_type=None),
    )

    assert msg.content_type is None


async def test_amqp_received_message_bytes_properties() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
        properties=Properties(
            content_type=cast(Any, b"application/json"),
            reply_to=cast(Any, b"reply-bytes"),
        ),
    )

    assert msg.content_type == "application/json"
    assert msg.reply_to == "reply-bytes"


async def test_amqp_received_message_non_bytes_content_type_casts_to_str() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
        properties=Properties(content_type=cast(Any, 123)),
    )

    assert msg.content_type == "123"


async def test_amqp_publish_fills_missing_message_id_on_existing_properties() -> None:
    sent_properties: list[Properties] = []

    class FakeSenderPool:
        async def send(
            self,
            address: str,  # noqa: ARG002
            body: bytes,  # noqa: ARG002
            *,
            headers: Any = None,  # noqa: ARG002
            message_properties: Properties | None = None,
            **kwargs: Any,  # noqa: ARG002
        ) -> None:
            if message_properties is not None:
                sent_properties.append(message_properties)

    class FakeManagedSessionWithSender:
        sender_pool = FakeSenderPool()
        is_connected = True

        async def get_session(self) -> None:
            pass

    broker = AmqpServer("amqp://guest:guest@localhost:5672/")
    with patch.object(broker, "_managed_session", FakeManagedSessionWithSender()):

        class FakeMessage:
            payload = b"hello"
            headers: ClassVar[dict[str, Any]] = {}
            reply_to: None = None
            content_type: None = None

        await broker.publish(
            channel="queue",
            message=cast(SentMessageT, FakeMessage()),
            server_specific_parameters={"properties": Properties(message_id=None)},
        )

        assert len(sent_properties) == 1
        assert sent_properties[0].message_id is not None


async def test_amqp_publish_fills_missing_reply_to_on_existing_properties() -> None:
    sent_properties: list[Properties] = []

    class FakeSenderPool:
        async def send(
            self,
            address: str,  # noqa: ARG002
            body: bytes,  # noqa: ARG002
            *,
            headers: Any = None,  # noqa: ARG002
            message_properties: Properties | None = None,
            **kwargs: Any,  # noqa: ARG002
        ) -> None:
            if message_properties is not None:
                sent_properties.append(message_properties)

    class FakeManagedSessionWithSender:
        sender_pool = FakeSenderPool()
        is_connected = True

        async def get_session(self) -> None:
            pass

    broker = AmqpServer("amqp://guest:guest@localhost:5672/")
    with patch.object(broker, "_managed_session", FakeManagedSessionWithSender()):

        class FakeMessage:
            payload = b"hello"
            headers: ClassVar[dict[str, Any]] = {}
            reply_to = "reply-1"
            content_type: None = None

        await broker.publish(
            channel="queue",
            message=cast(SentMessageT, FakeMessage()),
            server_specific_parameters={"properties": Properties(message_id="id-1")},
        )

        assert len(sent_properties) == 1
        assert sent_properties[0].reply_to == "reply-1"


async def test_message_broker_derives_address_and_capabilities() -> None:
    broker = AmqpServer(
        "amqp://user:pass@example.com:5672/vhost",
        title="Test Server",
        summary="Summary text",
        description="Description text",
    )

    assert broker.protocol == "amqp"
    assert broker.host == "example.com:5672"
    assert broker.pathname == "/vhost"
    caps = broker.capabilities
    assert caps["supports_native_reply"] is True
    assert caps["supports_lightweight_pause"] is False
    assert broker.managed_session is None


async def test_subscriber_pause_resume() -> None:
    receiver_link = FakeReceiverLink(handle=1)

    def session_factory() -> FakeSessionForPools:
        return FakeSessionForPools(
            connection=None,
            sender_links=[],
            receiver_links=[receiver_link],
        )

    connection = FakeManagedConnection(is_connected=True, session_factory=session_factory)
    managed = ManagedSession(cast(AmqpConnection, connection))

    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=callback_intake({"test": lambda _x: asyncio.sleep(0)}),
        naming_strategy=lambda x: x,
        publish_fn=AsyncMock(),
        prefetch_by_queue={"test": 1},
    )

    assert subscriber.is_active is True

    await subscriber.pause()
    assert subscriber.is_active is False

    await subscriber.resume()
    assert subscriber.is_active is True

    await subscriber.close()


async def test_message_broker_connection_context() -> None:
    broker = AmqpServer("amqp://localhost:5672")

    class DummyConnection:
        def __init__(self, _config: ConnectionConfig) -> None:
            self.is_connected = False

        async def connect(self) -> None:
            self.is_connected = True

        async def close(self) -> None:
            self.is_connected = False

    class DummyManagedSession:
        def __init__(self, _connection: Any) -> None:
            pass

        async def close(self) -> None:
            pass

    with (
        patch.object(
            message_broker,
            "AmqpConnection",
            DummyConnection,
        ),
        patch.object(
            message_broker,
            "ManagedSession",
            DummyManagedSession,
        ),
    ):
        async with broker.connection():
            assert broker.is_connected is True
        assert broker.is_connected is False


async def _connect_and_capture_config(broker: AmqpServer) -> ConnectionConfig:
    configs: list[ConnectionConfig] = []

    class DummyConnection:
        def __init__(self, config: ConnectionConfig) -> None:
            configs.append(config)
            self.is_connected = False

        async def connect(self) -> None:
            self.is_connected = True

        async def close(self) -> None:
            self.is_connected = False

    class DummyManagedSession:
        def __init__(self, _connection: Any) -> None:
            pass

        async def close(self) -> None:
            pass

    with (
        patch.object(message_broker, "AmqpConnection", DummyConnection),
        patch.object(message_broker, "ManagedSession", DummyManagedSession),
    ):
        await broker.connect()

    assert len(configs) == 1
    return configs[0]


async def test_message_broker_passes_connection_settings_to_connection() -> None:
    context = ssl.create_default_context()
    broker = AmqpServer(
        "amqp://localhost:5672",
        session_window=12345,
        ssl_context=context,
        idle_timeout=7.5,
    )

    config = await _connect_and_capture_config(broker)

    assert (config.session_window, config.ssl_context, config.idle_timeout) == (
        12345,
        context,
        7.5,
    )


async def test_message_broker_connection_defaults() -> None:
    config = await _connect_and_capture_config(AmqpServer("amqp://localhost"))

    assert (config.port, config.ssl_context, config.idle_timeout, config.session_window) == (
        5672,
        None,
        60.0,
        DEFAULT_SESSION_WINDOW,
    )


async def test_message_broker_amqps_dsn_uses_tls_with_default_trust() -> None:
    broker = AmqpServer("amqps://localhost")

    config = await _connect_and_capture_config(broker)

    assert broker.protocol == "amqps"
    assert config.port == 5671
    assert isinstance(config.ssl_context, ssl.SSLContext)
    assert config.ssl_context.verify_mode == ssl.CERT_REQUIRED


@pytest.mark.parametrize(
    ("dsn", "port"),
    [
        pytest.param("amqp://localhost", 5671, id="default_tls_port"),
        pytest.param("amqp://localhost:6000", 6000, id="explicit_port"),
    ],
)
def test_message_broker_explicit_ssl_context_turns_on_tls(dsn: str, port: int) -> None:
    context = ssl.create_default_context()

    broker = AmqpServer(dsn, ssl_context=context)

    assert (broker.protocol, broker._conn_port, broker._ssl_context) == ("amqp", port, context)


def test_message_broker_rejects_invalid_idle_timeout() -> None:
    with pytest.raises(ValueError, match="idle_timeout must be greater than 0"):
        AmqpServer("amqp://localhost", idle_timeout=0)


def test_message_broker_rejects_invalid_session_window() -> None:
    with pytest.raises(ValueError, match="session_window must be greater than 0"):
        AmqpServer("amqp://localhost:5672", session_window=0)


async def test_message_broker_default_subscribe_naming() -> None:
    strategy = AmqpServer._default_subscribe_naming_strategy
    result = strategy("test-queue")
    assert result == "/queues/test-queue"


async def test_subscriber_task_property() -> None:
    def session_factory() -> FakeSessionForPools:
        return FakeSessionForPools(
            connection=None,
            sender_links=[],
            receiver_links=[],
        )

    connection = FakeManagedConnection(is_connected=True, session_factory=session_factory)
    managed = ManagedSession(cast(AmqpConnection, connection))

    subscriber = AmqpSubscriber(managed)

    assert subscriber.task is not None
    assert isinstance(subscriber.task, asyncio.Task)

    subscriber.task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await subscriber.task


async def test_amqp_received_message_ack_double_call_is_noop() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, link),
        delivery_id=5,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    await msg.ack()
    assert len(connection.sent) == 1

    await msg.ack()
    assert len(connection.sent) == 1  # Second ack is a no-op


async def test_amqp_received_message_reply_first() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    published: list[tuple[str, MessageData]] = []

    async def publish_fn(*, channel: str, message: MessageData, **_kwargs: Any) -> None:
        published.append((channel, message))

    msg = AmqpReceivedMessage(
        payload=b"original",
        headers=None,
        link=cast(Any, link),
        delivery_id=6,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
        properties=Properties(reply_to="reply-to-channel"),
    )

    await msg.reply(payload=b"response", headers={"x": "1"})

    assert msg.action == MessageAction.replied
    assert len(connection.sent) == 1  # Ack was sent
    assert len(published) == 1
    assert published[0] == (
        "reply-to-channel",
        MessageData(payload=b"response", headers={"x": "1"}, content_type=None),
    )

    await msg.reply(payload=b"ignored")
    assert len(published) == 1


async def test_amqp_received_message_reply_publish_failure_does_not_ack() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()

    async def publish_fn(**_kwargs: Any) -> None:
        raise RuntimeError("publish failed")

    msg = AmqpReceivedMessage(
        payload=b"original",
        headers=None,
        link=cast(Any, link),
        delivery_id=6,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
        properties=Properties(reply_to="reply-to-channel"),
    )

    with pytest.raises(RuntimeError, match="publish failed"):
        await msg.reply(payload=b"response")

    assert msg.action is None
    assert connection.sent == []


async def test_amqp_received_message_reply_uses_reply_to() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    published: list[tuple[str, MessageData, dict[str, Any]]] = []

    async def publish_fn(
        *,
        channel: str,
        message: MessageData,
        server_specific_parameters: dict[str, Any] | None = None,
    ) -> None:
        published.append((channel, message, server_specific_parameters or {}))

    msg = AmqpReceivedMessage(
        payload=b"original",
        headers=None,
        link=cast(Any, link),
        delivery_id=8,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
        properties=Properties(reply_to="reply-target"),
    )

    await msg.reply(payload=b"response")

    assert published[0][0] == "reply-target"
    assert published[0][1] == MessageData(
        payload=b"response",
        headers=None,
        content_type=None,
    )
    assert "properties" not in published[0][2]


async def test_amqp_received_message_reply_updates_existing_properties() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    published: list[dict[str, Any]] = []

    async def publish_fn(
        *,
        channel: str,
        message: MessageData,
        server_specific_parameters: dict[str, Any] | None = None,
    ) -> None:
        _ = channel
        _ = message
        published.append(server_specific_parameters or {})

    msg = AmqpReceivedMessage(
        payload=b"original",
        headers=None,
        link=cast(Any, link),
        delivery_id=10,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=publish_fn,
        properties=Properties(reply_to="reply-target"),
    )

    params = {"properties": Properties(message_id="id-1")}
    await msg.reply(payload=b"response", server_specific_parameters=params)

    assert isinstance(published[0]["properties"], Properties)


async def test_amqp_received_message_reply_requires_channel_or_reply_to() -> None:
    connection = FakeConnection()
    fake_session = FakeSession(connection=connection, channel=2)

    class FakeReceiverLinkWithSession(FakeReceiverLinkCreditMixin):
        handle: int = 7
        session: FakeSession = fake_session

    link = FakeReceiverLinkWithSession()
    msg = AmqpReceivedMessage(
        payload=b"original",
        headers=None,
        link=cast(Any, link),
        delivery_id=9,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )

    with pytest.raises(ValueError, match="Reply channel is not set"):
        await msg.reply(payload=b"response")


async def test_amqp_connect_failure_closes_connection_and_can_retry() -> None:
    server = AmqpServer("amqp://localhost:5672")

    class DummyConnection:
        def __init__(self, _config: ConnectionConfig, succeed: bool) -> None:
            self.is_connected = False
            self.closed = False
            self._succeed = succeed
            self.events = MagicMock()

        async def connect(self) -> None:
            if not self._succeed:
                raise ConnectionError("offline")
            self.is_connected = True

        async def close(self) -> None:
            self.closed = True

    instances: list[DummyConnection] = []

    def factory(config: ConnectionConfig) -> DummyConnection:
        instance = DummyConnection(config, succeed=len(instances) > 0)
        instances.append(instance)
        return instance

    with patch.object(message_broker, "AmqpConnection", factory):
        with pytest.raises(ConnectionError, match="offline"):
            await server.connect()

        assert server._connection is None
        assert server.is_connected is False
        assert instances[0].closed is True

        await server.connect()

        assert server.is_connected is True
        assert len(instances) == 2
        assert instances[1].closed is False


async def test_amqp_connect_preserves_error_when_cleanup_fails() -> None:
    server = AmqpServer("amqp://localhost:5672")

    class DummyConnection:
        def __init__(self, _config: ConnectionConfig) -> None:
            self.is_connected = False
            self.events = MagicMock()

        async def connect(self) -> None:
            raise ConnectionError("startup failed")

        async def close(self) -> None:
            raise RuntimeError("cleanup failed")

    with patch.object(
        message_broker,
        "AmqpConnection",
        DummyConnection,
    ):
        with pytest.raises(ConnectionError, match="startup failed"):
            await server.connect()

        assert server._connection is None
        assert server.is_connected is False


async def test_amqp_connect_closes_stale_connection_before_reconnect() -> None:
    server = AmqpServer("amqp://localhost:5672")

    class DummyConnection:
        def __init__(self, _config: ConnectionConfig) -> None:
            self.is_connected = True
            self.closed = False
            self.events = MagicMock()

        async def connect(self) -> None:
            self.is_connected = True

        async def close(self) -> None:
            self.closed = True

    stale_connection = DummyConnection(cast(ConnectionConfig, None))
    stale_connection.is_connected = False
    server._connection = cast(Any, stale_connection)
    server._managed_session = cast(Any, object())

    with patch.object(
        message_broker,
        "AmqpConnection",
        DummyConnection,
    ):
        await server.connect()

        assert stale_connection.closed is True
        assert server._connection is not stale_connection
        assert server.is_connected is True


class FailingSettleLink:
    async def settle_delivery(
        self,
        _delivery_id: int,
        _state: ReceiverSettlementState,
    ) -> None:
        raise RuntimeError("settle failed")


def _make_failing_settle_message() -> AmqpReceivedMessage:
    return AmqpReceivedMessage(
        payload=b"test",
        headers=None,
        link=cast(Any, FailingSettleLink()),
        delivery_id=1,
        delivery_tag=b"tag",
        channel_name="q",
        managed_session=cast(ManagedSession, object()),
        publish_fn=_unused_publisher,
    )


async def test_amqp_received_message_ack_settle_failure_resets_action() -> None:
    msg = _make_failing_settle_message()

    with pytest.raises(RuntimeError, match="settle failed"):
        await msg.ack()

    assert msg.action is None
    assert not msg.is_acted_on


async def test_amqp_received_message_nack_settle_failure_resets_action() -> None:
    msg = _make_failing_settle_message()

    with pytest.raises(RuntimeError, match="settle failed"):
        await msg.nack()

    assert msg.action is None
    assert not msg.is_acted_on


async def test_amqp_received_message_reject_settle_failure_resets_action() -> None:
    msg = _make_failing_settle_message()

    with pytest.raises(RuntimeError, match="settle failed"):
        await msg.reject()

    assert msg.action is None
    assert not msg.is_acted_on


async def test_amqp_received_message_canceled_ack_waits_for_disposition_and_credit() -> None:
    settling = asyncio.Event()
    finish_settlement = asyncio.Event()

    async def settle(_delivery_id: int, _state: ReceiverSettlementState) -> None:
        settling.set()
        await finish_settlement.wait()

    link = MagicMock(spec=ReceiverLink, settle_delivery=AsyncMock(side_effect=settle))
    msg = AmqpReceivedMessage(
        payload=b"data",
        headers=None,
        link=link,
        delivery_id=1,
        delivery_tag=b"one",
        channel_name="a",
        managed_session=MagicMock(spec=ManagedSession),
        publish_fn=AsyncMock(),
    )
    ack = asyncio.create_task(msg.ack())
    await asyncio.wait_for(settling.wait(), 1)
    ack.cancel()
    await asyncio.sleep(0)
    assert not ack.done()
    await msg.reject()

    finish_settlement.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(ack, 1)
    link.settle_delivery.assert_awaited_once_with(1, Accepted())


async def test_amqp_cancelled_settlement_consumes_a_later_rpc_failure() -> None:
    started = asyncio.Event()
    finish = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous_handler = loop.get_exception_handler()
    errors: list[dict[str, Any]] = []

    async def fail_settlement(_delivery_id: int, _state: ReceiverSettlementState) -> None:
        started.set()
        await finish.wait()
        raise ConnectionError("disposition failed")

    link = MagicMock(spec=ReceiverLink, settle_delivery=AsyncMock(side_effect=fail_settlement))
    message = AmqpReceivedMessage(
        payload=b"data",
        headers=None,
        link=link,
        delivery_id=1,
        delivery_tag=b"one",
        channel_name="a",
        managed_session=MagicMock(spec=ManagedSession),
        publish_fn=AsyncMock(),
    )
    loop.set_exception_handler(lambda _, context: errors.append(context))
    try:
        settlement = asyncio.create_task(message.ack())
        await started.wait()
        settlement.cancel()
        await asyncio.sleep(0)
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await settlement
        await asyncio.sleep(0)
        assert message.action is None
        assert not errors
    finally:
        finish.set()
        loop.set_exception_handler(previous_handler)


async def test_receiving_never_blocks_the_reader_and_close_drops_held_deliveries() -> None:
    link = MagicMock(spec=ReceiverLink, settle_delivery=AsyncMock())
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(return_value=link), unsubscribe=AsyncMock()),
    )
    started = asyncio.Event()

    async def blocked(_message: ReceivedMessageT) -> None:
        started.set()
        await asyncio.Event().wait()

    intake = callback_intake({"a": blocked}, Concurrency(messages=1))
    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=intake,
        prefetch_by_queue={"a": 2},
        naming_strategy=lambda channel: channel,
        publish_fn=AsyncMock(),
    )
    receive = managed.receiver_pool.subscribe.call_args.args[1]
    receive(b"one", None, 1, b"one", link)
    await asyncio.wait_for(started.wait(), 1)
    # The worker has no room, so the second delivery waits in the subscriber.
    receive(b"two", None, 2, b"two", link)
    assert [message.payload for message in intake.submitted] == [b"one"]
    assert len(subscriber._queues[0]) == 1
    await subscriber.close()
    # Closing the link returns held deliveries; the worker settles what it received.
    assert not subscriber._queues[0]
    link.settle_delivery.assert_not_awaited()
    managed.receiver_pool.unsubscribe.assert_awaited_once_with(
        managed.receiver_pool.subscribe.call_args.kwargs["subscription_key"],
    )
    for task in intake.tasks:
        task.cancel()
    await intake.join()


@pytest.mark.parametrize(
    "cleanup_error",
    [
        pytest.param(None, id="none"),
        pytest.param(ConnectionError("detach failed"), id="connectionerror_detach_failed"),
    ],
)
async def test_amqp_subscriber_startup_failure_detaches_earlier_links(
    cleanup_error: ConnectionError | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    link = MagicMock(spec=ReceiverLink)
    callback = AsyncMock()
    subscribed_keys: list[str] = []

    async def subscribe(
        address: str,
        receive: _ReceiverCallback,
        _name: str,
        *,
        prefetch: int,
        subscription_key: str,
        credit_batch: int,  # noqa: ARG001
    ) -> ReceiverLink:
        assert prefetch == 1
        if address == "b":
            await asyncio.sleep(0)
            raise RuntimeError("failed to subscribe")
        subscribed_keys.append(subscription_key)
        # Deliveries that arrive before the subscriber resumes are held.
        receive(b"one", None, 1, b"one", link, None)
        return link

    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(
            subscribe=AsyncMock(side_effect=subscribe),
            unsubscribe=AsyncMock(side_effect=cleanup_error),
        ),
    )
    with pytest.raises(RuntimeError, match="failed to subscribe"):
        await AmqpSubscriber.create(
            managed_session=managed,
            intake=callback_intake({"a": callback, "b": callback}),
            prefetch_by_queue={"a": 1, "b": 1},
            naming_strategy=lambda channel: channel,
            publish_fn=AsyncMock(),
        )

    callback.assert_not_awaited()
    managed.receiver_pool.unsubscribe.assert_awaited_once_with(subscribed_keys[0])
    assert ("subscriber.create.cleanup_error" in caplog.messages) == (cleanup_error is not None)


async def test_amqp_subscriber_can_close_from_its_own_callback() -> None:
    session = FakeSession(connection=FakeConnection(), channel=1)
    link = ReceiverLink(cast(Any, session), "receiver", "a", 0, lambda *_: None)

    async def unsubscribe(_key: str) -> None:
        await link.detach()

    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(
            subscribe=AsyncMock(return_value=link),
            unsubscribe=AsyncMock(side_effect=unsubscribe),
        ),
    )
    closed = asyncio.Event()

    async def callback(_msg: ReceivedMessageT) -> None:
        await subscriber.close()
        closed.set()

    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=callback_intake({"a": callback}),
        prefetch_by_queue={"a": 1},
        naming_strategy=lambda channel: channel,
        publish_fn=AsyncMock(),
    )
    receive = managed.receiver_pool.subscribe.call_args.args[1]
    receive(b"one", None, 1, b"one", link)
    await asyncio.wait_for(closed.wait(), 1)
    assert subscriber.task.done()


async def test_delivery_handler_can_request_close_while_subscriber_is_closing() -> None:
    link = MagicMock(spec=ReceiverLink)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(return_value=link), unsubscribe=AsyncMock()),
    )
    started = asyncio.Event()

    async def handler(_message: ReceivedMessageT) -> None:
        started.set()
        try:
            await asyncio.Future()
        finally:
            await subscriber.close()

    intake = callback_intake({"a": handler})
    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=intake,
        prefetch_by_queue={"a": 1},
        naming_strategy=lambda channel: channel,
        publish_fn=AsyncMock(),
    )
    receive = managed.receiver_pool.subscribe.call_args.args[1]
    receive(b"one", None, 1, b"one", link)
    await asyncio.wait_for(started.wait(), 1)

    await asyncio.wait_for(subscriber.close(), 1)
    for task in intake.tasks:
        task.cancel()
    await asyncio.wait_for(intake.join(), 1)

    managed.receiver_pool.unsubscribe.assert_awaited_once()


async def test_close_ignores_late_deliveries_and_drops_held_ones() -> None:
    link = MagicMock(spec=ReceiverLink, settle_delivery=AsyncMock())

    async def unsubscribe(_key: str) -> None:
        # A delivery racing the detach is neither submitted nor held.
        receive(b"late", None, 3, b"three", link, None)

    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(
            subscribe=AsyncMock(return_value=link),
            unsubscribe=AsyncMock(side_effect=unsubscribe),
        ),
    )
    intake = callback_intake({"a": AsyncMock()})
    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=intake,
        prefetch_by_queue={"a": 100},
        naming_strategy=lambda channel: channel,
        publish_fn=AsyncMock(),
    )
    receive = managed.receiver_pool.subscribe.call_args.args[1]

    await subscriber.pause()
    receive(b"original", None, 1, b"one", link)
    assert len(subscriber._queues[0]) == 1
    await asyncio.wait_for(subscriber.close(), 1)

    assert not intake.submitted
    assert not subscriber._queues[0]
    link.settle_delivery.assert_not_awaited()
    link.defer_delivery_credit.assert_any_call(3)
    managed.receiver_pool.unsubscribe.assert_awaited_once_with(
        managed.receiver_pool.subscribe.call_args.kwargs["subscription_key"],
    )


@pytest.mark.parametrize(
    ("concurrency", "expected"),
    [
        pytest.param(Concurrency(messages=4), [4, 4], id="concurrency_messages_4_4_4"),
        pytest.param(Concurrency(), [2**31 - 1, 2**31 - 1], id="unlimited_max_credit"),
    ],
)
async def test_subscribe_sets_amqp_prefetch(concurrency: Concurrency, expected: list[int]) -> None:
    server = AmqpServer("amqp://localhost")
    server._connection = MagicMock(spec=AmqpConnection, is_connected=True)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(), unsubscribe=AsyncMock()),
    )
    server._managed_session = managed

    subscriber = await server.subscribe(
        intake=callback_intake({"a": AsyncMock(), "b": AsyncMock()}, concurrency),
    )
    try:
        assert [
            call.kwargs["prefetch"] for call in managed.receiver_pool.subscribe.await_args_list
        ] == expected
    finally:
        await subscriber.close()


async def test_subscribe_treats_missing_channel_limit_as_unlimited() -> None:
    server = AmqpServer("amqp://localhost")
    server._connection = MagicMock(spec=AmqpConnection, is_connected=True)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(), unsubscribe=AsyncMock()),
    )
    server._managed_session = managed

    subscriber = await server.subscribe(
        intake=callback_intake({"a": AsyncMock()}, Concurrency(), {}),
    )
    try:
        assert managed.receiver_pool.subscribe.await_args.kwargs["prefetch"] == 2**31 - 1
    finally:
        await subscriber.close()


async def test_worker_propagates_channel_prefetch_to_amqp() -> None:
    server = AmqpServer("amqp://localhost")
    server._connection = MagicMock(spec=AmqpConnection, is_connected=True)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(), unsubscribe=AsyncMock()),
    )
    server._managed_session = managed
    app = Repid()
    app.servers.register_server("default", server, is_default=True)
    router = Router()

    @router.actor(channel=Channel(address="images", concurrency=Concurrency(messages=3)))
    async def image() -> None:
        pass

    @router.actor(channel=Channel(address="emails", concurrency=Concurrency(messages=2000)))
    async def email() -> None:
        pass

    app.include_router(router)
    worker = asyncio.create_task(
        app.run_worker(concurrency=Concurrency(messages=1000), register_signals=[]),
    )
    try:
        async with asyncio.timeout(1):
            while managed.receiver_pool.subscribe.await_count < 2:
                await asyncio.sleep(0)
        assert {
            call.args[2]: call.kwargs["prefetch"]
            for call in managed.receiver_pool.subscribe.await_args_list
        } == {"receiver-images": 3, "receiver-emails": 1000}
    finally:
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker


async def test_held_deliveries_from_a_detached_link_are_dropped() -> None:
    link = MagicMock(spec=ReceiverLink, can_settle=True)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(return_value=link), unsubscribe=AsyncMock()),
    )
    intake = callback_intake({"a": AsyncMock()})
    subscriber = await AmqpSubscriber.create(
        managed_session=managed,
        intake=intake,
        prefetch_by_queue={"a": 2},
        naming_strategy=lambda channel: channel,
        publish_fn=AsyncMock(),
    )
    receive = managed.receiver_pool.subscribe.call_args.args[1]
    try:
        await subscriber.pause()
        receive(b"stale", None, 1, b"one", link)
        # The link detaches before the worker gets the delivery; the broker requeues it.
        link.can_settle = False
        await subscriber.resume()
        assert not intake.submitted
        assert not subscriber._queues[0]
    finally:
        await subscriber.close()


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param(None, Header(durable=True), id="durable_by_default"),
        pytest.param(
            {"header": Header(durable=False, priority=9)},
            Header(durable=False, priority=9),
            id="caller_header_kept",
        ),
    ],
)
async def test_amqp_publish_header(params: dict[str, Any] | None, expected: Header) -> None:
    server = AmqpServer("amqp://localhost:5672")
    session = MagicMock()
    session.sender_pool.send = AsyncMock()
    server._managed_session = session

    await server.publish(
        channel="q",
        message=MessageData(payload=b"x", headers=None, content_type=None),
        server_specific_parameters=params,
    )

    session.sender_pool.send.assert_awaited_once()
    assert session.sender_pool.send.call_args.kwargs["message_header"] == expected


@pytest.mark.parametrize(
    ("concurrency", "prefetch", "expected"),
    [
        # Credit up to the message limit keeps the worker busy, so it is never held back.
        pytest.param(Concurrency(messages=1000), 0, 1, id="limit_without_prefetch"),
        pytest.param(Concurrency(messages=10), 100, 25, id="limit_with_prefetch"),
        pytest.param(Concurrency(), 0, (2**31 - 1) // 4, id="unlimited"),
    ],
)
async def test_subscribe_batches_only_spare_credit(
    concurrency: Concurrency,
    prefetch: int,
    expected: int,
) -> None:
    server = AmqpServer("amqp://localhost", prefetch=prefetch)
    server._connection = MagicMock(spec=AmqpConnection, is_connected=True)
    managed = MagicMock(
        spec=ManagedSession,
        receiver_pool=MagicMock(subscribe=AsyncMock(), unsubscribe=AsyncMock()),
    )
    server._managed_session = managed

    subscriber = await server.subscribe(intake=callback_intake({"a": AsyncMock()}, concurrency))
    try:
        assert managed.receiver_pool.subscribe.await_args.kwargs["credit_batch"] == expected
    finally:
        await subscriber.close()
