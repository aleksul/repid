from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import nats
import pytest
from nats.aio.msg import Msg
from nats.js.api import ConsumerConfig, StreamConfig, StreamConsumerLimits
from nats.js.errors import APIError, NotFoundError
from nats.js.errors import Error as JetStreamError

from repid import Concurrency, Repid, Router
from repid.connections.abc import MessageAction, ReceivedMessageT
from repid.connections.nats.message_broker import (
    NatsReceivedMessage,
    NatsServer,
    NatsSubscriber,
    _delivery_ack_wait,
)
from repid.data import MessageData
from tests.intake import callback_intake


@patch.object(nats, "connect", new_callable=AsyncMock)
async def test_nats_connect_failure_clears_client_and_can_retry(
    mock_connect: AsyncMock,
) -> None:
    connected_client = MagicMock(is_connected=True)
    mock_connect.side_effect = [ConnectionError("offline"), connected_client]
    server = NatsServer("nats://localhost:4222")

    with pytest.raises(ConnectionError, match="offline"):
        await server.connect()

    assert not server.is_connected
    assert server._nc is None
    assert server._js is None

    await server.connect()

    assert server.is_connected
    assert server._nc is connected_client
    assert server._js is connected_client.jetstream.return_value
    assert mock_connect.call_count == 2


@patch.object(nats, "connect", new_callable=AsyncMock)
async def test_nats_connect_closes_stale_client_before_reconnect(
    mock_connect: AsyncMock,
) -> None:
    stale_client = MagicMock(is_connected=False, close=AsyncMock())
    server = NatsServer("nats://localhost:4222")
    server._nc = stale_client

    connected_client = MagicMock(is_connected=True)
    mock_connect.return_value = connected_client

    await server.connect()

    stale_client.close.assert_awaited_once()
    assert server._nc is connected_client
    assert server._js is connected_client.jetstream.return_value


@patch.object(nats, "connect", new_callable=AsyncMock)
async def test_nats_connect_failure_with_stale_client_closes_it(
    mock_connect: AsyncMock,
) -> None:
    stale_client = MagicMock(is_connected=False, close=AsyncMock())
    server = NatsServer("nats://localhost:4222")
    server._nc = stale_client
    mock_connect.side_effect = ConnectionError("offline")

    with pytest.raises(ConnectionError, match="offline"):
        await server.connect()

    stale_client.close.assert_awaited_once()
    assert server._nc is None
    assert server._js is None
    assert not server.is_connected


def _make_nats_received_message(msg: MagicMock) -> NatsReceivedMessage:
    return NatsReceivedMessage(msg, NatsServer("nats://localhost:4222"), "chan")


@pytest.mark.parametrize(
    ("settle", "subject"),
    [
        pytest.param(NatsReceivedMessage.nack, "repid_chan_dlq", id="dead_letter"),
        pytest.param(
            partial(NatsReceivedMessage.reply, payload=b"resp"),
            "reply.subject",
            id="reply",
        ),
    ],
)
async def test_nats_retry_after_ack_failure_only_acks(
    settle: Callable[[NatsReceivedMessage], Awaitable[None]],
    subject: str,
) -> None:
    server = NatsServer("nats://localhost:4222")
    server._js = MagicMock(publish=AsyncMock())
    msg = MagicMock(
        data=b"job",
        headers=None,
        reply="reply.subject",
        ack=AsyncMock(side_effect=[ConnectionError("ack failed"), None]),
    )
    message = NatsReceivedMessage(msg, server, "chan")

    with pytest.raises(ConnectionError, match="ack failed"):
        await settle(message)
    assert not message.is_acted_on
    await settle(message)

    server._js.publish.assert_awaited_once()
    assert server._js.publish.await_args.args[0] == subject
    assert msg.ack.await_count == 2
    assert message.is_acted_on


async def test_nats_reject_after_published_dead_letter_acks_instead_of_redelivering() -> None:
    server = NatsServer("nats://localhost:4222")
    server._js = MagicMock(publish=AsyncMock())
    msg = MagicMock(
        data=b"job",
        headers=None,
        ack=AsyncMock(side_effect=[ConnectionError("ack failed"), None]),
        nak=AsyncMock(),
    )
    message = NatsReceivedMessage(msg, server, "chan")

    with pytest.raises(ConnectionError, match="ack failed"):
        await message.nack()
    await message.reject()

    server._js.publish.assert_awaited_once()
    msg.nak.assert_not_awaited()
    assert msg.ack.await_count == 2
    assert message.action is MessageAction.nacked


async def test_nats_reply_retry_with_new_payload_only_acks() -> None:
    server = NatsServer("nats://localhost:4222")
    server._js = MagicMock(publish=AsyncMock())
    msg = MagicMock(
        data=b"job",
        headers=None,
        reply="reply.subject",
        ack=AsyncMock(side_effect=[ConnectionError("ack failed"), None]),
    )
    message = NatsReceivedMessage(msg, server, "chan")

    with pytest.raises(ConnectionError, match="ack failed"):
        await message.reply(payload=b"first")
    await message.reply(payload=b"corrected")

    # The first reply already reached the requester; a second would duplicate it.
    server._js.publish.assert_awaited_once()
    assert server._js.publish.await_args.args[1] == b"first"
    assert msg.ack.await_count == 2
    assert message.action is MessageAction.replied


async def test_nats_dead_letter_after_published_reply_only_acks() -> None:
    server = NatsServer("nats://localhost:4222")
    server._js = MagicMock(publish=AsyncMock())
    msg = MagicMock(
        data=b"job",
        headers=None,
        reply="reply.subject",
        ack=AsyncMock(side_effect=[ConnectionError("ack failed"), None]),
        term=AsyncMock(),
    )
    message = NatsReceivedMessage(msg, server, "chan")

    with pytest.raises(ConnectionError, match="ack failed"):
        await message.reply(payload=b"resp")
    await message.nack()

    server._js.publish.assert_awaited_once()
    msg.term.assert_not_awaited()
    assert msg.ack.await_count == 2
    assert message.action is MessageAction.replied


@pytest.mark.parametrize(
    ("ack_wait", "interval"),
    [(None, None), (0.75, 0.25), (3.0, 1.0)],
    ids=["no_ack_deadline", "subsecond_ack_deadline", "three_second_ack_deadline"],
)
def test_nats_keep_alive_interval(ack_wait: float | None, interval: float | None) -> None:
    server = NatsServer("nats://localhost:4222")
    message = NatsReceivedMessage(MagicMock(), server, "chan", ack_wait=ack_wait)
    assert message.keep_alive_interval == interval


@pytest.mark.parametrize(
    ("reply", "ack_wait"),
    [("", 3), ("$JS.ACK.s.c.3.1.1.0.0", 0.3)],
    ids=["default_ack_wait", "redelivery_backoff"],
)
def test_nats_retry_uses_delivery_specific_backoff(reply: str, ack_wait: float) -> None:
    config = ConsumerConfig(ack_wait=3, backoff=[3, 0.3])
    assert _delivery_ack_wait(config, Msg(MagicMock(), reply=reply)) == ack_wait


async def test_nats_received_message_ack_failure_resets_action() -> None:
    msg = MagicMock(ack=AsyncMock(side_effect=RuntimeError("ack failed")))
    received = _make_nats_received_message(msg)

    with pytest.raises(RuntimeError, match="ack failed"):
        await received.ack()

    assert received.action is None
    assert not received.is_acted_on


async def test_nats_received_message_reject_failure_resets_action() -> None:
    msg = MagicMock(nak=AsyncMock(side_effect=RuntimeError("nak failed")))
    received = _make_nats_received_message(msg)

    with pytest.raises(RuntimeError, match="nak failed"):
        await received.reject()

    assert received.action is None
    assert not received.is_acted_on


async def test_nats_keeps_renewing_while_rejection_is_in_flight() -> None:
    rejecting = asyncio.Event()
    release = asyncio.Event()

    async def nak() -> None:
        rejecting.set()
        await release.wait()

    raw = MagicMock(nak=AsyncMock(side_effect=nak), in_progress=AsyncMock())
    message = _make_nats_received_message(raw)
    rejection = asyncio.create_task(message.reject())
    try:
        await asyncio.wait_for(rejecting.wait(), 1)
        assert await message.keep_alive() is None
        raw.in_progress.assert_awaited_once()
    finally:
        release.set()
        await rejection
    assert await message.keep_alive() is False


def _server_with_durable(ack_wait: float = 30) -> tuple[NatsServer, MagicMock, MagicMock]:
    server = NatsServer("nats://localhost:4222")
    server._nc = MagicMock(is_connected=True)

    def consumer_info(stream: str, durable: str) -> MagicMock:
        info = MagicMock(
            push_bound=True,
            config=ConsumerConfig(
                max_ack_pending=7,
                ack_wait=ack_wait,
                deliver_group=durable,
                deliver_subject=f"inbox.{stream}.{durable}",
            ),
        )
        info.name = durable
        return info

    sub = MagicMock(unsubscribe=AsyncMock())
    js = MagicMock(
        find_stream_name_by_subject=AsyncMock(return_value="stream"),
        consumer_info=AsyncMock(side_effect=consumer_info),
        subscribe_bind=AsyncMock(return_value=sub),
        add_consumer=AsyncMock(),
        stream_info=AsyncMock(
            return_value=MagicMock(config=StreamConfig(consumer_limits=None)),
        ),
    )
    server._js = js
    return server, js, sub


@pytest.mark.parametrize(
    ("limit", "stream_limits", "expected"),
    [
        pytest.param(None, None, None, id="unlimited"),
        pytest.param(5, None, 5, id="channel_limit"),
        pytest.param(5, StreamConsumerLimits(), 5, id="stream_without_window"),
        pytest.param(5, StreamConsumerLimits(max_ack_pending=3), 3, id="stream_window"),
        pytest.param(2, StreamConsumerLimits(max_ack_pending=3), 2, id="tighter_channel"),
    ],
)
async def test_nats_new_durable_takes_message_limit_as_ack_window(
    limit: int | None,
    stream_limits: StreamConsumerLimits | None,
    expected: int | None,
) -> None:
    server, js, _ = _server_with_durable()
    created = js.consumer_info.side_effect("stream", "jobs_group")
    js.consumer_info.side_effect = [NotFoundError()]
    js.add_consumer.return_value = created
    js.stream_info.return_value.config = StreamConfig(consumer_limits=stream_limits)
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}, Concurrency(messages=limit)),
    )
    try:
        async with asyncio.timeout(1):
            while not js.subscribe_bind.await_count:
                await asyncio.sleep(0)
        assert js.add_consumer.call_args.kwargs["config"].max_ack_pending == expected
        if limit is None:
            js.stream_info.assert_not_awaited()
    finally:
        await subscriber.close()


async def test_nats_subscription_keeps_durable_configuration() -> None:
    server, js, _ = _server_with_durable()
    delivered = asyncio.Event()
    callback = AsyncMock(side_effect=lambda _: delivered.set())  # pyrefly: ignore[implicit-any-lambda]
    subscriber = await server.subscribe(
        intake=callback_intake(
            {"subject": callback, "other": callback},
            Concurrency(messages=1),
            {"subject": Concurrency(messages=3)},
        ),
    )
    async with asyncio.timeout(1):
        while js.subscribe_bind.await_count < 2:
            await asyncio.sleep(0)
    js.add_consumer.assert_not_awaited()
    assert js.consumer_info.await_count == 2
    assert all(
        call.kwargs["config"].max_ack_pending == 7 for call in js.subscribe_bind.await_args_list
    )
    raw = MagicMock(data=b"{}", headers=None, reply="")
    await js.subscribe_bind.call_args.kwargs["cb"](raw)
    await asyncio.wait_for(delivered.wait(), 1)
    callback.assert_awaited_once()
    await subscriber.close()


async def test_nats_does_not_bind_when_metadata_lookup_fails() -> None:
    server, js, _ = _server_with_durable()
    js.consumer_info.side_effect = TimeoutError("metadata unavailable")

    subscriber = await server.subscribe(
        intake=callback_intake({"subject": AsyncMock()}),
    )
    with pytest.raises(TimeoutError, match="metadata unavailable"):
        await subscriber.task
    js.subscribe_bind.assert_not_awaited()


async def test_nats_does_not_bind_a_nonmatching_durable() -> None:
    server, js, _ = _server_with_durable()
    js.consumer_info.side_effect = None
    js.consumer_info.return_value.config = ConsumerConfig(deliver_group="other")
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    with pytest.raises(JetStreamError, match="does not match the expected push queue"):
        await subscriber.task
    js.subscribe_bind.assert_not_awaited()


@pytest.mark.parametrize(
    "err_code",
    [10013, 10105, 10148, 10121],
    ids=["error_10013", "error_10105", "error_10148", "error_10121"],
)
async def test_nats_recovers_only_durable_create_conflicts(err_code: int) -> None:
    server, js, sub = _server_with_durable()
    existing = js.consumer_info.side_effect("stream", "jobs_group")
    js.consumer_info.side_effect = [NotFoundError(), existing]
    js.add_consumer.side_effect = APIError(err_code=err_code)
    binding = asyncio.Event()

    def bind(**_: Any) -> MagicMock:
        binding.set()
        return sub

    js.subscribe_bind.side_effect = bind
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        if err_code == 10121:
            with pytest.raises(APIError, match="10121"):
                await subscriber.task
            js.subscribe_bind.assert_not_awaited()
        else:
            await asyncio.wait_for(binding.wait(), 1)
            assert js.consumer_info.await_count == 2
            assert js.subscribe_bind.call_args.kwargs["config"] is existing.config
    finally:
        await subscriber.close()


async def test_nats_rebinds_if_concurrent_creation_replaced_the_inbox() -> None:
    server, js, first_sub = _server_with_durable()
    original = js.consumer_info.side_effect("stream", "jobs_group")
    original.push_bound = False
    winner = js.consumer_info.side_effect("stream", "jobs_group")
    winner.config.deliver_subject = "winner"
    js.consumer_info.side_effect = [NotFoundError(), winner]
    js.add_consumer.return_value = original
    second_sub = MagicMock(unsubscribe=AsyncMock())
    js.subscribe_bind.side_effect = [first_sub, second_sub]
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        async with asyncio.timeout(1):
            while js.subscribe_bind.await_count < 2:
                await asyncio.sleep(0)
        first_sub.unsubscribe.assert_awaited_once()
        assert js.subscribe_bind.call_args.kwargs["config"] is winner.config
    finally:
        await subscriber.close()
    second_sub.unsubscribe.assert_awaited_once()


@pytest.mark.parametrize(
    "metadata_error",
    [None, TimeoutError("stale lookup")],
    ids=["metadata_found", "metadata_lookup_timeout"],
)
async def test_nats_pause_resume_invalidates_startup_metadata(
    metadata_error: Exception | None,
) -> None:
    server, js, sub = _server_with_durable()
    original_consumer_info: Callable[[str, str], MagicMock] = js.consumer_info.side_effect
    lookup_started = asyncio.Event()
    release_lookup = asyncio.Event()

    async def lookup(stream: str, durable: str) -> MagicMock:
        if not lookup_started.is_set():
            lookup_started.set()
            await release_lookup.wait()
            if metadata_error is not None:
                raise metadata_error
        return original_consumer_info(stream, durable)

    js.consumer_info.side_effect = lookup
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        await asyncio.wait_for(lookup_started.wait(), 1)
        await subscriber.pause()
        await subscriber.resume()
        release_lookup.set()
        await asyncio.sleep(0)
        assert subscriber.is_active
        js.subscribe_bind.assert_awaited_once()
        sub.unsubscribe.assert_not_awaited()
    finally:
        release_lookup.set()
        await subscriber.close()
    sub.unsubscribe.assert_awaited_once()


async def test_nats_can_pause_before_starting_lookup() -> None:
    server, js, _ = _server_with_durable()
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        await subscriber.pause()
        await asyncio.sleep(0)
        js.consumer_info.assert_not_awaited()
    finally:
        await subscriber.close()


async def test_nats_skips_a_scheduled_binding_if_paused_before_it_starts() -> None:
    server, js, _ = _server_with_durable()
    original_consumer_info: Callable[[str, str], MagicMock] = js.consumer_info.side_effect
    metadata_loaded = asyncio.Event()

    async def lookup(stream: str, durable: str) -> MagicMock:
        # Wake the test before the subscriber schedules its binding task.
        metadata_loaded.set()
        return original_consumer_info(stream, durable)

    js.consumer_info.side_effect = lookup
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        async with asyncio.timeout(1):
            await metadata_loaded.wait()
            await subscriber.pause()
    finally:
        await subscriber.close()
    js.subscribe_bind.assert_not_awaited()


async def test_nats_unsubscribes_if_paused_while_subscription_is_opening() -> None:
    server, js, sub = _server_with_durable()
    opening = asyncio.Event()
    release = asyncio.Event()
    unsubscribed = asyncio.Event()
    sub.unsubscribe.side_effect = unsubscribed.set

    async def open_subscription(*_: Any, **__: Any) -> MagicMock:
        opening.set()
        await release.wait()
        return sub

    js.subscribe_bind.side_effect = open_subscription
    subscriber = await server.subscribe(
        intake=callback_intake({"subject": AsyncMock()}),
    )
    try:
        await asyncio.wait_for(opening.wait(), 1)
        await subscriber.pause()
        release.set()
        await asyncio.wait_for(unsubscribed.wait(), 1)
        assert not subscriber.is_active
    finally:
        release.set()
        await subscriber.close()


@pytest.mark.parametrize("fail_binding", [False, True], ids=["binding_succeeds", "binding_fails"])
async def test_nats_close_cleans_up_binding_in_progress(fail_binding: bool) -> None:
    server, js, sub = _server_with_durable()
    opening = asyncio.Event()
    release_bind = asyncio.Event()

    async def bind(**_: Any) -> MagicMock:
        opening.set()
        await release_bind.wait()
        if fail_binding:
            raise ConnectionError("binding failed")
        return sub

    js.subscribe_bind.side_effect = bind
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    await asyncio.wait_for(opening.wait(), 1)
    loop = asyncio.get_running_loop()
    previous_handler = loop.get_exception_handler()
    errors: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _, context: errors.append(context))
    try:
        closing = asyncio.create_task(subscriber.close())
        await asyncio.sleep(0)
        release_bind.set()
        await asyncio.wait_for(closing, 1)
        await asyncio.sleep(0)
        if fail_binding:
            sub.unsubscribe.assert_not_awaited()
        else:
            sub.unsubscribe.assert_awaited_once()
        assert not errors
    finally:
        release_bind.set()
        loop.set_exception_handler(previous_handler)
        await subscriber.close()


async def test_nats_close_waits_for_a_binding_started_by_resume() -> None:
    server, js, original = _server_with_durable()
    opened = asyncio.Event()

    def open_initial_subscription(**_: Any) -> MagicMock:
        opened.set()
        return original

    js.subscribe_bind.side_effect = open_initial_subscription
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    opening = asyncio.Event()
    release = asyncio.Event()
    resumed = MagicMock(unsubscribe=AsyncMock())

    async def bind(**_: Any) -> MagicMock:
        opening.set()
        await release.wait()
        return resumed

    async with asyncio.timeout(1):
        await opened.wait()
        await subscriber.pause()
        js.subscribe_bind.side_effect = bind
        resuming = asyncio.create_task(subscriber.resume())
        await opening.wait()
        closing = asyncio.create_task(subscriber.close())
        try:
            await asyncio.shield(subscriber.task)
            await asyncio.sleep(0)
            assert not closing.done()
        finally:
            release.set()
            await asyncio.gather(closing, resuming)
    resumed.unsubscribe.assert_awaited_once()


async def test_nats_cancelled_resume_rolls_back_partial_bindings() -> None:
    server, js, initial = _server_with_durable()
    original_consumer_info: Callable[[str, str], MagicMock] = js.consumer_info.side_effect
    both_opened = asyncio.Event()

    def open_initial_subscription(**_: Any) -> MagicMock:
        if js.subscribe_bind.await_count == 2:
            both_opened.set()
        return initial

    js.subscribe_bind.side_effect = open_initial_subscription
    subscriber = await server.subscribe(
        intake=callback_intake({"one": AsyncMock(), "two": AsyncMock()}),
    )
    looking_up_second = asyncio.Event()
    resumed = MagicMock(unsubscribe=AsyncMock())

    async def lookup(stream: str, durable: str) -> MagicMock:
        if durable == "two_group":
            looking_up_second.set()
            await asyncio.Future()
        return original_consumer_info(stream, durable)

    try:
        async with asyncio.timeout(1):
            await both_opened.wait()
            await subscriber.pause()
            js.consumer_info.side_effect = lookup
            js.subscribe_bind.side_effect = None
            js.subscribe_bind.return_value = resumed
            resuming = asyncio.create_task(subscriber.resume())
            await looking_up_second.wait()
            resuming.cancel()
            with pytest.raises(asyncio.CancelledError):
                await resuming
            assert not subscriber.is_active
            resumed.unsubscribe.assert_awaited_once()

            js.consumer_info.side_effect = original_consumer_info
            await subscriber.resume()
            assert subscriber.is_active
            assert js.subscribe_bind.await_count == 5
    finally:
        await subscriber.close()


async def test_nats_renews_all_deliveries_while_waiting_for_admission() -> None:
    server, js, sub = _server_with_durable(ack_wait=0.3)
    opened = asyncio.Event()
    release_actor = asyncio.Event()

    async def open_subscription(*_: Any, **__: Any) -> MagicMock:
        opened.set()
        return sub

    js.subscribe_bind.side_effect = open_subscription
    app = Repid()
    app.servers.register_server("default", server, is_default=True)
    router = Router()

    @router.actor(channel="jobs")
    async def job() -> None:
        await release_actor.wait()

    app.include_router(router)
    keep_alive_called = [asyncio.Event() for _ in range(3)]
    deliveries = [
        MagicMock(
            data=b"{}",
            headers={"topic": "job", "content-type": "application/json"},
            reply="",
            in_progress=AsyncMock(side_effect=event.set),
            ack=AsyncMock(),
            nak=AsyncMock(),
        )
        for event in keep_alive_called
    ]
    worker = asyncio.create_task(
        app.run_worker(
            concurrency=Concurrency(payload_bytes=2),
            messages_limit=3,
            graceful_shutdown_time=0.01,
            register_signals=[],
        ),
    )
    try:
        await asyncio.wait_for(opened.wait(), 1)
        handler = js.subscribe_bind.call_args.kwargs["cb"]
        for delivery in deliveries:
            await asyncio.wait_for(handler(delivery), 1)
        await asyncio.wait_for(
            asyncio.gather(*(event.wait() for event in keep_alive_called)),
            1,
        )
        release_actor.set()
        result = await asyncio.wait_for(asyncio.shield(worker), 1)
        assert result.processed == 3
        for delivery in deliveries:
            delivery.ack.assert_awaited_once()
            delivery.nak.assert_not_awaited()
    finally:
        release_actor.set()
        if not worker.done():
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def test_nats_pause_stops_intake_and_close_returns_held_deliveries() -> None:
    server, js, sub = _server_with_durable()
    opened = asyncio.Event()
    started = asyncio.Event()

    async def open_subscription(*_: Any, **__: Any) -> MagicMock:
        opened.set()
        return sub

    async def blocked(_message: ReceivedMessageT) -> None:
        started.set()
        await asyncio.Event().wait()

    js.subscribe_bind.side_effect = open_subscription
    intake = callback_intake({"jobs": blocked}, Concurrency(messages=1))
    subscriber = await server.subscribe(intake=intake)
    delivery = MagicMock(data=b"{}", headers=None, reply="", nak=AsyncMock())
    held = MagicMock(data=b"{}", headers=None, reply="", nak=AsyncMock())
    late = MagicMock(data=b"{}", headers=None, reply="", nak=AsyncMock())
    try:
        await asyncio.wait_for(opened.wait(), 1)
        handler = js.subscribe_bind.call_args.kwargs["cb"]
        await handler(delivery)
        await asyncio.wait_for(started.wait(), 1)
        # The worker is busy, so this one waits in the subscriber.
        await handler(held)
        await subscriber.pause()
        await handler(late)
        late.nak.assert_awaited_once()
        held.nak.assert_not_awaited()
    finally:
        await subscriber.close()
    held.nak.assert_awaited_once()
    # The worker owns the delivery it received and settles it itself.
    delivery.nak.assert_not_awaited()
    sub.unsubscribe.assert_awaited_once()
    for task in intake.tasks:
        task.cancel()
    await intake.join()


@pytest.mark.parametrize("close", [False, True], ids=["pause_subscriber", "close_subscriber"])
async def test_nats_held_delivery_survives_pause_and_returns_on_close(close: bool) -> None:
    server, js, _ = _server_with_durable()
    callback = AsyncMock()
    intake = callback_intake({"jobs": callback}, Concurrency(messages=1))
    intake.charge("jobs", 0)
    subscriber = await server.subscribe(intake=intake)
    raw = MagicMock(data=b"{}", headers=None, reply="", nak=AsyncMock())
    try:
        async with asyncio.timeout(1):
            while not js.subscribe_bind.await_count:
                await asyncio.sleep(0)
            handler = js.subscribe_bind.call_args.kwargs["cb"]
            await handler(raw)
            if close:
                await subscriber.close()
                raw.nak.assert_awaited_once()
                callback.assert_not_awaited()
            else:
                await subscriber.pause()
                raw.nak.assert_not_awaited()
                # Broker-assigned deliveries reach the worker once it has room.
                intake.release("jobs", 0)
                await asyncio.sleep(0)
                await intake.join()
                callback.assert_awaited_once()
    finally:
        await subscriber.close()


async def test_nats_pause_during_inbox_check_skips_rebind() -> None:
    server, js, first_sub = _server_with_durable()
    original = js.consumer_info.side_effect("stream", "jobs_group")
    original.push_bound = False
    winner: MagicMock = js.consumer_info.side_effect("stream", "jobs_group")
    winner.config.deliver_subject = "winner"
    js.add_consumer.return_value = original
    lookups = 0

    async def consumer_info(_stream: str, _durable: str) -> MagicMock:
        nonlocal lookups
        lookups += 1
        if lookups == 1:
            raise NotFoundError()
        # Pausing while the inbox is checked drops the subscription first.
        await subscriber.pause()
        return winner

    js.consumer_info.side_effect = consumer_info
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}),
    )
    try:
        async with asyncio.timeout(1):
            while lookups < 2 or subscriber.is_active:
                await asyncio.sleep(0)
            await asyncio.sleep(0)
        js.subscribe_bind.assert_awaited_once()
        first_sub.unsubscribe.assert_awaited_once()
    finally:
        await subscriber.close()


async def test_nats_cancelled_resume_after_newer_pause_does_not_pause_again() -> None:
    server, js, initial = _server_with_durable()
    original_consumer_info: Callable[[str, str], MagicMock] = js.consumer_info.side_effect
    subscriber = await server.subscribe(intake=callback_intake({"jobs": AsyncMock()}))
    looking_up = asyncio.Event()

    async def lookup(_stream: str, _durable: str) -> MagicMock:
        looking_up.set()
        await asyncio.Future()
        raise AssertionError("unreachable")

    try:
        async with asyncio.timeout(1):
            while js.subscribe_bind.await_count < 1:
                await asyncio.sleep(0)
            await subscriber.pause()
            js.consumer_info.side_effect = lookup
            resuming = asyncio.create_task(subscriber.resume())
            await looking_up.wait()
            await subscriber.pause()
            with patch.object(subscriber, "pause", AsyncMock()) as pause:
                resuming.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await resuming
            pause.assert_not_awaited()
            assert not subscriber.is_active
            js.consumer_info.side_effect = original_consumer_info
    finally:
        await subscriber.close()
    initial.unsubscribe.assert_awaited()


async def test_nats_cancelled_binding_does_not_raise_from_callback() -> None:
    server, _, _ = _server_with_durable()
    subscriber = cast(
        NatsSubscriber,
        await server.subscribe(intake=callback_intake({"jobs": AsyncMock()})),
    )

    async def bind() -> None:
        await asyncio.Future()

    binding = asyncio.create_task(bind())
    subscriber._bindings.add(binding)
    binding.cancel()
    with pytest.raises(asyncio.CancelledError):
        await binding

    subscriber._binding_done(binding)

    assert binding not in subscriber._bindings
    await subscriber.close()


async def _nats_wire_headers(message: MessageData) -> dict[str, str]:
    server = NatsServer("nats://localhost:4222")
    server._nc = MagicMock(is_connected=True)
    server._js = MagicMock(publish=AsyncMock())
    await server.publish(channel="chan", message=message)
    headers: dict[str, str] = server._js.publish.await_args.kwargs["headers"]
    return headers


async def test_nats_publish_round_trips_reply_to_and_content_type() -> None:
    headers = await _nats_wire_headers(
        MessageData(
            payload=b"job",
            headers={"x-trace": "1"},
            content_type="text/plain",
            reply_to="replies",
        ),
    )

    message = _make_nats_received_message(
        MagicMock(data=b"job", headers=headers, reply="$JS.ACK.stream.durable.1.1.1.1.1"),
    )

    assert (message.headers, message.content_type, message.reply_to) == (
        {"x-trace": "1"},
        "text/plain",
        "replies",
    )


async def test_nats_dead_letter_keeps_reply_to_and_content_type() -> None:
    server = NatsServer("nats://localhost:4222")
    server._js = MagicMock(publish=AsyncMock())
    wire = {"x-trace": "1", "content-type": "text/plain", "reply-to": "replies"}
    message = NatsReceivedMessage(
        MagicMock(data=b"job", headers=wire, reply="$JS.ACK.x", ack=AsyncMock()),
        server,
        "chan",
    )

    await message.nack()

    assert server._js.publish.await_args.kwargs["headers"] == {
        **wire,
        "x-repid-original-channel": "chan",
    }
