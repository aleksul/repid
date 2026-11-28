from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from repid import Concurrency
from repid.connections.abc import ReceivedMessageT
from repid.connections.sqs import SqsServer
from repid.connections.sqs import subscriber as sqs_subscriber
from repid.connections.sqs.message import SqsReceivedMessage
from repid.connections.sqs.subscriber import SqsSubscriber
from tests.intake import callback_intake, idle_intake

if TYPE_CHECKING:
    from types_aiobotocore_sqs.type_defs import MessageTypeDef


@pytest.mark.parametrize(
    ("concurrency", "channel_concurrency", "expected"),
    [
        pytest.param(Concurrency(messages=4), {}, 4, id="server_limit_4"),
        pytest.param(Concurrency(), {}, 10, id="unlimited"),
        pytest.param(Concurrency(messages=30), {}, 10, id="server_limit_30"),
        pytest.param(
            Concurrency(messages=1000),
            {"a": Concurrency(messages=3)},
            3,
            id="channel_limit",
        ),
    ],
)
async def test_native_channel_receive_count(
    concurrency: Concurrency,
    channel_concurrency: dict[str, Concurrency],
    expected: int,
) -> None:
    received = asyncio.Event()

    async def receive(**kwargs: object) -> dict[str, object]:
        assert kwargs["MaxNumberOfMessages"] == expected
        received.set()
        await asyncio.Event().wait()
        return {}

    client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    server = SqsServer(receive_wait_time_seconds=1, prefetch=0)
    server._client = client
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": AsyncMock()}, concurrency, channel_concurrency),
        )
        try:
            await asyncio.wait_for(received.wait(), 1)
        finally:
            await subscriber.close()


@pytest.mark.parametrize(
    ("prefetch", "expected"),
    [
        # One running slot plus one batch capped by the channel's limit of 1.
        pytest.param(None, 2, id="default_capped_by_limit"),
        pytest.param(3, 4, id="prefetch_3"),
    ],
)
async def test_sqs_prefetch_receives_ahead_of_the_workers_room(
    prefetch: int | None,
    expected: int,
) -> None:
    received = asyncio.Event()

    async def receive(**kwargs: object) -> dict[str, object]:
        assert kwargs["MaxNumberOfMessages"] == expected
        received.set()
        await asyncio.Event().wait()
        return {}

    server = SqsServer(receive_wait_time_seconds=1, prefetch=prefetch)
    server._client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": AsyncMock()}, Concurrency(messages=1)),
        )
        try:
            await asyncio.wait_for(received.wait(), 1)
        finally:
            await subscriber.close()


def test_sqs_rejects_negative_prefetch() -> None:
    with pytest.raises(ValueError, match="prefetch"):
        SqsServer(prefetch=-1)


@pytest.mark.parametrize("visibility_timeout", [0, 3])
async def test_sqs_receive_lease_matches_the_renewal_interval(visibility_timeout: int) -> None:
    requested: asyncio.Queue[dict[str, object]] = asyncio.Queue()

    async def receive(**kwargs: object) -> dict[str, object]:
        requested.put_nowait(kwargs)
        await asyncio.Event().wait()
        return {}

    server = SqsServer(visibility_timeout=visibility_timeout)
    server._client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": AsyncMock()}, Concurrency(messages=1)),
        )
        try:
            request = await asyncio.wait_for(requested.get(), 1)
            assert request.get("VisibilityTimeout") == (visibility_timeout or None)
        finally:
            await subscriber.close()


async def test_saturated_sqs_queue_does_not_block_other_queues() -> None:
    first_started = asyncio.Event()
    other_started = asyncio.Event()
    release = asyncio.Event()
    delivered_other = False
    next_receipt = 0

    async def receive(*, QueueUrl: str, **_: object) -> dict[str, list[MessageTypeDef]]:  # noqa: N803
        nonlocal delivered_other, next_receipt
        if QueueUrl == "b":
            await first_started.wait()
            if delivered_other:
                await asyncio.Event().wait()
            delivered_other = True
        next_receipt += 1
        return {"Messages": [{"ReceiptHandle": str(next_receipt)}]}

    async def blocked(_message: ReceivedMessageT) -> None:
        first_started.set()
        await release.wait()

    server = SqsServer(receive_wait_time_seconds=1, prefetch=0)
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(),
    )
    with patch.object(server, "_get_queue_url", side_effect=lambda channel: channel):  # pyrefly: ignore[implicit-any-lambda]
        subscriber = await server.subscribe(
            intake=callback_intake(
                {
                    "a": blocked,
                    "b": AsyncMock(side_effect=lambda _: other_started.set()),  # pyrefly: ignore[implicit-any-lambda]
                },
                Concurrency(messages=2),
                {"a": Concurrency(messages=1)},
            ),
        )
        try:
            await asyncio.wait_for(other_started.wait(), 1)
        finally:
            release.set()
            await subscriber.close()


async def test_sqs_receives_only_as_many_messages_as_it_can_submit() -> None:
    concurrency = Concurrency(messages=2)
    requested: asyncio.Queue[int] = asyncio.Queue()
    started: asyncio.Queue[str | None] = asyncio.Queue()
    release = asyncio.Event()
    receipts = iter(("1", "2"))

    async def receive(*, MaxNumberOfMessages: int, **_: object) -> dict[str, list[MessageTypeDef]]:  # noqa: N803
        requested.put_nowait(MaxNumberOfMessages)
        if (receipt := next(receipts, None)) is not None:
            return {"Messages": [{"MessageId": receipt, "ReceiptHandle": receipt}]}
        await asyncio.Event().wait()
        return {}

    async def callback(message: ReceivedMessageT) -> None:
        started.put_nowait(message.message_id)
        await release.wait()

    server = SqsServer(receive_wait_time_seconds=1, batch_size=2, prefetch=0)
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(),
    )
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, concurrency),
        )
        try:
            assert await asyncio.wait_for(requested.get(), 1) == 2
            assert await asyncio.wait_for(requested.get(), 1) == 1
            assert await asyncio.wait_for(started.get(), 1) == "1"
            assert await asyncio.wait_for(started.get(), 1) == "2"
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(requested.get(), 0.02)
            release.set()
            assert await asyncio.wait_for(requested.get(), 1) == 2
        finally:
            release.set()
            await subscriber.close()


async def test_sqs_unlimited_channel_keeps_receiving_full_batches() -> None:
    requested: asyncio.Queue[int] = asyncio.Queue()
    release = asyncio.Event()
    receipts = iter(str(index) for index in range(3))

    async def receive(*, MaxNumberOfMessages: int, **_: object) -> dict[str, list[MessageTypeDef]]:  # noqa: N803
        requested.put_nowait(MaxNumberOfMessages)
        if (receipt := next(receipts, None)) is not None:
            return {"Messages": [{"MessageId": receipt, "ReceiptHandle": receipt}]}
        await asyncio.Event().wait()
        return {}

    async def callback(_: ReceivedMessageT) -> None:
        await release.wait()

    server = SqsServer(receive_wait_time_seconds=1, batch_size=2)
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(),
    )
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency()),
        )
        try:
            # Pending callbacks do not shrink later receives without a message limit.
            for _ in range(4):
                assert await asyncio.wait_for(requested.get(), 1) == 2
        finally:
            release.set()
            await subscriber.close()


async def test_sqs_pause_returns_receipts_from_a_racing_receive() -> None:
    receiving = asyncio.Event()
    returned = asyncio.Event()
    resumed = asyncio.Event()
    callback = AsyncMock()

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        if receiving.is_set():
            resumed.set()
            await asyncio.Event().wait()
            return {}
        receiving.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return {"Messages": [{"ReceiptHandle": "racing-receipt"}]}
        return {}

    server = SqsServer(receive_wait_time_seconds=1)
    client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(side_effect=lambda **_: returned.set()),  # pyrefly: ignore[implicit-any-lambda]
    )
    server._client = client
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency(messages=1)),
        )
        try:
            await asyncio.wait_for(receiving.wait(), 1)
            await subscriber.pause()
            await asyncio.wait_for(returned.wait(), 1)
            callback.assert_not_awaited()
            client.change_message_visibility.assert_awaited_once_with(
                QueueUrl="queue-url",
                ReceiptHandle="racing-receipt",
                VisibilityTimeout=0,
            )
            await subscriber.resume()
            await asyncio.wait_for(resumed.wait(), 1)
        finally:
            await subscriber.close()


async def test_close_drains_a_receive_already_cancelled_by_pause() -> None:
    receiving = asyncio.Event()
    interrupted = asyncio.Event()
    finish_receive = asyncio.Event()
    callback = AsyncMock()

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        receiving.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            interrupted.set()
            await finish_receive.wait()
            return {"Messages": [{"ReceiptHandle": "racing-receipt"}]}
        return {}

    server = SqsServer()
    client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(),
    )
    server._client = client
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency(messages=1)),
        )
        closing: asyncio.Task[None] | None = None
        try:
            await asyncio.wait_for(receiving.wait(), 1)
            await subscriber.pause()
            await asyncio.wait_for(interrupted.wait(), 1)
            closing = asyncio.create_task(subscriber.close())
            await asyncio.sleep(0)
            assert subscriber.task.cancelling()
            await asyncio.sleep(0)
            finish_receive.set()
            await asyncio.wait_for(closing, 1)
            callback.assert_not_awaited()
            client.change_message_visibility.assert_awaited_once_with(
                QueueUrl="queue-url",
                ReceiptHandle="racing-receipt",
                VisibilityTimeout=0,
            )
        finally:
            finish_receive.set()
            await subscriber.close()


async def test_sqs_busy_queue_can_receive_during_an_empty_queue_poll() -> None:
    cold_polling = asyncio.Event()
    hot_received = asyncio.Event()
    hot_delivered = False

    async def receive(*, QueueUrl: str, **_: object) -> dict[str, list[MessageTypeDef]]:  # noqa: N803
        nonlocal hot_delivered
        if QueueUrl == "cold":
            cold_polling.set()
        elif not hot_delivered:
            await cold_polling.wait()
            hot_delivered = True
            return {"Messages": [{"ReceiptHandle": "hot-receipt"}]}
        await asyncio.Event().wait()
        return {}

    server = SqsServer()
    server._client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    with patch.object(server, "_get_queue_url", side_effect=lambda channel: channel):  # pyrefly: ignore[implicit-any-lambda]
        subscriber = await server.subscribe(
            intake=callback_intake(
                {
                    "cold": AsyncMock(),
                    "hot": AsyncMock(side_effect=lambda _: hot_received.set()),  # pyrefly: ignore[implicit-any-lambda]
                },
                Concurrency(messages=1),
            ),
        )
        try:
            await asyncio.wait_for(hot_received.wait(), 1)
        finally:
            await subscriber.close()


async def test_sqs_does_not_poll_when_paused_during_queue_lookup() -> None:
    looking_up = asyncio.Event()
    lookup_complete = asyncio.Event()
    release_lookup = asyncio.Event()
    polling = asyncio.Event()

    async def lookup(_channel: str) -> str:
        looking_up.set()
        await release_lookup.wait()
        lookup_complete.set()
        return "queue-url"

    async def receive(**_: object) -> None:
        polling.set()
        await asyncio.Event().wait()

    server = SqsServer()
    server._client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    with patch.object(server, "_get_queue_url", side_effect=lookup):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": AsyncMock()}),
        )
        try:
            await asyncio.wait_for(looking_up.wait(), 1)
            await subscriber.pause()
            release_lookup.set()
            await asyncio.wait_for(lookup_complete.wait(), 1)
            server._client.receive_message.assert_not_awaited()

            await subscriber.resume()
            await asyncio.wait_for(polling.wait(), 1)
        finally:
            release_lookup.set()
            await subscriber.close()


async def test_disconnect_waits_for_a_receipt_returned_by_a_cancelled_receive() -> None:
    receiving = asyncio.Event()
    returning = asyncio.Event()
    finish_return = asyncio.Event()

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        receiving.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            return {"Messages": [{"ReceiptHandle": "racing-receipt"}]}
        return {}

    async def change_visibility(**_: object) -> None:
        returning.set()
        await finish_return.wait()

    client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(side_effect=change_visibility),
    )
    server = SqsServer()
    server._client = client
    server._client_cm = AsyncMock()
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        await server.subscribe(
            intake=callback_intake({"a": AsyncMock()}, Concurrency(messages=1)),
        )
        await receiving.wait()
        disconnect = asyncio.create_task(server.disconnect())
        try:
            await returning.wait()
            assert not disconnect.done()
            assert server._client is client
            server._client_cm.__aexit__.assert_not_awaited()
        finally:
            finish_return.set()
            await asyncio.wait_for(disconnect, 1)
    assert server._client is None
    client.change_message_visibility.assert_awaited_once_with(
        QueueUrl="queue-url",
        ReceiptHandle="racing-receipt",
        VisibilityTimeout=0,
    )


async def test_pause_resume_returns_receipts_from_the_previous_receive_generation() -> None:
    receiving = asyncio.Event()
    returned = asyncio.Event()
    fetched = False

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        nonlocal fetched
        if fetched:
            await asyncio.Future()
        fetched = True
        receiving.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            return {"Messages": [{"ReceiptHandle": "old-receipt"}]}
        return {}

    server = SqsServer()
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(side_effect=lambda **_: returned.set()),  # pyrefly: ignore[implicit-any-lambda]
    )
    callback = AsyncMock()
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency(messages=1)),
        )
        try:
            await receiving.wait()
            await subscriber.pause()
            await subscriber.resume()
            await asyncio.wait_for(returned.wait(), 1)
            callback.assert_not_awaited()
        finally:
            await subscriber.close()


async def test_callback_can_close_its_subscriber() -> None:
    closed = asyncio.Event()
    fetched = False

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        nonlocal fetched
        if not fetched:
            fetched = True
            return {"Messages": [{"ReceiptHandle": "receipt"}]}
        await asyncio.Future()
        return {}

    async def callback(message: ReceivedMessageT) -> None:
        await subscriber.close()
        await message.ack()
        closed.set()

    server = SqsServer()
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        delete_message=AsyncMock(),
    )
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency(messages=1)),
        )
        try:
            await asyncio.wait_for(closed.wait(), 1)
            assert not subscriber.is_active
        finally:
            await subscriber.close()
    server._client.delete_message.assert_awaited_once()


async def test_failed_channel_stops_other_receive_loops() -> None:
    receiving = asyncio.Event()
    cancelled = asyncio.Event()

    async def consume_channel(channel: str) -> None:
        if channel == "bad":
            await receiving.wait()
            raise RuntimeError("failed channel")
        receiving.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    server = SqsServer()
    with patch.object(SqsSubscriber, "_consume_channel", side_effect=consume_channel):
        subscriber = SqsSubscriber(
            server,
            callback_intake({"bad": AsyncMock(), "other": AsyncMock()}),
        )
        try:
            with pytest.raises(RuntimeError, match="failed channel"):
                await asyncio.wait_for(asyncio.shield(subscriber.task), 1)
            assert cancelled.is_set()
        finally:
            await subscriber.close()


async def test_close_waits_for_held_receipts_to_return() -> None:
    returning = asyncio.Event()
    release_return = asyncio.Event()

    async def return_receipt(**_: object) -> None:
        returning.set()
        await release_return.wait()

    server = SqsServer(prefetch=1)
    server._client = MagicMock(
        receive_message=AsyncMock(return_value={"Messages": [{"ReceiptHandle": "receipt"}]}),
        change_message_visibility=AsyncMock(side_effect=return_receipt),
    )
    intake = callback_intake({"a": AsyncMock()}, Concurrency(messages=1))
    # The worker has no room, so the received message is held for it.
    intake.charge("a", 0)
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(intake=intake)
        sqs_subscriber = cast(SqsSubscriber, subscriber)
        async with asyncio.timeout(1):
            while not sqs_subscriber._submissions["a"]:
                await asyncio.sleep(0)
        closing = asyncio.create_task(subscriber.close())
        try:
            await asyncio.wait_for(returning.wait(), 1)
            assert not closing.done()
        finally:
            release_return.set()
            await asyncio.wait_for(closing, 1)
    assert not subscriber.is_active
    assert not intake.submitted
    server._client.change_message_visibility.assert_awaited_once_with(
        QueueUrl="queue-url",
        ReceiptHandle="receipt",
        VisibilityTimeout=0,
    )


async def test_sqs_skips_messages_that_fail_to_build(caplog: pytest.LogCaptureFixture) -> None:
    started: asyncio.Queue[str | None] = asyncio.Queue()
    batches = iter((["bad", "good"],))

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        if (batch := next(batches, None)) is not None:
            return {"Messages": [{"MessageId": r, "ReceiptHandle": r} for r in batch]}
        await asyncio.Event().wait()
        return {}

    async def callback(message: ReceivedMessageT) -> None:
        started.put_nowait(message.message_id)

    def build(*args: object) -> SqsReceivedMessage:
        raw = cast("MessageTypeDef", args[3])
        if raw.get("MessageId") == "bad":
            raise ValueError("broken message")
        return SqsReceivedMessage(*args)  # pyrefly: ignore[bad-argument-type]

    server = SqsServer(receive_wait_time_seconds=1)
    server._client = MagicMock(
        receive_message=AsyncMock(side_effect=receive),
        change_message_visibility=AsyncMock(),
        delete_message=AsyncMock(),
    )
    with (
        patch.object(server, "_get_queue_url", return_value="queue-url"),
        patch.object(sqs_subscriber, "SqsReceivedMessage", side_effect=build),
    ):
        subscriber = await server.subscribe(
            intake=callback_intake({"a": callback}, Concurrency(messages=2)),
        )
        try:
            assert await asyncio.wait_for(started.get(), 1) == "good"
        finally:
            await subscriber.close()

    assert "message.creation_error" in caplog.text


async def test_sqs_polls_again_when_intake_already_has_room() -> None:
    requested = asyncio.Event()

    async def receive(**_: object) -> dict[str, list[MessageTypeDef]]:
        requested.set()
        await asyncio.Event().wait()
        return {}

    server = SqsServer(receive_wait_time_seconds=1)
    server._client = MagicMock(receive_message=AsyncMock(side_effect=receive))
    real_count = SqsSubscriber._receive_count
    reported_full = False

    def receive_count(self: SqsSubscriber, channel: str) -> int:
        # Report no room once while the intake is ready, as a racing release would.
        nonlocal reported_full
        if not reported_full:
            reported_full = True
            return 0
        return real_count(self, channel)

    with (
        patch.object(server, "_get_queue_url", return_value="queue-url"),
        patch.object(SqsSubscriber, "_receive_count", receive_count),
    ):
        subscriber = await server.subscribe(intake=idle_intake(["a"], Concurrency(messages=1)))
        try:
            await asyncio.wait_for(requested.wait(), 1)
        finally:
            await subscriber.close()


async def test_sqs_pause_twice_is_idempotent() -> None:
    server = SqsServer(receive_wait_time_seconds=1)
    server._client = MagicMock(receive_message=AsyncMock(return_value={}))
    with patch.object(server, "_get_queue_url", return_value="queue-url"):
        subscriber = await server.subscribe(intake=idle_intake(["a"]))
        try:
            await subscriber.pause()
            await subscriber.pause()
            assert not cast(SqsSubscriber, subscriber)._paused_event.is_set()
        finally:
            await subscriber.close()
