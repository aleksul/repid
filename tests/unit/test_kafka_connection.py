from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from aiokafka import OffsetAndMetadata
from aiokafka.structs import TopicPartition

from repid import Concurrency, Repid, Router
from repid.connections.abc import MessageAction, ReceivedMessageT
from repid.connections.kafka import message_broker
from repid.connections.kafka.message import KafkaReceivedMessage
from repid.connections.kafka.message_broker import KafkaServer
from repid.connections.kafka.subscriber import KafkaSubscriber, _PartitionDeliveryState
from repid.data import MessageData
from tests.intake import callback_intake

_Disposition = Callable[[KafkaReceivedMessage], Coroutine[object, None, None]]


@patch.object(message_broker, "AIOKafkaProducer")
async def test_kafka_connect_failed_start_is_stopped_and_can_retry(
    mock_producer_cls: MagicMock,
) -> None:
    failed_producer = MagicMock(
        start=AsyncMock(side_effect=ConnectionError("offline")),
        stop=AsyncMock(),
    )
    connected_producer = MagicMock(start=AsyncMock(), stop=AsyncMock())
    mock_producer_cls.side_effect = [failed_producer, connected_producer]
    server = KafkaServer("localhost:9092")

    with pytest.raises(ConnectionError, match="offline"):
        await server.connect()

    assert not server.is_connected
    failed_producer.stop.assert_awaited_once()

    await server.connect()

    assert server.is_connected
    assert mock_producer_cls.call_count == 2
    connected_producer.start.assert_awaited_once()


@patch.object(message_broker, "AIOKafkaProducer")
async def test_kafka_connect_cancelled_start_is_stopped_and_not_published(
    mock_producer_cls: MagicMock,
) -> None:
    producer = MagicMock(start=AsyncMock(side_effect=asyncio.CancelledError), stop=AsyncMock())
    mock_producer_cls.return_value = producer
    server = KafkaServer("localhost:9092")

    with pytest.raises(asyncio.CancelledError):
        await server.connect()

    assert not server.is_connected
    producer.stop.assert_awaited_once()


@patch.object(message_broker, "AIOKafkaProducer")
async def test_kafka_connect_preserves_start_error_when_cleanup_fails(
    mock_producer_cls: MagicMock,
) -> None:
    producer = MagicMock(
        start=AsyncMock(side_effect=ConnectionError("startup failed")),
        stop=AsyncMock(side_effect=RuntimeError("cleanup failed")),
    )
    mock_producer_cls.return_value = producer
    server = KafkaServer("localhost:9092")

    with pytest.raises(ConnectionError, match="startup failed"):
        await server.connect()

    assert not server.is_connected
    producer.stop.assert_awaited_once()


async def test_kafka_rewound_fetch_keeps_commit_order_and_single_delivery() -> None:
    partition = TopicPartition("topic", 0)
    rewind = asyncio.Event()
    deliveries: asyncio.Queue[ReceivedMessageT] = asyncio.Queue()

    def record(offset: int) -> MagicMock:
        return MagicMock(topic="topic", partition=0, offset=offset, value=b"job", headers=None)

    async def getmany(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        if consumer.getmany.await_count == 1:
            return {partition: [record(100), record(101)]}
        if consumer.getmany.await_count == 2:
            await rewind.wait()
            # A position reset fetches a lower offset and an in-flight one again.
            return {partition: [record(90), record(100)]}
        await asyncio.Future()
        return {}

    async def on_message(message: ReceivedMessageT) -> None:
        await deliveries.put(message)

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=getmany),
        commit=AsyncMock(),
        assignment=Mock(return_value={partition}),
        paused=Mock(return_value=set()),
    )
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({"topic": on_message}))
    await subscriber.start()
    try:
        async with asyncio.timeout(1):
            first, second = await deliveries.get(), await deliveries.get()
            rewind.set()
            rewound = await deliveries.get()
            await first.ack()
            await second.ack()
            consumer.commit.assert_not_awaited()
            await rewound.ack()
        assert [first.message_id, second.message_id, rewound.message_id] == [
            "topic:0:100",
            "topic:0:101",
            "topic:0:90",
        ]
        assert deliveries.empty()
        consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(102, "")})
    finally:
        await subscriber.close()


async def test_kafka_refetch_redelivers_record_after_failed_settlement() -> None:
    partition = TopicPartition("topic", 0)
    refetch = asyncio.Event()
    deliveries: asyncio.Queue[ReceivedMessageT] = asyncio.Queue()

    def record(offset: int) -> MagicMock:
        return MagicMock(topic="topic", partition=0, offset=offset, value=b"job", headers=None)

    async def getmany(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        if consumer.getmany.await_count == 1:
            return {partition: [record(100)]}
        if consumer.getmany.await_count == 2:
            await refetch.wait()
            # A position reset fetches the abandoned record again.
            return {partition: [record(100)]}
        await asyncio.Future()
        return {}

    async def on_message(message: ReceivedMessageT) -> None:
        await deliveries.put(message)

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=getmany),
        commit=AsyncMock(),
        assignment=Mock(return_value={partition}),
        paused=Mock(return_value=set()),
    )
    server = KafkaServer("localhost:9092", reject_topic_strategy=lambda topic: f"{topic}.rejected")
    server._producer = MagicMock(
        send_and_wait=AsyncMock(side_effect=[ConnectionError("publish failed"), None]),
    )
    subscriber = KafkaSubscriber(server, consumer, callback_intake({"topic": on_message}))
    await subscriber.start()
    try:
        async with asyncio.timeout(1):
            first = await deliveries.get()
            with pytest.raises(ConnectionError, match="publish failed"):
                await first.reject()
            refetch.set()
            second = await deliveries.get()
            # The redelivery owns the record now; the stale one cannot settle it.
            await first.ack()
            assert not first.is_acted_on
            consumer.commit.assert_not_awaited()
            await second.ack()
        assert second.message_id == "topic:0:100"
        consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(101, "")})
    finally:
        await subscriber.close()


async def test_kafka_rewind_below_committed_offset_skips_committed_records() -> None:
    consumer = MagicMock(commit=AsyncMock(), stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    partition = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={10: False})
    subscriber._partitions[partition] = state
    await subscriber._mark_complete(10, partition, state)
    consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(11, "")})

    # A position reset refetches already committed records next to new work.
    assert subscriber._track_offsets(state, [5, 6, 10, 11]) == {11}
    assert state.offsets == {11: False}
    await subscriber._mark_complete(5, partition, state)
    consumer.commit.assert_awaited_once()

    await subscriber._mark_complete(11, partition, state)
    assert consumer.commit.call_args.args[0][partition].offset == 12
    await subscriber.close()


async def test_kafka_commit_failure_and_concurrent_completion() -> None:
    consumer = MagicMock(commit=AsyncMock(), stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    partition = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={0: False, 1: False, 2: False})
    subscriber._partitions[partition] = state
    await subscriber._mark_complete(1, partition, state)
    consumer.commit.assert_not_awaited()
    consumer.commit.side_effect = ConnectionError("commit failed")
    with pytest.raises(ConnectionError, match="commit failed"):
        await subscriber._mark_complete(0, partition, state)
    assert state.offsets == {0: True, 1: True, 2: False}
    consumer.commit.side_effect = None
    await asyncio.gather(
        subscriber._mark_complete(0, partition, state),
        subscriber._mark_complete(2, partition, state),
    )
    assert not state.offsets
    await subscriber._mark_complete(0, partition, state)
    assert consumer.commit.call_args.args[0][partition].offset == 3
    await subscriber.close()


async def test_kafka_completions_during_commit_share_the_next_commit() -> None:
    partition = TopicPartition("topic", 0)
    started = asyncio.Event()
    release = asyncio.Event()

    async def commit(_offsets: dict[TopicPartition, OffsetAndMetadata]) -> None:
        started.set()
        await release.wait()

    consumer = MagicMock(commit=AsyncMock(side_effect=commit), stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    state = _PartitionDeliveryState(offsets=dict.fromkeys(range(5), False))
    subscriber._partitions[partition] = state
    first = asyncio.create_task(subscriber._mark_complete(0, partition, state))
    try:
        async with asyncio.timeout(1):
            await started.wait()
            rest = asyncio.gather(
                *(subscriber._mark_complete(offset, partition, state) for offset in range(1, 5)),
            )
            await asyncio.sleep(0)
            release.set()
            await asyncio.gather(first, rest)
        assert [call.args for call in consumer.commit.await_args_list] == [
            ({partition: OffsetAndMetadata(1, "")},),
            ({partition: OffsetAndMetadata(5, "")},),
        ]
        assert not state.offsets
    finally:
        release.set()
        await subscriber.close()


async def test_kafka_commit_finishes_before_next_commit_when_caller_is_cancelled() -> None:
    partition = TopicPartition("topic", 0)
    started = asyncio.Event()
    release = asyncio.Event()

    async def commit(offsets: dict[TopicPartition, OffsetAndMetadata]) -> None:
        if offsets[partition].offset == 1:
            started.set()
            await release.wait()

    consumer = MagicMock(commit=AsyncMock(side_effect=commit), stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    state = _PartitionDeliveryState(offsets={0: False, 1: False})
    subscriber._partitions[partition] = state
    first = asyncio.create_task(subscriber._mark_complete(0, partition, state))
    try:
        async with asyncio.timeout(1):
            await started.wait()
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            second = asyncio.create_task(subscriber._mark_complete(1, partition, state))
            await asyncio.sleep(0)
            consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(1, "")})
            release.set()
            await second
        assert consumer.commit.await_args_list[-1].args == ({partition: OffsetAndMetadata(2, "")},)
    finally:
        release.set()
        await subscriber.close()


async def test_kafka_rebalance_revokes_pending_commit() -> None:
    partition = TopicPartition("topic", 0)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def commit(_offsets: dict[TopicPartition, OffsetAndMetadata]) -> None:
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    consumer = MagicMock(commit=AsyncMock(side_effect=commit), stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    state = _PartitionDeliveryState(offsets={0: False})
    subscriber._partitions[partition] = state
    old = asyncio.create_task(subscriber._mark_complete(0, partition, state))
    try:
        async with asyncio.timeout(1):
            await started.wait()
            subscriber.on_partitions_revoked({partition})
            await cancelled.wait()
            await old
        assert not state.owned
        assert partition not in subscriber._partitions
    finally:
        await subscriber.close()


@pytest.mark.parametrize(
    ("disposition", "action"),
    [
        (KafkaReceivedMessage.reject, MessageAction.rejected),
        (KafkaReceivedMessage.nack, MessageAction.nacked),
    ],
    ids=["reject_message", "nack_message"],
)
async def test_kafka_concurrent_dispositions_publish_only_once(
    disposition: _Disposition,
    action: MessageAction,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def publish(**_: object) -> None:
        started.set()
        await release.wait()

    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock(side_effect=publish))
    server._producer = producer
    commit = AsyncMock()
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(server, record, commit, is_owned=lambda: True)
    settlement = asyncio.create_task(disposition(message))
    try:
        async with asyncio.timeout(1):
            await started.wait()
            await message.ack()
            await message.reject()
            await message.nack()
            commit.assert_not_awaited()
    finally:
        release.set()
        await settlement
    assert message.action is action
    producer.send_and_wait.assert_awaited_once()
    commit.assert_awaited_once()


@pytest.mark.parametrize(
    ("disposition", "action"),
    [
        (KafkaReceivedMessage.reject, MessageAction.rejected),
        (KafkaReceivedMessage.nack, MessageAction.nacked),
    ],
    ids=["reject_message", "nack_message"],
)
async def test_kafka_retries_only_the_commit_after_successful_publication(
    disposition: _Disposition,
    action: MessageAction,
) -> None:
    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock())
    server._producer = producer
    commit = AsyncMock(side_effect=[ConnectionError("commit failed"), None])
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(server, record, commit, is_owned=lambda: True)

    with pytest.raises(ConnectionError, match="commit failed"):
        await disposition(message)
    assert message.action is None
    await message.ack()

    assert message.action is action
    producer.send_and_wait.assert_awaited_once()
    assert commit.await_count == 2


async def test_kafka_repeated_cancellation_leaves_reserved_settlement_running() -> None:
    publishing = asyncio.Event()
    release = asyncio.Event()
    completed = asyncio.Event()

    async def publish(**_: object) -> None:
        publishing.set()
        await release.wait()

    server = KafkaServer("localhost:9092")
    server._producer = MagicMock(send_and_wait=AsyncMock(side_effect=publish))
    commit = AsyncMock(side_effect=completed.set)
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(server, record, commit, is_owned=lambda: True)
    settlement = asyncio.create_task(message.reject())
    try:
        async with asyncio.timeout(1):
            await publishing.wait()
            settlement.cancel()
            await asyncio.sleep(0)
            settlement.cancel()
            with pytest.raises(asyncio.CancelledError):
                await settlement
            release.set()
            await completed.wait()
        assert message.action is MessageAction.rejected
        commit.assert_awaited_once()
    finally:
        release.set()


@pytest.mark.parametrize(
    "disposition",
    [KafkaReceivedMessage.nack, KafkaReceivedMessage.reject],
    ids=["nack_message", "reject_message"],
)
@pytest.mark.parametrize(
    "publish_fails",
    [False, True],
    ids=["publication_succeeds", "publication_fails"],
)
async def test_kafka_cancelled_publication_completes_or_releases_its_settlement(
    disposition: _Disposition,
    publish_fails: bool,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def publish(**_: object) -> None:
        started.set()
        await release.wait()
        if publish_fails:
            raise ConnectionError("publication failed")

    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock(side_effect=publish))
    server._producer = producer
    consumer = MagicMock(commit=AsyncMock(), stop=AsyncMock())
    subscriber = KafkaSubscriber(server, consumer, callback_intake({}))
    partition = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={0: False, 1: False})
    subscriber._partitions[partition] = state
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(
        server,
        record,
        lambda: subscriber._mark_complete(0, partition, state),
        is_owned=lambda: state.owned,
    )
    loop = asyncio.get_running_loop()
    previous_handler = loop.get_exception_handler()
    errors: list[dict[str, Any]] = []
    loop.set_exception_handler(lambda _, context: errors.append(context))
    settlement = asyncio.create_task(disposition(message))
    try:
        async with asyncio.timeout(1):
            await started.wait()
            settlement.cancel()
            await asyncio.sleep(0)
            assert not settlement.done()
            await disposition(message)
            await subscriber._mark_complete(1, partition, state)
            consumer.commit.assert_not_awaited()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await settlement
            if publish_fails:
                assert message.action is None
                assert state.offsets == {0: False, 1: True}
                producer.send_and_wait.side_effect = None
                await disposition(message)
            assert not state.offsets
            consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(2, "")})
            assert producer.send_and_wait.await_count == (2 if publish_fails else 1)
            assert not errors
    finally:
        release.set()
        await asyncio.gather(settlement, return_exceptions=True)
        loop.set_exception_handler(previous_handler)
        await subscriber.close()


async def test_kafka_cancelled_ack_waiting_for_commit_lock_still_completes() -> None:
    server = KafkaServer("localhost:9092")
    consumer = MagicMock(commit=AsyncMock(), stop=AsyncMock())
    subscriber = KafkaSubscriber(server, consumer, callback_intake({}))
    partition = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={0: False, 1: False})
    subscriber._partitions[partition] = state
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(
        server,
        record,
        lambda: subscriber._mark_complete(0, partition, state),
        is_owned=lambda: state.owned,
    )
    await state.lock.acquire()
    settlement = asyncio.create_task(message.ack())
    try:
        async with asyncio.timeout(1):
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert message.action is MessageAction.acked
            assert state.offsets == {0: True, 1: False}
            consumer.commit.assert_not_awaited()
            settlement.cancel()
            await asyncio.sleep(0)
            assert not settlement.done()
            state.lock.release()
            with pytest.raises(asyncio.CancelledError):
                await settlement
            await subscriber._mark_complete(1, partition, state)
            assert not state.offsets
            assert consumer.commit.await_args_list[-1].args == (
                {partition: OffsetAndMetadata(2, "")},
            )
    finally:
        if state.lock.locked():
            state.lock.release()
        await asyncio.gather(settlement, return_exceptions=True)
        await subscriber.close()


@pytest.mark.parametrize(
    "revoke_before_publication",
    [False, True],
    ids=["revoke_during_publication", "revoke_before_publication"],
)
async def test_kafka_reserved_publication_cannot_commit_a_revoked_assignment(
    revoke_before_publication: bool,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def publish(**_: object) -> None:
        started.set()
        await release.wait()

    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock(side_effect=publish))
    server._producer = producer
    consumer = MagicMock(commit=AsyncMock(), stop=AsyncMock())
    subscriber = KafkaSubscriber(server, consumer, callback_intake({}))
    partition = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={0: False})
    subscriber._partitions[partition] = state
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=None)
    message = KafkaReceivedMessage(
        server,
        record,
        lambda: subscriber._mark_complete(0, partition, state),
        is_owned=lambda: state.owned,
    )
    settlement = asyncio.create_task(message.reject())
    try:
        async with asyncio.timeout(1):
            if revoke_before_publication:
                await asyncio.sleep(0)
            else:
                await started.wait()
            subscriber.on_partitions_revoked({partition})
            release.set()
            await settlement
            consumer.commit.assert_not_awaited()
            assert state.offsets == {0: False}
            assert producer.send_and_wait.await_count == (0 if revoke_before_publication else 1)
    finally:
        release.set()
        await asyncio.gather(settlement, return_exceptions=True)
        await subscriber.close()


@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_rebalance_fences_stale_delivery(
    mock_consumer: MagicMock,
) -> None:
    partition = TopicPartition("topic", 0)
    deliveries: asyncio.Queue[ReceivedMessageT] = asyncio.Queue()
    reassigned = asyncio.Event()
    paused: set[TopicPartition] = set()
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job")

    async def getmany(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        if consumer.getmany.await_count == 1:
            return {partition: [record]}
        if consumer.getmany.await_count == 2:
            await reassigned.wait()
            return {partition: [record]}
        await asyncio.Future()
        return {}

    async def on_message(message: ReceivedMessageT) -> None:
        deliveries.put_nowait(message)
        if not reassigned.is_set():
            # The worker keeps running a delivery whose partition was revoked.
            await asyncio.Future()

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=getmany),
        commit=AsyncMock(),
        assignment=Mock(return_value={partition}),
        paused=Mock(side_effect=paused.copy),
        pause=Mock(side_effect=lambda *partitions: paused.update(partitions)),  # pyrefly: ignore[implicit-any-lambda]
        resume=Mock(side_effect=lambda *partitions: paused.difference_update(partitions)),  # pyrefly: ignore[implicit-any-lambda]
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock())
    server._producer = producer
    intake = callback_intake({"topic": on_message}, Concurrency(messages=2))
    subscriber = await server.subscribe(intake=intake)
    listener = consumer.subscribe.call_args.kwargs["listener"]
    try:
        async with asyncio.timeout(1):
            old = await deliveries.get()
            await subscriber.pause()
            listener.on_partitions_revoked({partition})

            paused.clear()  # aiokafka creates new pause state on assignment.
            listener.on_partitions_assigned({partition})
            assert paused == {partition}
            await subscriber.resume()
            assert not paused
            reassigned.set()
            current = await deliveries.get()

            await old.ack()
            await old.reject()
            await old.nack()
            producer.send_and_wait.assert_not_awaited()
            consumer.commit.assert_not_awaited()
            await current.ack()
        consumer.commit.assert_awaited_once_with({partition: OffsetAndMetadata(1, "")})
    finally:
        await subscriber.close()
        for task in intake.tasks:
            task.cancel()
        await intake.join()


@pytest.mark.parametrize("cleanup_fails", [False, True], ids=["cleanup_succeeds", "cleanup_fails"])
@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_subscribe_closes_consumer_after_cancelled_start(
    mock_consumer: MagicMock,
    cleanup_fails: bool,
) -> None:
    consumer = MagicMock(
        start=AsyncMock(side_effect=asyncio.CancelledError),
        stop=AsyncMock(side_effect=RuntimeError("stop failed") if cleanup_fails else None),
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    server._producer = MagicMock()
    with pytest.raises(asyncio.CancelledError):
        await server.subscribe(
            intake=callback_intake({"topic": AsyncMock()}),
        )
    consumer.stop.assert_awaited_once()
    assert not server._active_subscribers


@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_disconnect_stops_consumer_after_poll_failure(mock_consumer: MagicMock) -> None:
    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=ConnectionError("poll failed")),
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    server._producer = MagicMock(stop=AsyncMock())
    subscriber = await server.subscribe(
        intake=callback_intake({"topic": AsyncMock()}),
    )
    with pytest.raises(ConnectionError, match="poll failed"):
        await subscriber.task
    assert not subscriber.is_active
    await server.disconnect()
    await subscriber.close()
    consumer.stop.assert_awaited_once()
    assert not server._active_subscribers


@pytest.mark.parametrize(
    ("limit", "channel_concurrency", "count", "fetch_max_bytes"),
    [
        (3, None, 3, None),
        (None, None, 1000, None),
        (1000, {"topic": Concurrency(messages=3, payload_bytes=10240)}, 3, 10240),
    ],
    ids=["worker_message_limit", "default_batch_limit", "channel_message_and_byte_limits"],
)
@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_poll_batch_limit(
    mock_consumer: MagicMock,
    limit: int | None,
    channel_concurrency: dict[str, Concurrency] | None,
    count: int,
    fetch_max_bytes: int | None,
) -> None:
    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        assignment=Mock(return_value=set()),
        paused=Mock(return_value=set()),
        getmany=AsyncMock(side_effect=asyncio.CancelledError),
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    server._producer = MagicMock()
    subscriber = await server.subscribe(
        intake=callback_intake(
            {"topic": AsyncMock(), "other": AsyncMock()},
            Concurrency(messages=limit),
            channel_concurrency or {},
        ),
    )
    await asyncio.sleep(0)
    consumer.getmany.assert_awaited_once_with(timeout_ms=1000, max_records=count)
    assert mock_consumer.call_args.kwargs.get("fetch_max_bytes") == fetch_max_bytes
    await subscriber.close()


@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_saturated_topic_does_not_block_other_topics(mock_consumer: MagicMock) -> None:
    first, other = TopicPartition("a", 0), TopicPartition("b", 0)
    paused: set[TopicPartition] = set()
    release = asyncio.Event()
    other_started = asyncio.Event()
    resumed = asyncio.Event()
    delivered = set()

    async def getmany(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        for partition in (first, other):
            if partition not in delivered and partition not in paused:
                delivered.add(partition)
                return {partition: [MagicMock(topic=partition.topic, offset=0)]}
        await asyncio.Event().wait()
        return {}

    def resume(*partitions: TopicPartition) -> None:
        paused.difference_update(partitions)
        if first in partitions:
            resumed.set()

    async def blocked(_message: ReceivedMessageT) -> None:
        await release.wait()

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=getmany),
        assignment=Mock(return_value={first, other}),
        paused=Mock(side_effect=paused.copy),
        pause=Mock(side_effect=lambda *partitions: paused.update(partitions)),  # pyrefly: ignore[implicit-any-lambda]
        resume=Mock(side_effect=resume),
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    server._producer = MagicMock()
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
        assert first in paused
        await subscriber.pause()
        await subscriber.resume()
        assert first in paused
        release.set()
        await asyncio.wait_for(resumed.wait(), 1)
    finally:
        release.set()
        await subscriber.close()


@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_republishes_unadmitted_record_without_committed_offset(
    mock_consumer: MagicMock,
) -> None:
    admitted, refused = TopicPartition("jobs", 0), TopicPartition("jobs", 1)
    headers = [("topic", b"job"), ("content-type", b"application/json")]
    records = {
        partition: [
            MagicMock(
                topic="jobs",
                partition=partition.partition,
                offset=0,
                value=b"{}",
                headers=headers,
            ),
        ]
        for partition in (admitted, refused)
    }
    returning = asyncio.Event()

    async def poll(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        if consumer.getmany.await_count == 1:
            return records
        await asyncio.Event().wait()
        return {}

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=poll),
        commit=AsyncMock(),
    )
    mock_consumer.return_value = consumer
    producer = MagicMock(send_and_wait=AsyncMock(side_effect=lambda *_, **__: returning.set()))  # pyrefly: ignore[implicit-any-lambda]
    server = KafkaServer("localhost:9092", auto_offset_reset="latest")
    server._producer = producer
    app = Repid()
    app.servers.register_server("default", server, is_default=True)
    router = Router()

    @router.actor(channel="jobs")
    async def job() -> None:
        await asyncio.wait_for(returning.wait(), 1)

    app.include_router(router)
    result = await asyncio.wait_for(
        app.run_worker(concurrency=Concurrency(messages=2), messages_limit=1, register_signals=[]),
        2,
    )

    assert result.processed == 1
    producer.send_and_wait.assert_awaited_once()
    consumer.commit.assert_any_await({admitted: OffsetAndMetadata(1, "")})
    consumer.commit.assert_any_await({refused: OffsetAndMetadata(1, "")})


@patch.object(message_broker, "AIOKafkaConsumer")
async def test_kafka_keeps_polling_paused_partitions(mock_consumer: MagicMock) -> None:
    partition = TopicPartition("jobs", 0)
    first_poll = asyncio.Event()
    finish_poll = asyncio.Event()
    paused_poll = asyncio.Event()
    paused: set[TopicPartition] = set()

    async def poll(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        if not first_poll.is_set():
            first_poll.set()
            await finish_poll.wait()
            return {}
        assert paused == {partition}
        paused_poll.set()
        return await asyncio.Future()

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=poll),
        assignment=Mock(return_value={partition}),
        paused=Mock(side_effect=paused.copy),
        pause=Mock(side_effect=lambda *partitions: paused.update(partitions)),  # pyrefly: ignore[implicit-any-lambda]
    )
    mock_consumer.return_value = consumer
    server = KafkaServer("localhost:9092")
    server._producer = MagicMock()
    subscriber = await server.subscribe(
        intake=callback_intake({"jobs": AsyncMock()}, Concurrency(messages=1)),
    )
    try:
        async with asyncio.timeout(1):
            await first_poll.wait()
            await subscriber.pause()
            finish_poll.set()
            await paused_poll.wait()
    finally:
        await subscriber.close()


@pytest.mark.parametrize(
    ("configured", "outstanding", "expected"),
    [
        pytest.param(
            {"a": Concurrency(messages=1)},
            {"a": 1},
            1000,
            id="unlimited_topic_still_open",
        ),
        pytest.param(
            {"a": Concurrency(messages=1), "b": Concurrency(messages=3)},
            {"a": 1, "b": 1},
            2,
            id="tightest_open_topic",
        ),
        pytest.param(
            {"a": Concurrency(messages=1), "b": Concurrency(messages=1)},
            {"a": 1, "b": 1},
            1,
            id="every_topic_full",
        ),
    ],
)
async def test_kafka_poll_size_follows_open_topics(
    configured: dict[str, Concurrency],
    outstanding: dict[str, int],
    expected: int,
) -> None:
    intake = callback_intake({"a": AsyncMock(), "b": AsyncMock()}, Concurrency(), configured)
    for topic, count in outstanding.items():
        for _ in range(count):
            intake.charge(topic, 0)
    subscriber = KafkaSubscriber(MagicMock(), MagicMock(), intake)
    assert subscriber._fetch_size() == expected


async def test_kafka_start_without_channels_skips_subscription() -> None:
    async def getmany(**_: object) -> dict[TopicPartition, list[MagicMock]]:
        await asyncio.Future()
        return {}

    consumer = MagicMock(
        start=AsyncMock(),
        stop=AsyncMock(),
        getmany=AsyncMock(side_effect=getmany),
        assignment=Mock(return_value=set()),
        paused=Mock(return_value=set()),
    )
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))

    await subscriber.start()
    await subscriber.close()

    consumer.subscribe.assert_not_called()
    consumer.start.assert_awaited_once()


async def test_kafka_revoking_an_untracked_partition_is_a_noop() -> None:
    consumer = MagicMock(stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    tracked = TopicPartition("topic", 0)
    state = _PartitionDeliveryState(offsets={1: False})
    subscriber._partitions[tracked] = state

    subscriber.on_partitions_revoked({TopicPartition("topic", 1)})

    assert subscriber._partitions == {tracked: state}
    assert state.owned
    await subscriber.close()


async def test_kafka_failed_settlement_of_completed_offset_is_not_abandoned() -> None:
    consumer = MagicMock(stop=AsyncMock())
    subscriber = KafkaSubscriber(MagicMock(), consumer, callback_intake({}))
    tp = TopicPartition("topic", 0)
    state = _PartitionDeliveryState()
    subscriber._track_offsets(state, [10])
    record = MagicMock(topic="topic", partition=0, offset=10, value=b"job", headers=None)
    message = subscriber._make_message(record, tp, state)

    state.offsets[10] = True
    assert message._on_settlement_failed is not None
    message._on_settlement_failed()

    assert state.abandoned == set()
    await subscriber.close()


async def test_kafka_cancelled_settlement_has_no_error_to_retrieve() -> None:
    async def settle() -> None:
        await asyncio.Future()

    task = asyncio.create_task(settle())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    KafkaReceivedMessage._retrieve_settlement_error(task)


async def _kafka_wire_headers(message: MessageData) -> list[tuple[str, bytes]]:
    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock())
    server._producer = producer
    await server.publish(channel="topic", message=message)
    headers: list[tuple[str, bytes]] = producer.send_and_wait.await_args.kwargs["headers"]
    return headers


def _kafka_received(server: KafkaServer, headers: list[tuple[str, bytes]]) -> KafkaReceivedMessage:
    record = MagicMock(topic="topic", partition=0, offset=0, value=b"job", headers=headers)
    return KafkaReceivedMessage(server, record, AsyncMock(), is_owned=lambda: True)


async def test_kafka_publish_round_trips_reply_to_and_content_type() -> None:
    headers = await _kafka_wire_headers(
        MessageData(
            payload=b"job",
            headers={"x-trace": "1"},
            content_type="text/plain",
            reply_to="replies",
        ),
    )

    message = _kafka_received(KafkaServer("localhost:9092"), headers)

    assert (message.headers, message.content_type, message.reply_to) == (
        {"x-trace": "1"},
        "text/plain",
        "replies",
    )


async def test_kafka_reject_republish_keeps_reply_to_and_content_type() -> None:
    server = KafkaServer("localhost:9092")
    producer = MagicMock(send_and_wait=AsyncMock())
    server._producer = producer
    message = _kafka_received(
        server,
        [("x-trace", b"1"), ("content-type", b"text/plain"), ("reply-to", b"replies")],
    )

    await message.reject()

    republished = _kafka_received(server, producer.send_and_wait.await_args.kwargs["headers"])
    assert (republished.headers, republished.content_type, republished.reply_to) == (
        {"x-trace": "1"},
        "text/plain",
        "replies",
    )
