import asyncio
from contextlib import suppress
from unittest.mock import AsyncMock

import pytest

from repid.connections.pubsub.protocol.control_batcher import (
    PubsubControlBatcher,
    _AckBatch,
    _ModifyBatch,
    _Operation,
)


class _FakeProtocolClient:
    def __init__(self) -> None:
        self.acknowledge = AsyncMock()
        self.modify_ack_deadline = AsyncMock()


def _hold_batch_in_flight(batcher: PubsubControlBatcher) -> None:
    """Act as if a flushed batch were in flight, so new operations stay queued.

    With nothing in flight, an urgent operation flushes on the next loop cycle; while
    a batch is in flight, operations wait for it or for the flush interval.
    """
    batcher._in_flight = 1


@pytest.fixture
def client() -> _FakeProtocolClient:
    return _FakeProtocolClient()


async def test_timer_flushes_single_ack(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await batcher.add_ack("sub1", "ack1")

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1"])
    await batcher.stop()


async def test_timer_flushes_single_modify(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await batcher.add_modify_deadline("sub1", "ack1", 0)

    client.modify_ack_deadline.assert_awaited_once_with("sub1", ["ack1"], 0)
    await batcher.stop()


async def test_timer_groups_concurrent_acks_into_one_rpc(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await asyncio.gather(*[batcher.add_ack("sub1", f"ack{i}") for i in range(5)])

    client.acknowledge.assert_awaited_once_with(
        "sub1",
        ["ack0", "ack1", "ack2", "ack3", "ack4"],
    )
    await batcher.stop()


async def test_concurrent_acks_of_different_subscriptions_use_separate_rpcs(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await asyncio.gather(
        batcher.add_ack("sub1", "ack1"),
        batcher.add_ack("sub2", "ack2"),
    )

    assert client.acknowledge.call_count == 2
    client.acknowledge.assert_any_await("sub1", ["ack1"])
    client.acknowledge.assert_any_await("sub2", ["ack2"])
    await batcher.stop()


async def test_max_ack_ids_triggers_immediate_flush(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()

    await asyncio.gather(
        batcher.add_ack("sub1", "ack1"),
        batcher.add_ack("sub1", "ack2"),
    )

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1", "ack2"])
    await batcher.stop()


async def test_max_modify_ids_triggers_immediate_flush(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()

    await asyncio.gather(
        batcher.add_modify_deadline("sub1", "ack1", 60),
        batcher.add_modify_deadline("sub1", "ack2", 60),
    )

    client.modify_ack_deadline.assert_awaited_once_with("sub1", ["ack1", "ack2"], 60)
    await batcher.stop()


async def test_ack_batch_failure_propagates_to_all_awaiters(client: _FakeProtocolClient) -> None:
    client.acknowledge.side_effect = RuntimeError("nack failed")
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()

    with pytest.raises(RuntimeError, match="nack failed"):
        await asyncio.gather(
            batcher.add_ack("sub1", "ack1"),
            batcher.add_ack("sub1", "ack2"),
        )

    await batcher.stop()


async def test_modify_batch_failure_propagates_to_all_awaiters(client: _FakeProtocolClient) -> None:
    client.modify_ack_deadline.side_effect = RuntimeError("modify failed")
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()

    with pytest.raises(RuntimeError, match="modify failed"):
        await asyncio.gather(
            batcher.add_modify_deadline("sub1", "ack1", 0),
            batcher.add_modify_deadline("sub1", "ack2", 0),
        )

    await batcher.stop()


async def test_cancelling_caller_of_full_ack_batch_does_not_abandon_other_awaiters(
    client: _FakeProtocolClient,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def acknowledge(_subscription: str, _ack_ids: list[str]) -> None:
        started.set()
        await release.wait()

    client.acknowledge.side_effect = acknowledge
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()
    _hold_batch_in_flight(batcher)

    first = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
    await asyncio.sleep(0)
    final = asyncio.create_task(batcher.add_ack("sub1", "ack2"))

    await started.wait()
    final.cancel()
    with suppress(asyncio.CancelledError):
        await final

    release.set()
    await asyncio.wait_for(first, timeout=1)

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1", "ack2"])
    await batcher.stop()


@pytest.mark.parametrize("max_batch_ids", [1, 100])
async def test_stop_waits_for_blocked_batch(
    client: _FakeProtocolClient,
    max_batch_ids: int,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def acknowledge(_subscription: str, _ack_ids: list[str]) -> None:
        started.set()
        await release.wait()

    client.acknowledge.side_effect = acknowledge
    batcher = PubsubControlBatcher(client, flush_interval=0.001, max_batch_ids=max_batch_ids)
    await batcher.start()

    add_task = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
    await started.wait()
    stop_task = asyncio.create_task(batcher.stop())
    try:
        done, _ = await asyncio.wait({stop_task}, timeout=0.01)
        assert not done
        with pytest.raises(ConnectionError, match="stopped"):
            await batcher.add_ack("sub1", "late")
    finally:
        release.set()
        await asyncio.gather(stop_task, add_task)


async def test_slow_deadline_batch_does_not_block_later_renewal(
    client: _FakeProtocolClient,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def modify(_subscription: str, ids: list[str], _seconds: int) -> None:
        if ids == ["slow"]:
            started.set()
            await release.wait()

    client.modify_ack_deadline.side_effect = modify
    batcher = PubsubControlBatcher(client, flush_interval=0.001)
    await batcher.start()
    slow = asyncio.create_task(batcher.add_modify_deadline("sub1", "slow", 1))
    try:
        await asyncio.wait_for(started.wait(), 1)
        await asyncio.wait_for(batcher.add_modify_deadline("sub1", "renew", 60), 1)
        assert not slow.done()
    finally:
        release.set()
        await asyncio.gather(slow, batcher.stop())


@pytest.mark.parametrize("error", [RuntimeError("RPC failed"), asyncio.CancelledError()])
async def test_abandoned_immediate_future_consumes_rpc_failure(
    client: _FakeProtocolClient,
    error: BaseException,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    loop = asyncio.get_running_loop()
    unhandled: list[dict[str, object]] = []
    previous_handler = loop.get_exception_handler()

    def record_unhandled(_loop: asyncio.AbstractEventLoop, context: dict[str, object]) -> None:
        unhandled.append(context)

    async def acknowledge(_subscription: str, _ack_ids: list[str]) -> None:
        started.set()
        await release.wait()
        raise error

    client.acknowledge.side_effect = acknowledge
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=1)
    await batcher.start()
    loop.set_exception_handler(record_unhandled)
    try:
        task = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        release.set()
        await batcher.stop()
        await asyncio.sleep(0)
        assert not unhandled
    finally:
        loop.set_exception_handler(previous_handler)


async def test_cancelling_caller_of_full_modify_batch_does_not_abandon_other_awaiters(
    client: _FakeProtocolClient,
) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def modify(
        _subscription: str,
        _ack_ids: list[str],
        _seconds: int,
    ) -> None:
        started.set()
        await release.wait()

    client.modify_ack_deadline.side_effect = modify
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=2)
    await batcher.start()
    _hold_batch_in_flight(batcher)

    first = asyncio.create_task(batcher.add_modify_deadline("sub1", "ack1", 60))
    await asyncio.sleep(0)
    final = asyncio.create_task(batcher.add_modify_deadline("sub1", "ack2", 60))

    await started.wait()
    final.cancel()
    with suppress(asyncio.CancelledError):
        await final

    release.set()
    await asyncio.wait_for(first, timeout=1)

    client.modify_ack_deadline.assert_awaited_once_with("sub1", ["ack1", "ack2"], 60)
    await batcher.stop()


async def test_concurrent_modifies_with_different_seconds_use_separate_rpcs(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await asyncio.gather(
        batcher.add_modify_deadline("sub1", "ack1", 0),
        batcher.add_modify_deadline("sub1", "ack2", 1),
    )

    assert client.modify_ack_deadline.call_count == 2
    client.modify_ack_deadline.assert_any_await("sub1", ["ack1"], 0)
    client.modify_ack_deadline.assert_any_await("sub1", ["ack2"], 1)
    await batcher.stop()


async def test_concurrent_modifies_with_same_seconds_are_batched_together(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()

    await asyncio.gather(
        batcher.add_modify_deadline("sub1", "ack1", 0),
        batcher.add_modify_deadline("sub1", "ack2", 0),
    )

    client.modify_ack_deadline.assert_awaited_once_with("sub1", ["ack1", "ack2"], 0)
    await batcher.stop()


async def test_stop_flushes_pending_acks(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=100)
    await batcher.start()

    task = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
    await asyncio.sleep(0)

    await batcher.stop()

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1"])
    await task


async def test_stop_is_idempotent(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=10, max_batch_ids=100)
    await batcher.start()
    await batcher.stop()
    await batcher.stop()


async def test_ack_execute_cancelled_error_resolves_all_futures(
    client: _FakeProtocolClient,
) -> None:
    client.acknowledge.side_effect = asyncio.CancelledError()
    batcher = PubsubControlBatcher(client)
    batch = _AckBatch()
    future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    batch.operations.append(_Operation("ack1", future))

    with pytest.raises(asyncio.CancelledError):
        await batcher._execute_ack_batch("sub1", batch)

    with pytest.raises(asyncio.CancelledError):
        await future


async def test_modify_execute_cancelled_error_resolves_all_futures(
    client: _FakeProtocolClient,
) -> None:
    client.modify_ack_deadline.side_effect = asyncio.CancelledError()
    batcher = PubsubControlBatcher(client)
    batch = _ModifyBatch(60)
    future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    batch.operations.append(_Operation("ack1", future))

    with pytest.raises(asyncio.CancelledError):
        await batcher._execute_modify_batch("sub1", batch)

    with pytest.raises(asyncio.CancelledError):
        await future


async def test_add_after_stop_fails_immediately(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.01, max_batch_ids=100)
    await batcher.start()
    await batcher.stop()

    with pytest.raises(ConnectionError, match="stopped"):
        await batcher.add_ack("sub1", "ack1")
    with pytest.raises(ConnectionError, match="stopped"):
        await batcher.add_modify_deadline("sub1", "ack1", 60)


async def test_relay_cancels_outer_when_operation_future_already_cancelled(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client)
    loop = asyncio.get_running_loop()
    future: asyncio.Future[None] = loop.create_future()
    future.cancel()
    operation = _Operation("ack1", future)

    task = asyncio.create_task(batcher._await_operation(operation))

    # On Python 3.10 the task's CancelledError-subclass outcome is reported as
    # a plain CancelledError to the awaiting side.
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_cancelling_caller_withdraws_pending_modify_operation(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100, max_batch_ids=100)
    await batcher.start()
    _hold_batch_in_flight(batcher)

    task = asyncio.create_task(batcher.add_modify_deadline("sub1", "ack1", 60))
    await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    client.modify_ack_deadline.assert_not_awaited()
    await batcher.stop()


async def test_cancelling_low_level_ack_withdraws_unflushed_operation(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()
    _hold_batch_in_flight(batcher)
    ack = asyncio.create_task(batcher.add_ack("sub1", "cancelled"))
    await asyncio.sleep(0)
    ack.cancel()
    with pytest.raises(asyncio.CancelledError):
        await ack

    await batcher.stop()
    client.acknowledge.assert_not_awaited()


async def test_cancel_colliding_with_batch_failure_consumes_batch_error(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client)
    loop = asyncio.get_running_loop()
    unhandled: list[dict[str, object]] = []
    previous_handler = loop.get_exception_handler()

    def record_unhandled(_loop: asyncio.AbstractEventLoop, context: dict[str, object]) -> None:
        unhandled.append(context)

    future: asyncio.Future[None] = loop.create_future()
    operation = _Operation("ack1", future)

    task = asyncio.create_task(batcher._await_operation(operation))
    await asyncio.sleep(0)

    # The batch fails, and the caller is cancelled before it gets to process
    # the failure: the failure must be consumed, not reported as unhandled.
    future.set_exception(RuntimeError("rpc failed"))
    await asyncio.sleep(0)
    task.cancel()

    loop.set_exception_handler(record_unhandled)
    try:
        with pytest.raises(asyncio.CancelledError):
            await task
        await batcher.stop()
        await asyncio.sleep(0)
        assert not unhandled
    finally:
        loop.set_exception_handler(previous_handler)


@pytest.mark.parametrize("operation", ["ack", "modify"])
async def test_cancelling_caller_withdraws_only_its_operation_from_a_later_batch(
    client: _FakeProtocolClient,
    operation: str,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100, max_batch_ids=100)
    await batcher.start()
    _hold_batch_in_flight(batcher)

    def add(subscription: str, ack_id: str) -> asyncio.Task[None]:
        if operation == "ack":
            return asyncio.create_task(batcher.add_ack(subscription, ack_id))
        return asyncio.create_task(batcher.add_modify_deadline(subscription, ack_id, 60))

    # The cancelled operation sits behind another subscription's batch and keeps a sibling.
    other = add("sub1", "other")
    kept = add("sub2", "kept")
    cancelled = add("sub2", "cancelled")
    await asyncio.sleep(0)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled

    await batcher.stop()
    await asyncio.gather(other, kept)
    if operation == "ack":
        client.acknowledge.assert_any_await("sub2", ["kept"])
    else:
        client.modify_ack_deadline.assert_any_await("sub2", ["kept"], 60)


@pytest.mark.parametrize("operation", ["ack", "modify"])
@pytest.mark.parametrize("outcome", ["success", "failure", "cancelled"])
async def test_executing_batch_leaves_already_resolved_operations_untouched(
    client: _FakeProtocolClient,
    operation: str,
    outcome: str,
) -> None:
    rpc = client.acknowledge if operation == "ack" else client.modify_ack_deadline
    if outcome == "failure":
        rpc.side_effect = ConnectionError("rpc failed")
    elif outcome == "cancelled":
        rpc.side_effect = asyncio.CancelledError()
    batcher = PubsubControlBatcher(client)
    batch = _AckBatch() if operation == "ack" else _ModifyBatch(60)
    loop = asyncio.get_running_loop()
    resolved: asyncio.Future[None] = loop.create_future()
    resolved.set_result(None)
    pending: asyncio.Future[None] = loop.create_future()
    batch.operations.extend([_Operation("resolved", resolved), _Operation("pending", pending)])

    execute = (
        batcher._execute_ack_batch("sub1", batch)  # pyrefly: ignore[bad-argument-type]
        if operation == "ack"
        else batcher._execute_modify_batch("sub1", batch)  # pyrefly: ignore[bad-argument-type]
    )
    with suppress(asyncio.CancelledError):
        await execute

    assert resolved.result() is None
    assert pending.done()
    if not pending.cancelled():
        pending.exception()


async def test_lone_urgent_ack_flushes_without_waiting_for_the_interval(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()

    await asyncio.wait_for(batcher.add_ack("sub1", "ack1", urgent=True), 1)

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1"])
    # An idle batcher keeps no timer armed.
    assert batcher._flush_timer is None
    await batcher.stop()


async def test_operations_queued_behind_an_in_flight_batch_flush_together(
    client: _FakeProtocolClient,
) -> None:
    release = asyncio.Event()
    calls: list[list[str]] = []

    async def acknowledge(_subscription: str, ack_ids: list[str]) -> None:
        calls.append(list(ack_ids))
        if len(calls) == 1:
            await release.wait()

    client.acknowledge.side_effect = acknowledge
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()

    first = asyncio.create_task(batcher.add_ack("sub1", "ack1", urgent=True))
    while not calls:
        await asyncio.sleep(0)
    queued = [asyncio.create_task(batcher.add_ack("sub1", f"ack{i}", urgent=True)) for i in (2, 3)]
    await asyncio.sleep(0)
    assert calls == [["ack1"]]

    release.set()
    await asyncio.wait_for(asyncio.gather(first, *queued), 1)

    assert calls == [["ack1"], ["ack2", "ack3"]]
    await batcher.stop()


async def test_slow_in_flight_batch_does_not_hold_back_later_operations(
    client: _FakeProtocolClient,
) -> None:
    release = asyncio.Event()

    async def acknowledge(_subscription: str, _ack_ids: list[str]) -> None:
        await release.wait()

    client.acknowledge.side_effect = acknowledge
    batcher = PubsubControlBatcher(client, flush_interval=0.01)
    await batcher.start()
    stuck = asyncio.create_task(batcher.add_ack("sub1", "ack1", urgent=True))
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    # A lease renewal still goes out within the flush interval.
    await asyncio.wait_for(batcher.add_modify_deadline("sub1", "ack2", 30), 1)
    client.modify_ack_deadline.assert_awaited_once_with("sub1", ["ack2"], 30)

    release.set()
    await stuck
    await batcher.stop()


async def test_flush_requested_twice_before_it_runs_sends_one_rpc(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()
    _hold_batch_in_flight(batcher)
    ack = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
    await asyncio.sleep(0)

    # The flush interval passing and an in-flight batch finishing can both ask for a flush.
    batcher._schedule_flush()
    batcher._schedule_flush()
    await asyncio.wait_for(ack, 1)

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1"])
    await batcher.stop()


async def test_ack_that_is_not_urgent_waits_for_the_interval(
    client: _FakeProtocolClient,
) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=0.05)
    await batcher.start()

    ack = asyncio.create_task(batcher.add_ack("sub1", "ack1"))
    await asyncio.sleep(0.01)
    # Without flow control nothing waits on acks, so they collect into bigger batches.
    client.acknowledge.assert_not_awaited()
    others = [asyncio.create_task(batcher.add_ack("sub1", f"ack{i}")) for i in (2, 3)]

    await asyncio.wait_for(asyncio.gather(ack, *others), 1)

    client.acknowledge.assert_awaited_once_with("sub1", ["ack1", "ack2", "ack3"])
    await batcher.stop()


async def test_urgent_modify_flushes_at_once_and_after_in_flight_batches(
    client: _FakeProtocolClient,
) -> None:
    release = asyncio.Event()
    calls: list[tuple[list[str], int]] = []

    async def modify(_subscription: str, ack_ids: list[str], seconds: int) -> None:
        calls.append((list(ack_ids), seconds))
        if len(calls) == 1:
            await release.wait()

    client.modify_ack_deadline.side_effect = modify
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()

    nack = asyncio.create_task(batcher.add_modify_deadline("sub1", "a", 0, urgent=True))
    while not calls:
        await asyncio.sleep(0)
    queued = asyncio.create_task(batcher.add_modify_deadline("sub1", "b", 0, urgent=True))
    await asyncio.sleep(0)
    release.set()
    await asyncio.wait_for(asyncio.gather(nack, queued), 1)

    assert calls == [(["a"], 0), (["b"], 0)]
    await batcher.stop()


async def test_urgent_acks_of_one_loop_cycle_share_an_rpc(client: _FakeProtocolClient) -> None:
    batcher = PubsubControlBatcher(client, flush_interval=100)
    await batcher.start()

    await asyncio.wait_for(
        asyncio.gather(*(batcher.add_ack("sub1", f"ack{i}", urgent=True) for i in range(3))),
        1,
    )

    client.acknowledge.assert_awaited_once_with("sub1", ["ack0", "ack1", "ack2"])
    await batcher.stop()
