from __future__ import annotations

import asyncio

import pytest

from repid.connections.amqp.protocol._locks import BargingLock


async def test_barging_lock_is_free_until_acquired() -> None:
    lock = BargingLock()
    assert not lock.locked()

    async with lock:
        assert lock.locked()

    assert not lock.locked()


async def test_barging_lock_release_without_acquire_raises() -> None:
    with pytest.raises(RuntimeError, match="Lock is not acquired"):
        BargingLock().release()


async def test_barging_lock_serializes_holders() -> None:
    lock = BargingLock()
    order: list[str] = []
    await lock.acquire()

    async def hold(name: str) -> None:
        async with lock:
            order.append(f"{name}:in")
            await asyncio.sleep(0)
            order.append(f"{name}:out")

    tasks = [asyncio.create_task(hold(name)) for name in ("a", "b")]
    await asyncio.sleep(0)
    assert order == []

    lock.release()
    await asyncio.gather(*tasks)

    assert order == ["a:in", "a:out", "b:in", "b:out"]


async def test_barging_lock_goes_to_a_running_task_while_a_waiter_wakes() -> None:
    lock = BargingLock()
    await lock.acquire()
    waiter = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)

    lock.release()
    # The woken waiter has not run yet, so the free lock goes to whoever asks first.
    await lock.acquire()
    assert lock.locked()
    assert not waiter.done()

    lock.release()
    await waiter
    assert lock.locked()
    lock.release()


async def test_barging_lock_requeues_an_outrun_waiter_first() -> None:
    lock = BargingLock()
    await lock.acquire()
    order: list[str] = []

    async def take(name: str) -> None:
        await lock.acquire()
        order.append(name)
        lock.release()

    first = asyncio.create_task(take("first"))
    await asyncio.sleep(0)
    second = asyncio.create_task(take("second"))
    await asyncio.sleep(0)

    lock.release()
    # Outrun the woken first waiter, which must then wait ahead of the second.
    await lock.acquire()
    await asyncio.sleep(0)
    lock.release()
    await asyncio.gather(first, second)

    assert order == ["first", "second"]


async def test_barging_lock_canceled_waiter_leaves_the_queue() -> None:
    lock = BargingLock()
    await lock.acquire()
    canceled = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)

    canceled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await canceled

    lock.release()
    await asyncio.wait_for(lock.acquire(), 1)
    lock.release()


async def test_barging_lock_woken_then_canceled_waiter_passes_the_wake_up_on() -> None:
    lock = BargingLock()
    await lock.acquire()
    woken = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)
    next_waiter = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)

    lock.release()
    # Cancel the first waiter after its wake-up, before it takes the lock.
    woken.cancel()
    with pytest.raises(asyncio.CancelledError):
        await woken

    await asyncio.wait_for(next_waiter, 1)
    assert lock.locked()
    lock.release()


async def test_barging_lock_hands_over_to_a_waiter_outrun_once() -> None:
    lock = BargingLock()
    await lock.acquire()
    waiter = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)

    # The woken waiter is outrun by a running task...
    lock.release()
    await lock.acquire()
    await asyncio.sleep(0)
    assert not waiter.done()

    # ...so the next release hands the lock to it, and a newcomer cannot take it.
    lock.release()
    assert lock.locked()
    newcomer = asyncio.create_task(lock.acquire())
    await waiter
    assert not newcomer.done()

    lock.release()
    await newcomer
    lock.release()


async def test_barging_lock_canceled_after_handover_passes_the_lock_on() -> None:
    lock = BargingLock()
    await lock.acquire()
    handed = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)
    lock.release()
    await lock.acquire()  # outrun the woken waiter
    await asyncio.sleep(0)
    next_waiter = asyncio.create_task(lock.acquire())
    await asyncio.sleep(0)

    lock.release()  # hands the lock to the outrun waiter
    handed.cancel()
    with pytest.raises(asyncio.CancelledError):
        await handed

    await asyncio.wait_for(next_waiter, 1)
    assert lock.locked()
    lock.release()
    assert not lock.locked()
