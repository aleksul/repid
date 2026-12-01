"""Locks tuned for critical sections that rarely suspend."""

from __future__ import annotations

import asyncio
from collections import deque
from types import TracebackType


class BargingLock:
    """A mutex that a running task may take while it is free, even if others wait.

    `asyncio.Lock` hands a released lock to its first waiter, which runs only on the
    next event-loop cycle; until then, every other task must queue behind it. When the
    critical section seldom suspends, that turns concurrent callers into a convoy that
    costs one loop cycle per acquisition. Here a free lock goes to whoever asks first.

    A woken waiter that finds the lock taken waits at the front of the queue, and the
    next release hands the lock straight to it, so a waiter cannot be outrun forever.
    """

    __slots__ = ("_locked", "_outrun", "_waiters")

    def __init__(self) -> None:
        self._locked = False
        # A waiter's future resolves to True when the lock is handed to it, or to
        # False when it is only woken to try for the free lock.
        self._waiters: deque[asyncio.Future[bool]] = deque()
        self._outrun: set[asyncio.Future[bool]] = set()

    def locked(self) -> bool:
        return self._locked

    async def acquire(self) -> None:
        if not self._locked:
            self._locked = True
            return
        loop = asyncio.get_running_loop()
        outrun = False
        while True:
            waiter: asyncio.Future[bool] = loop.create_future()
            if outrun:
                self._waiters.appendleft(waiter)
                self._outrun.add(waiter)
            else:
                self._waiters.append(waiter)
            try:
                handed = await waiter
            except BaseException:
                self._forget(waiter)
                if waiter.done() and not waiter.cancelled() and waiter.result():
                    # The lock was handed over, but this waiter will not hold it.
                    self.release()
                else:
                    # This waiter may have been the one due a wake-up: pass it on.
                    self._wake_next()
                raise
            self._forget(waiter)
            if handed:
                return
            if not self._locked:
                self._locked = True
                return
            outrun = True

    def release(self) -> None:
        if not self._locked:
            raise RuntimeError("Lock is not acquired")
        first = self._waiters[0] if self._waiters else None
        if first is not None and first in self._outrun and not first.done():
            # Keep the lock held and hand it over, so the outrun waiter cannot lose again.
            first.set_result(True)
            return
        self._locked = False
        self._wake_next()

    def _forget(self, waiter: asyncio.Future[bool]) -> None:
        self._waiters.remove(waiter)
        self._outrun.discard(waiter)

    def _wake_next(self) -> None:
        # A first waiter that is already done has a wake-up pending and retries when it runs.
        if not self._locked and self._waiters and not self._waiters[0].done():
            self._waiters[0].set_result(False)

    async def __aenter__(self) -> None:
        await self.acquire()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.release()
