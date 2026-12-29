"""Event-driven wait primitives that replace asyncio.sleep polling.

A WaitableSlot is a typed one-shot (re-armable) signal: a consumer awaits
.wait(), and the producer (typically the WS message handler) calls .set(value).

wait_until() exists for cases where the desired state cannot be signaled
from the WS handler. It still uses short polling internally but enforces
a hard timeout.
"""

from __future__ import annotations

import asyncio
import random
from collections import OrderedDict
from typing import Callable, Generic, TypeVar

T = TypeVar("T")

DEFAULT_TIMEOUT: float = 10.0
# Keyed slots are created by producers as well as consumers; without a
# bound, every closed deal / candle asset leaked an entry for the life
# of the process when nobody ever consumed it.
_MAX_KEYED_SLOTS = 512


class WaitableSlot(Generic[T]):
    """Typed slot a consumer awaits and the producer fills via .set().

    Each waiter gets its own future resolved with the exact value that
    woke it. The previous Event+shared-value design could return None
    (clear() raced the wakeup) or a later producer's value (set(v2)
    raced it), which for buy_confirm meant confirming with another
    order's payload.
    """

    __slots__ = ("_value", "_is_set", "_waiters")

    def __init__(self) -> None:
        self._value: T | None = None
        self._is_set = False
        self._waiters: list[asyncio.Future[T]] = []

    def set(self, value: T) -> None:
        """Store the value and wake any awaiting consumers.

        Raises ValueError if value is None — use clear() to reset the slot.
        """
        if value is None:
            raise ValueError("WaitableSlot.set() does not accept None; use clear() to reset")
        self._value = value
        self._is_set = True
        waiters, self._waiters = self._waiters, []
        for fut in waiters:
            if not fut.done():
                fut.set_result(value)

    def clear(self) -> None:
        """Reset the slot so subsequent waits block again.

        Already-woken waiters keep the value they were woken with;
        clear() only affects future waits.
        """
        self._value = None
        self._is_set = False

    def is_set(self) -> bool:
        """Return True if the slot currently holds a value."""
        return self._is_set

    def peek(self) -> T | None:
        """Return the current value without waiting (None if unset)."""
        return self._value if self._is_set else None

    # NOTE: raises asyncio.TimeoutError on timeout. Phase 2 consumers wrap
    # this in pyquotex.exceptions.QuotexTimeoutError at their call sites so
    # the asyncio coupling stays internal to this module.
    async def wait(self, timeout: float = DEFAULT_TIMEOUT) -> T:
        """Block until set or raise asyncio.TimeoutError on timeout."""
        if self._is_set:
            return self._value  # type: ignore[return-value]
        fut: asyncio.Future[T] = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        try:
            return await asyncio.wait_for(asyncio.shield(fut), timeout=timeout)
        finally:
            # Timeout/cancel must not leak the waiter future; a later
            # set() would otherwise resolve a dead future forever held
            # in the list.
            try:
                self._waiters.remove(fut)
            except ValueError:
                pass
            if not fut.done():
                fut.cancel()


# NOTE: raises asyncio.TimeoutError on timeout. Consumers should wrap it
# in pyquotex.exceptions.QuotexTimeoutError at their call sites.
async def wait_until(
    predicate: Callable[[], bool],
    *,
    timeout: float = DEFAULT_TIMEOUT,
    poll_interval: float = 0.05,
) -> None:
    """Poll predicate() until truthy or raise asyncio.TimeoutError."""
    if predicate():
        return

    async def _loop() -> None:
        while not predicate():
            await asyncio.sleep(poll_interval)

    await asyncio.wait_for(_loop(), timeout=timeout)


async def backoff_sleep(
    attempt: int,
    *,
    base: float = 1.0,
    cap: float = 30.0,
    jitter: float = 0.1,
) -> None:
    """Sleep for an exponentially increasing duration with jitter.

    Used for retry loops where the previous attempt failed. `attempt` is
    zero-indexed (0, 1, 2, ...). Delay grows as base * 2**attempt, capped
    at `cap` seconds, with multiplicative jitter of ±jitter (0.1 = ±10%).
    """
    attempt = max(0, int(attempt))
    delay = min(cap, base * (2 ** min(attempt, 30)))
    delay = delay * (1.0 + random.uniform(-jitter, jitter))
    await asyncio.sleep(max(0.0, delay))


class SlotRegistry:
    """Container of named and keyed WaitableSlots used by QuotexAPI.

    Named slots are pre-created for one-off events (balance update, auth
    status change, etc.). Keyed slots are dynamic per-request waits keyed
    by request_id / operation_id; they are created lazily and released
    once the consumer has read the value. Keyed maps are LRU-bounded so
    producer-created slots nobody consumes cannot leak unboundedly.
    """

    def __init__(self) -> None:
        # Named slots
        self.balance: WaitableSlot[dict] = WaitableSlot()
        self.balance_update: WaitableSlot[dict] = WaitableSlot()
        self.candle_v2_ready: WaitableSlot[str] = WaitableSlot()
        self.historical_ready: WaitableSlot[str] = WaitableSlot()
        self.pending_confirm: WaitableSlot[dict] = WaitableSlot()
        self.buy_confirm: WaitableSlot[dict] = WaitableSlot()
        self.sold_option_confirm: WaitableSlot[dict] = WaitableSlot()
        self.training_balance_edit: WaitableSlot[dict] = WaitableSlot()
        self.auth_status: WaitableSlot[bool] = WaitableSlot()

        # Keyed slots (created on demand, LRU-bounded)
        self._order_confirm: OrderedDict[str, WaitableSlot[dict]] = OrderedDict()
        self._win_result: OrderedDict[str, WaitableSlot[dict]] = OrderedDict()
        self._candle_v2: OrderedDict[str, WaitableSlot[dict]] = OrderedDict()

    @staticmethod
    def _get_or_create(
        table: OrderedDict[str, WaitableSlot[dict]], key: str
    ) -> WaitableSlot[dict]:
        slot = table.get(key)
        if slot is not None:
            table.move_to_end(key)
            return slot
        slot = WaitableSlot()
        table[key] = slot
        while len(table) > _MAX_KEYED_SLOTS:
            # Evict oldest; prefer an already-set (consumable from
            # cache) or waiter-less slot over one someone awaits.
            victim = next(
                (k for k, s in table.items()
                 if k != key and not s._waiters),
                None,
            )
            if victim is None:
                break
            table.pop(victim, None)
        return slot

    def order_confirm(self, request_id: str) -> WaitableSlot[dict]:
        return self._get_or_create(self._order_confirm, str(request_id))

    def peek_order_confirm(self, request_id: str) -> WaitableSlot[dict] | None:
        """Existing slot only; producers use this to avoid creating leaks."""
        return self._order_confirm.get(str(request_id))

    def release_order_confirm(self, request_id: str) -> None:
        self._order_confirm.pop(str(request_id), None)

    def win_result(self, operation_id: str) -> WaitableSlot[dict]:
        return self._get_or_create(self._win_result, str(operation_id))

    def peek_win_result(self, operation_id: str) -> WaitableSlot[dict] | None:
        return self._win_result.get(str(operation_id))

    def release_win_result(self, operation_id: str) -> None:
        self._win_result.pop(str(operation_id), None)

    def candle_v2(self, asset: str) -> WaitableSlot[dict]:
        """Get or create a per-asset slot fired by the candle_v2_data handler."""
        return self._get_or_create(self._candle_v2, str(asset))

    def peek_candle_v2(self, asset: str) -> WaitableSlot[dict] | None:
        return self._candle_v2.get(str(asset))

    def release_candle_v2(self, asset: str) -> None:
        """Release the per-asset candle_v2 slot so a new wait creates a fresh one."""
        self._candle_v2.pop(str(asset), None)
