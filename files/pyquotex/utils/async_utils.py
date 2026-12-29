"""Async utilities for improved performance with event-driven architecture."""

import asyncio
import inspect
import math
import time
import uuid
from collections import OrderedDict
from typing import Any, Callable, Dict, Optional

from ..global_value import AuthStatus
from . import json_utils  # used by FastJSONParser below


class AsyncEvent:
    """Event with data, timeout support and generation consumption.

    Semantics (changed for safety): each ``set()`` is delivered to
    *all* waiters already waiting, or -- if nobody is waiting -- to
    the first later waiter, and is then consumed. A subsequent
    ``wait()`` blocks for the next ``set()`` instead of returning the
    same stale payload forever. Previously ``auto_reset=True`` let
    the first waiter clear the underlying event and starve every
    other concurrent waiter, while ``auto_reset=False`` replayed
    stale results to every later waiter. ``auto_reset`` is accepted
    for backward compatibility; consumption now applies either way.
    """

    def __init__(self, auto_reset: bool = False):
        self.event = asyncio.Event()  # compat mirror of pending state
        self.auto_reset = auto_reset
        self.data: Optional[Any] = None
        self._has_fired = False
        self._pending = False
        self._waiters: list[asyncio.Future] = []

    @property
    def has_waiters(self) -> bool:
        return bool(self._waiters)

    async def wait(self, timeout: Optional[float] = None):
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("timeout must be finite and >= 0")
        if self._pending:
            data, self.data = self.data, None
            self._pending = False
            self.event.clear()
            return data
        fut = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(f"Event wait timeout after {timeout}s") from None
        finally:
            if fut in self._waiters:
                self._waiters.remove(fut)

    def set(self, data: Optional[Any] = None):
        """Deliver ``data`` to all current waiters, else stash as pending."""
        self._has_fired = True
        waiters, self._waiters = self._waiters, []
        live = [f for f in waiters if not f.done()]
        if live:
            self.data = None
            self._pending = False
            self.event.clear()
            for fut in live:
                fut.set_result(data)
        else:
            self.data = data
            self._pending = True
            self.event.set()

    def _reset_state(self):
        self.event.clear()
        self.data = None
        self._pending = False

    def reset(self):
        """Drop any pending (unconsumed) payload; waiters keep waiting."""
        self._has_fired = False
        self._reset_state()

    def is_set(self) -> bool:
        """True while an unconsumed payload is pending."""
        return self._pending


class EventRequest:
    """Request-scoped event for concurrent operations."""

    def __init__(self, request_id: Optional[str] = None):
        self.request_id = request_id or str(uuid.uuid4())
        self.event = AsyncEvent(auto_reset=False)
        self.data: Optional[Any] = None
        self._complete = False
        try:
            self.created_at = asyncio.get_running_loop().time()
        except RuntimeError:
            self.created_at = time.time()

    async def wait(self, timeout: Optional[float] = None) -> Any:
        return await self.event.wait(timeout=timeout)

    def set_data(self, data: Any):
        self.data = data
        self._complete = True
        self.event.set(data)

    def is_complete(self) -> bool:
        return self._complete


class EventRegistry:
    """Registry for managing multiple events by key.

    Bounded (``max_events``): unique keys such as
    ``candles_ready_<asset>_<index>`` / ``order_closed_<id>`` used to
    accumulate forever. Oldest idle events (no waiters, nothing
    pending) are evicted first; an event with waiters is never
    evicted out from under them.
    """

    def __init__(self, max_events: int = 512):
        if max_events < 1:
            raise ValueError("max_events must be >= 1")
        self._max_events = max_events
        self._events: "OrderedDict[str, AsyncEvent]" = OrderedDict()
        self._lock = asyncio.Lock()

    def _evict_locked(self) -> None:
        while len(self._events) > self._max_events:
            for key, event in list(self._events.items()):
                if not event.has_waiters and not event.is_set():
                    del self._events[key]
                    break
            else:
                break  # all busy; allow temporary overflow

    async def get_event(self, key: str, auto_reset: bool = False) -> AsyncEvent:
        async with self._lock:
            event = self._events.get(key)
            if event is None:
                event = AsyncEvent(auto_reset=auto_reset)
                self._events[key] = event
            else:
                self._events.move_to_end(key)
            self._evict_locked()
            return event

    async def set_event(self, key: str, data: Optional[Any] = None):
        event = await self.get_event(key)
        event.set(data)

    async def wait_event(self, key: str, timeout: Optional[float] = None):
        event = await self.get_event(key)
        return await event.wait(timeout=timeout)

    async def clear_event(self, key: str):
        """Drop pending payload; remove idle key so it cannot leak.

        If a waiter already holds the event, only the pending payload
        is cleared -- removing the key would strand that waiter on an
        event no producer will ever set again.
        """
        async with self._lock:
            event = self._events.get(key)
            if event is None:
                return
            event.reset()
            if not event.has_waiters:
                del self._events[key]

    def __len__(self) -> int:
        return len(self._events)


class FastJSONParser:
    """Fast JSON parsing with graceful fallback."""

    @staticmethod
    async def parse_async(data: bytes, skip_header: int = 0) -> Any:
        """Parse JSON data asynchronously, optionally skipping header bytes."""
        if skip_header < 0 or skip_header > len(data):
            raise ValueError("skip_header out of range")
        if skip_header > 0:
            data = data[skip_header:]

        # Offload to thread pool to avoid blocking
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, json_utils.loads, data)

    @staticmethod
    def parse_sync(data: bytes, skip_header: int = 0) -> Any:
        """Parse JSON data synchronously."""
        if skip_header < 0 or skip_header > len(data):
            raise ValueError("skip_header out of range")
        if skip_header > 0:
            data = data[skip_header:]
        return json_utils.loads(data)

    @staticmethod
    async def dumps_async(obj: Any) -> bytes:
        """Serialize object to JSON bytes asynchronously."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, json_utils.dumps, obj)

    @staticmethod
    def dumps_sync(obj: Any) -> bytes:
        """Serialize object to JSON bytes synchronously."""
        return json_utils.dumps(obj)


class AsyncTimeout:
    """Context manager for async operations with timeout."""

    def __init__(self, seconds: float, message: str = "Operation timeout"):
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("seconds must be positive and finite")
        self.seconds = seconds
        self.message = message
        self.task = None
        self._cancel_handle = None
        self._timed_out = False

    def _cancel_task(self):
        """Cancel the tracked task when the timeout expires."""
        self._timed_out = True
        if self.task is not None and not self.task.done():
            self.task.cancel()

    async def __aenter__(self):
        self.task = asyncio.current_task()
        loop = asyncio.get_running_loop()
        self._timed_out = False
        self._cancel_handle = loop.call_later(self.seconds, self._cancel_task)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._cancel_handle is not None:
            self._cancel_handle.cancel()
            self._cancel_handle = None

        if self._timed_out and exc_type is asyncio.CancelledError:
            raise TimeoutError(self.message)


async def wait_for_condition(
    condition_func: Callable[[], bool],
    timeout: float = 30.0,
    check_interval: float = 0.1,
        error_message: str = "Condition wait timeout",
) -> bool:
    """Wait for a condition to become true with timeout.

    Args:
        condition_func: Callable that returns bool
        timeout: Maximum wait time in seconds
        check_interval: Time between checks in seconds
        error_message: Error message if timeout occurs

    Returns:
        True if condition met

    Raises:
        TimeoutError: If condition not met within timeout
    """
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("timeout must be finite and >= 0")
    if not math.isfinite(check_interval) or check_interval <= 0:
        raise ValueError("check_interval must be positive and finite")
    start_time = asyncio.get_running_loop().time()

    while True:
        if condition_func():
            return True

        elapsed = asyncio.get_running_loop().time() - start_time
        if elapsed > timeout:
            raise TimeoutError(error_message)

        await asyncio.sleep(max(0.0, min(check_interval, timeout - elapsed)))


async def gather_with_limit(coros: list, limit: int = 10, return_exceptions: bool = False) -> list:
    """Run coroutines with concurrency limit.

    Args:
        coros: List of coroutines
        limit: Maximum concurrent tasks
        return_exceptions: If True, return exceptions instead of raising

    Returns:
        List of results
    """
    if limit < 1:
        raise ValueError("limit must be >= 1")
    semaphore = asyncio.Semaphore(limit)

    async def sem_coro(coro):
        async with semaphore:
            return await coro

    return await asyncio.gather(
        *[sem_coro(coro) for coro in coros], return_exceptions=return_exceptions
    )


class EventDispatcher:
    """O(1) event dispatcher for Quotex WebSocket messages."""

    def __init__(self, api: Any):
        self.api = api
        # Static routing map for common events
        self._routes: Dict[str, Callable[[Any], Any]] = {
            "s_authorization": self._on_auth,
            "authorization/reject": self._on_reject,
            "instruments/list": self._on_instruments,
            "quotes/stream": self.api._handle_candles_v2,
            "liveBalance": self._on_balance,
            "demoBalance": self._on_balance,
            "signals": self._on_signals,
            "pending": self._on_pending,
            "id": self._on_buy_confirmed,  # Special case for buy result
        }

    async def dispatch(self, event: str, data: Any):
        """Dispatch event to the appropriate handler."""
        # 1. Check static routes
        handler = self._routes.get(event)
        if handler:
            result = handler(data)
            if inspect.isawaitable(result):
                await result
            return

        # 2. Handle dynamic fulfillment (placeholders)
        if isinstance(data, dict) and data.get("_placeholder"):
            # These are definitions, handled by the dispatcher's registry logic in _on_message
            return

        # 3. Fallback to generic registry for waiting calls
        await self.api.event_registry.set_event(event, data)

    def _on_auth(self, data):
        self.api.state.auth_status = AuthStatus.AUTHENTICATED

    def _on_reject(self, data):
        self.api.state.auth_status = AuthStatus.FAILED

    def _on_instruments(self, data):
        self.api.state.started_listen_instruments = True

    def _on_balance(self, data):
        self.api.account_balance = data

    def _on_signals(self, data):
        # Basic signal mapping logic (can be expanded)
        self.api.signal_data = data

    def _on_pending(self, data):
        self.api.pending_successful = data
        self.api.pending_id = data.get("ticket") if isinstance(data, dict) else None

    async def _on_buy_confirmed(self, data):
        if isinstance(data, dict) and not data.get("ticket"):
            self.api.buy_successful = data
            self.api.buy_id = data.get("id")
            await self.api.event_registry.set_event("buy_confirmed", data)
