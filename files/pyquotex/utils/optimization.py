"""Optimized async event-driven utilities for Quotex API.

.. deprecated:: 1.2
    The main ``Quotex`` methods (``get_balance``, ``get_instruments``,
    ``get_candles``, ``buy``, ``sell_option``) are now themselves
    event-driven via :class:`~pyquotex._api._waits.SlotRegistry` /
    :class:`~pyquotex.utils.async_utils.EventRegistry`. The ``_optimized``
    variants in this mixin are kept for backward compatibility and either
    delegate to the real methods or fall back to their event-based path.
"""

import asyncio
import logging
import math
import time
import warnings
from typing import Any, Callable

from pyquotex.utils.async_utils import AsyncEvent

logger = logging.getLogger(__name__)


def _deprecated(replacement: str) -> None:
    warnings.warn(
        f"Use {replacement} instead — the _optimized variant is deprecated "
        "now that the main methods are event-driven.",
        DeprecationWarning,
        stacklevel=3,
    )


class OptimizedQuotexMixin:
    """Mixin providing optimized async methods for Quotex client.

    .. deprecated:: 1.2
        See module docstring.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize event registry for optimized waits."""
        super().__init__(*args, **kwargs)
        self._balance_event = AsyncEvent(auto_reset=True)
        self._instruments_event = AsyncEvent(auto_reset=True)
        self._candles_event = AsyncEvent(auto_reset=True)
        self._buy_result_event = AsyncEvent(auto_reset=True)
        self._sell_result_event = AsyncEvent(auto_reset=True)
        self._pending_result_event = AsyncEvent(auto_reset=True)
    
    async def get_balance_optimized(self, timeout: float = 30.0) -> float:
        """.. deprecated:: 1.2 -- delegates to get_balance().

        The old path returned a cached balance plus stale
        profit_in_operation, crashed on a null balance field, and
        otherwise waited on an event no producer ever signalled.
        """
        _deprecated("Quotex.get_balance()")
        get_balance = getattr(self, "get_balance", None)
        if callable(get_balance):
            return await get_balance(timeout=int(timeout))
        raise RuntimeError("Not connected to Quotex")

    def _signal_balance_received(self, balance: float) -> None:
        """Called by WebSocket handler when balance is received."""
        self._balance_event.set(balance)

    async def get_instruments_optimized(
            self, timeout: float = 30.0) -> list[Any]:
        """.. deprecated:: 1.2 -- delegates to get_instruments()."""
        _deprecated("Quotex.get_instruments()")
        get_instruments = getattr(self, "get_instruments", None)
        if callable(get_instruments):
            return await get_instruments(timeout=int(timeout))
        raise RuntimeError("Not connected to Quotex")

    def _signal_instruments_received(self, instruments: list[Any]) -> None:
        """Called by WebSocket handler when instruments are received."""
        self._instruments_event.set(instruments)
    
    async def get_candles_optimized(
        self, asset: str, size: int, timeout: float = 30.0
    ) -> list[Any]:
        """.. deprecated:: 1.2 -- delegates to get_candles().

        The old path returned whatever shared candles_data held,
        regardless of the requested asset/period (wrong-asset data).
        Fetches 200 candles of ``size`` seconds.
        """
        _deprecated("Quotex.get_candles()")
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            raise ValueError("size must be a positive int")
        get_candles = getattr(self, "get_candles", None)
        if callable(get_candles):
            result = await get_candles(
                asset, time.time(), size * 200, size, timeout=int(timeout))
            return result or []
        raise RuntimeError("Not connected to Quotex")

    def _signal_candles_received(self, candles: list[Any]) -> None:
        """Called by WebSocket handler when candles are received."""
        self._candles_event.set(candles)
    
    async def buy_optimized(
        self,
        asset: str,
        amount: float,
        direction: str,
        duration: int,
            timeout: float | None = None
    ) -> dict[str, Any]:
        """.. deprecated:: 1.2 — use :meth:`Quotex.buy` directly.

        Delegates to the real buy path, which is itself event-driven via
        :class:`~pyquotex._api._waits.SlotRegistry`.
        """
        _deprecated("Quotex.buy()")
        ok, data = await self.buy(  # type: ignore[attr-defined]
            amount, asset, direction, duration
        )
        return {"success": ok, "data": data}

    def _signal_buy_result(self, result: dict[str, Any]) -> None:
        """.. deprecated:: 1.2 — buy results are now fired via SlotRegistry."""
        self._buy_result_event.set(result)

    async def sell_option_optimized(
        self,
            options_ids: list[Any],
        timeout: float = 30.0
    ) -> dict[str, Any]:
        """.. deprecated:: 1.2 — use :meth:`Quotex.sell_option` directly.

        Delegates to the real sell path which now uses ``wait_until`` with
        a hard timeout (see :func:`pyquotex._api._waits.wait_until`).
        """
        _deprecated("Quotex.sell_option()")
        return await self.sell_option(  # type: ignore[attr-defined]
            options_ids, timeout=int(timeout)
        )

    def _signal_sell_result(self, result: dict[str, Any]) -> None:
        """.. deprecated:: 1.2 — sell results are now fired via SlotRegistry."""
        self._sell_result_event.set(result)


async def optimized_wait_for_data(
    get_data: Callable[[], Any],
    condition: Callable[[Any], bool],
    timeout: float = 30.0,
    check_interval: float = 0.1,
    error_message: str = "Data timeout"
) -> Any:
    """Generic optimized wait for data with condition.
    
    More efficient than raw polling loops.
    Can be used as a replacement for common polling patterns.
    
    Args:
        get_data: Callable that returns current data
        condition: Callable that checks if data is valid
        timeout: Maximum wait time in seconds
        check_interval: Time between checks in seconds
        error_message: Error message if timeout occurs
        
    Returns:
        The data that satisfied the condition
        
    Raises:
        TimeoutError: If condition not met within timeout
    """
    start_time = asyncio.get_running_loop().time()
    
    while True:
        data = get_data()
        if condition(data):
            return data
        
        elapsed = asyncio.get_running_loop().time() - start_time
        if elapsed > timeout:
            raise TimeoutError(error_message)
        
        await asyncio.sleep(max(0.0, min(check_interval, timeout - elapsed)))


async def batch_requests_with_timeout(
        requests: list[Any],
    timeout: float = 30.0,
    return_exceptions: bool = False
) -> list[Any]:
    """Execute multiple async requests with shared timeout.
    
    Args:
        requests: List of coroutines to execute
        timeout: Shared timeout for all requests
        return_exceptions: If True, return exceptions instead of raising
        
    Returns:
        List of results
    """
    try:
        return await asyncio.wait_for(
            asyncio.gather(*requests, return_exceptions=return_exceptions),
            timeout=timeout
        )
    except asyncio.TimeoutError:
        raise TimeoutError(f"Batch request timeout after {timeout}s")
