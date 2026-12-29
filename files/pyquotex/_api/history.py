"""History/candle-related methods extracted from Quotex.

This mixin is composed into Quotex via multiple inheritance. It uses
self.api, self.codes_asset, etc. — all set up in Quotex.__init__ inside
pyquotex/stable_api.py.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from typing import Any, Callable

from pyquotex._api._constants import DEFAULT_TIMEOUT, next_request_index
from pyquotex.utils import json_utils as json
from pyquotex.utils.cache import TTLCache
from pyquotex.utils.processor import (
    calculate_candles,
    merge_candles,
    process_candles_v2,
)

# Per-process cache of recent get_candles() responses. Keyed by
# (asset, period, offset, candle_bucket). TTL stays well under the candle
# period so live data is never served stale. Off by default; opt in by
# passing use_cache=True.
_CANDLE_CACHE: TTLCache[tuple[str, int, int, int], list[dict[str, Any]]] = TTLCache(
    maxsize=128, ttl=10.0
)

logger = logging.getLogger(__name__)


class HistoryMixin:
    """Methods related to candle data, historical queries, and trade history."""

    def _candles_lock(self, asset: str) -> asyncio.Lock:
        locks = getattr(self, "_get_candles_locks", None)
        if locks is None:
            locks = self._get_candles_locks = {}
        lock = locks.get(asset)
        if lock is None:
            lock = locks[asset] = asyncio.Lock()
        return lock

    async def get_candles(
            self,
            asset: str,
            end_from_time: float | None,
            offset: int,
            period: int,
            progressive: bool = False,
            timeout: int = DEFAULT_TIMEOUT,
            use_cache: bool = False,
    ) -> list[dict[str, Any]] | None:
        """Retrieve candles for a specific asset.

        Concurrent calls for the same asset are serialized: the
        broker response event is keyed by asset only, so parallel
        same-asset requests (different period/offset) used to steal
        each other's payloads. Cached results are copied in and out
        so caller mutation cannot poison the cache (and vice versa).
        """
        if self.api is None:
            return None
        if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
            raise ValueError("period must be a positive int")
        if not isinstance(offset, int) or isinstance(offset, bool) or offset <= 0:
            raise ValueError("offset must be a positive int")
        if end_from_time is None:
            end_from_time = time.time()
        if not math.isfinite(end_from_time):
            raise ValueError("end_from_time must be finite")

        cache_key: tuple[str, int, int, int] | None = None
        if use_cache and not progressive:
            bucket = int(end_from_time // period)
            cache_key = (asset, period, offset, bucket)
            cached = _CANDLE_CACHE.get(cache_key)
            if cached is not None:
                return [dict(c) for c in cached]

        async with self._candles_lock(asset):
            index = next_request_index()
            await self.api.event_registry.clear_event(f"candles_ready_{asset}")
            await self.start_candles_stream(asset, period)
            await self.api.get_candles(asset, index, end_from_time, offset, period)
            try:
                history_data = await self.api.event_registry.wait_event(
                    f"candles_ready_{asset}", timeout=timeout)
            except TimeoutError:
                logger.error("Timeout waiting for candles for %s after %ds",
                             asset, timeout)
                return None
            candles = self.prepare_candles(asset, period, history_data)
            if progressive:
                hist = self.api.historical_candles
                return dict(hist.get("data", {})) if isinstance(hist, dict) else {}
            if cache_key is not None and candles:
                _CANDLE_CACHE.set(
                    cache_key, [dict(c) for c in candles],
                    ttl=min(_CANDLE_CACHE.ttl, period))
            return candles

    async def _fetch_historical_batch(
            self, asset: str, fetch_time: int, offset: int, period: int, index: int, timeout: int
    ) -> dict[str, Any] | None:
        """Low-level batch fetcher for a specific time point and index."""
        if self.api is None:
            return None

        payload = {
            "asset": asset,
            "index": index,
            "time": fetch_time,
            "offset": offset,
            "period": period,
        }
        ws_msg = f'42["history/load",{json.dumps_str(payload)}]'

        # Clear specific event to ensure fresh wait
        event_name = f"candles_ready_{asset}_{index}"
        await self.api.event_registry.clear_event(event_name)

        await self.api.send_websocket_request(ws_msg)

        try:
            return await self.api.event_registry.wait_event(event_name, timeout=timeout)
        except TimeoutError:
            logger.warning("Batch fetch timeout at %d (index %d) for %s", fetch_time, index, asset)
            return None

    def _parse_historical_candles(self, raw_data: dict[str, Any]) -> list[dict[str, Any]]:
        """Standardizes raw candle data into a uniform list of dicts."""
        if not isinstance(raw_data, dict):
            return []
        raw_candles = raw_data.get("data") or raw_data.get("candles") or []
        if not isinstance(raw_candles, list):
            return []
        parsed: dict[int, dict[str, Any]] = {}
        for c in raw_candles:
            try:
                if isinstance(c, (list, tuple)) and len(c) >= 5:
                    vals = [float(v) for v in c[:5]]
                    if not all(math.isfinite(v) for v in vals):
                        continue
                    t, o, cl, h, low = vals
                elif isinstance(c, dict) and "time" in c:
                    o = float(c["open"]); cl = float(c["close"])
                    t = float(c["time"])
                    h = float(c.get("high", c.get("max", max(o, cl))))
                    low = float(c.get("low", c.get("min", min(o, cl))))
                    if not all(math.isfinite(v) for v in (t, o, cl, h, low)):
                        continue
                else:
                    continue
            except (KeyError, TypeError, ValueError):
                continue
            parsed[int(t)] = {"time": int(t), "open": o, "close": cl,
                              "high": h, "low": low}
        return [parsed[t] for t in sorted(parsed)]

    # https://t.me/pyquotex/1/16064
    # https://github.com/usmanch96/quotex-historical-data
    async def get_historical_candles(
            self,
            asset: str,
            amount_of_seconds: int,
            period: int,
            timeout: int = DEFAULT_TIMEOUT,
            max_workers: int = 5,
            progress_callback: Callable[[int, int, int, str], None] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Retrieves extensive historical candle data using a hybrid parallel-sequential approach.
        Divides the total time range into blocks assigned to parallel workers.
        Each worker fetches its block sequentially to ensure no gaps.
        """
        if not isinstance(amount_of_seconds, int) or amount_of_seconds <= 0:
            raise ValueError("amount_of_seconds must be a positive int")
        if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
            raise ValueError("period must be a positive int")
        if not isinstance(max_workers, int) or max_workers < 1:
            raise ValueError("max_workers must be an int >= 1")
        max_workers = min(max_workers, 20)
        all_candles: dict[int, dict[str, Any]] = {}
        current_time = int(time.time())
        target_start_time = current_time - amount_of_seconds
        chunk_seconds = period * 200  # Request size per batch
        semaphore = asyncio.Semaphore(max_workers)

        async def worker(start_t: int, end_t: int, worker_id: int) -> list[dict[str, Any]]:
            worker_candles = {}
            worker_label = f"Worker-{worker_id}"
            async with semaphore:
                oldest_t = start_t
                while oldest_t > end_t:
                    # Use a monotonically-increasing counter so that parallel
                    # workers and back-to-back iterations within the same worker
                    # never produce the same index — prevents event-registry
                    # key collisions where one worker steals another's response.
                    index = next_request_index()

                    batch_data = await self._fetch_historical_batch(
                        asset, oldest_t, chunk_seconds, period, index, timeout
                    )

                    if not batch_data:
                        # Gap or error, jump back to try continuing
                        oldest_t -= chunk_seconds
                        continue

                    new_batch = self._parse_historical_candles(batch_data)
                    if not new_batch:
                        oldest_t -= chunk_seconds
                        continue

                    # Process and find new boundary
                    batch_times = []
                    for c in new_batch:
                        ts = c["time"]
                        if ts >= end_t and ts <= start_t:
                            worker_candles[ts] = c
                            batch_times.append(ts)

                    if not batch_times:
                        oldest_t -= chunk_seconds
                        continue

                    batch_times.sort()
                    new_oldest = batch_times[0]

                    if progress_callback:
                        try:
                            progress_callback(
                                start_t - new_oldest, start_t - end_t,
                                len(worker_candles), worker_label)
                        except Exception:
                            logger.debug("progress_callback raised", exc_info=True)

                    if new_oldest >= oldest_t:
                        # No progress: step one period, not a whole
                        # chunk (which skipped an unfetched interval).
                        oldest_t -= period
                    else:
                        oldest_t = new_oldest

                    # Small throttle
                    await asyncio.sleep(0.1)

            return list(worker_candles.values())

        await self.start_candles_stream(asset, period)

        # Exact partition of [target, current]: integer division
        # previously dropped the oldest remainder (and everything
        # when amount < max_workers).
        tasks = []
        for i in range(max_workers):
            s = current_time - (amount_of_seconds * i // max_workers)
            e = current_time - (amount_of_seconds * (i + 1) // max_workers)
            if s > e:
                tasks.append(worker(s, e, i))

        results = await asyncio.gather(*tasks, return_exceptions=True)
        batches = []
        for result in results:
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                logger.warning("Historical worker failed: %s", result)
            else:
                batches.append(result)
        results = batches

        # Merge results and deduplicate
        for batch in results:
            for c in batch:
                all_candles[c["time"]] = c

        return sorted(all_candles.values(), key=lambda x: x["time"])

    async def get_candles_deep(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        """Deprecated alias for get_historical_candles."""
        logger.warning("get_candles_deep is deprecated, use get_historical_candles instead.")
        return await self.get_historical_candles(*args, **kwargs)

    async def get_history_line(
            self, asset: str, end_from_time: float, offset: int, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[str, Any] | None:
        """Retrieves historical price line data for an asset."""
        if self.api is None:
            return None

        index = next_request_index()
        self.api.current_asset = asset
        # Reset to None (not {}) so the poll loop below can detect arrival.
        # An empty dict is a valid response; None is the sentinel for
        # "not yet received".
        self.api.historical_candles = None
        await self.start_candles_stream(asset)
        await self.api.get_history_line(
            self.codes_asset.get(asset, asset), index, end_from_time, offset)
        # TODO(refactor/architecture Phase 2.7): polling here cannot be migrated
        # to SlotRegistry until we identify the WS event that should populate
        # self.api.historical_candles. No producer exists in
        # pyquotex/api.py:_on_message, so this method currently only exits via
        # the timeout branch below. Same situation as edit_practice_balance
        # and sell_option — investigate WS traffic when calling get_history_line
        # to find the correct producer event.
        start_time = time.time()
        while await self.check_connect() and self.api.historical_candles is None:
            if time.time() - start_time > timeout:
                logger.error("Timeout waiting for history line data for %s.", asset)
                return None
            await asyncio.sleep(0.2)
        return self.api.historical_candles

    async def get_candle_v2(
            self, asset: str, period: int, timeout: int = DEFAULT_TIMEOUT
    ) -> list[dict[str, Any]] | None:
        """Retrieves candles using the v2 API path."""
        if self.api is None:
            return None

        # Reset the slot AND the data dict — both serve as sentinels.
        if not isinstance(getattr(self.api, "candle_v2_data", None), dict):
            self.api.candle_v2_data = {}
        self.api.candle_v2_data[asset] = None
        self.api.slots.release_candle_v2(asset)
        await self.start_candles_stream(asset, period)
        try:
            await self.api.slots.candle_v2(asset).wait(timeout=timeout)
        except asyncio.TimeoutError:
            logger.error("Timeout waiting for get_candle_v2 data for %s.", asset)
            return None
        candles = self.prepare_candles(asset, period)
        return candles

    def prepare_candles(
            self, asset: str, period: int, history: list[Any] | None = None
    ) -> list[dict[str, Any]]:
        """Prepare candles data for a specified asset."""
        if self.api is None:
            return []

        # Use provided history if available (from event response),
        # otherwise fallback to shared state
        history_data = history if history is not None else self.api.candles.candles_data
        candles_data = calculate_candles(history_data, period)
        candles_v2_data = process_candles_v2(self.api.candle_v2_data, asset, candles_data)
        new_candles = merge_candles(candles_v2_data)

        return new_candles

    async def get_trader_history(self, account_type: int, page_number: int) -> dict[str, Any]:
        """Retrieves trade history for a specific account and page."""
        if account_type not in (0, 1) or isinstance(account_type, bool):
            raise ValueError("account_type must be 0 (real) or 1 (demo)")
        if not isinstance(page_number, int) or page_number < 1:
            raise ValueError("page_number must be an int >= 1")
        if self.api:
            result = await self.api.get_trader_history(account_type, page_number)
            return result if isinstance(result, dict) else {}
        return {}
