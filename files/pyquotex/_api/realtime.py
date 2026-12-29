"""Real-time streaming and indicator methods extracted from Quotex.

This mixin is composed into Quotex via multiple inheritance. It uses
self.api, self.codes_asset, etc. — all set up in Quotex.__init__ inside
pyquotex/stable_api.py.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import time
from typing import Any, Callable

from pyquotex._api._constants import DEFAULT_TIMEOUT
from pyquotex.utils.indicators import TechnicalIndicators
from pyquotex.utils.processor import (
    aggregate_candle,
    process_tick,
)

logger = logging.getLogger(__name__)


class RealtimeMixin:
    """Real-time streaming and indicator methods."""

    async def calculate_indicator(
            self,
            asset: str,
            indicator: str,
            params: dict[str, Any] | None = None,
            history_size: int = 3600,
            timeframe: int = 60,
    ) -> dict[str, Any]:
        """Calcula indicadores técnicos para um ativo dado."""
        if params is None:
            params = {}

        valid_timeframes = [60, 300, 900, 1800, 3600, 7200, 14400, 86400]
        if timeframe not in valid_timeframes:
            return {"error": (f"Timeframe inválido. Valores permitidos: {valid_timeframes}")}

        adjusted_history = max(history_size, timeframe * 50)

        candles = await self.get_candles(asset, time.time(), adjusted_history, timeframe)

        if not candles:
            return {"error": f"Não há dados disponíveis para o ativo {asset}"}

        try:
            rows = [c for c in candles if isinstance(c, dict)]
            prices = [float(c["close"]) for c in rows]
            highs = [float(c.get("high", c.get("max", c["close"]))) for c in rows]
            lows = [float(c.get("low", c.get("min", c["close"]))) for c in rows]
            timestamps = [c.get("time") for c in rows]
        except (KeyError, TypeError, ValueError) as e:
            return {"error": f"Dados de candle inválidos: {e}"}
        if not all(math.isfinite(v) for v in prices + highs + lows):
            return {"error": "Dados de candle não-finitos"}

        indicators = TechnicalIndicators()
        indicator = str(indicator).upper()

        try:
            if indicator == "RSI":
                period = params.get("period", 14)
                values = indicators.calculate_rsi(prices, period)
                return {
                    "rsi": values,
                    "current": values[-1] if values else None,
                    "history_size": len(values),
                    "timeframe": timeframe,
                    "timestamps": (timestamps[-len(values):] if values else []),
                }

            elif indicator == "MACD":
                fast_period = params.get("fast_period", 12)
                slow_period = params.get("slow_period", 26)
                signal_period = params.get("signal_period", 9)
                macd_data = indicators.calculate_macd(
                    prices, fast_period, slow_period, signal_period
                )
                macd_data["timeframe"] = timeframe
                macd_data["timestamps"] = (
                    timestamps[-len(macd_data["macd"]):] if macd_data["macd"] else []
                )
                return macd_data

            elif indicator == "SMA":
                period = params.get("period", 20)
                values = indicators.calculate_sma(prices, period)
                return {
                    "sma": values,
                    "current": values[-1] if values else None,
                    "history_size": len(values),
                    "timeframe": timeframe,
                    "timestamps": (timestamps[-len(values):] if values else []),
                }

            elif indicator == "EMA":
                period = params.get("period", 20)
                values = indicators.calculate_ema(prices, period)
                return {
                    "ema": values,
                    "current": values[-1] if values else None,
                    "history_size": len(values),
                    "timeframe": timeframe,
                    "timestamps": (timestamps[-len(values):] if values else []),
                }

            elif indicator == "BOLLINGER":
                period = params.get("period", 20)
                num_std = params.get("std", 2)
                bb_data = indicators.calculate_bollinger_bands(prices, period, num_std)
                bb_data["timeframe"] = timeframe
                bb_data["timestamps"] = (
                    timestamps[-len(bb_data["middle"]):] if bb_data["middle"] else []
                )
                return bb_data

            elif indicator == "STOCHASTIC":
                k_period = params.get("k_period", 14)
                d_period = params.get("d_period", 3)
                stoch_data = indicators.calculate_stochastic(
                    prices, highs, lows, k_period, d_period
                )
                stoch_data["timeframe"] = timeframe
                stoch_data["timestamps"] = (
                    timestamps[-len(stoch_data["k"]):] if stoch_data["k"] else []
                )
                return stoch_data

            elif indicator == "ATR":
                period = params.get("period", 14)
                values = indicators.calculate_atr(highs, lows, prices, period)
                return {
                    "atr": values,
                    "current": values[-1] if values else None,
                    "history_size": len(values),
                    "timeframe": timeframe,
                    "timestamps": (timestamps[-len(values):] if values else []),
                }

            elif indicator == "ADX":
                period = params.get("period", 14)
                adx_data = indicators.calculate_adx(highs, lows, prices, period)
                adx_data["timeframe"] = timeframe
                adx_data["timestamps"] = (
                    timestamps[-len(adx_data["adx"]):] if adx_data["adx"] else []
                )
                return adx_data

            elif indicator == "ICHIMOKU":
                tenkan_period = params.get("tenkan_period", 9)
                kijun_period = params.get("kijun_period", 26)
                senkou_b_period = params.get("senkou_b_period", 52)
                ichimoku_data = indicators.calculate_ichimoku(
                    highs, lows, tenkan_period, kijun_period, senkou_b_period,
                    closes=prices)
                ichimoku_data["timeframe"] = timeframe
                ichimoku_data["timestamps"] = (
                    timestamps[-len(ichimoku_data["tenkan"]):] if ichimoku_data["tenkan"] else []
                )
                return ichimoku_data

            else:
                return {"error": f"Indicador '{indicator}' não suportado"}

        except Exception as e:
            return {"error": f"Erro calculando o indicador: {str(e)}"}

    async def subscribe_indicator(
            self,
            asset: str,
            indicator: str,
            params: dict[str, Any] | None = None,
            callback: Callable[[dict[str, Any]], Any] | None = None,
            timeframe: int = 60,
    ) -> None:
        """Subscribe to real-time indicator updates.

        Listens on ``candle_sync_<asset>`` -- the event the WS handler
        actually produces (the previous ``candle_generated_<asset>_<tf>``
        event had no producer, so this only ever woke on timeout and
        then desynced). A gap larger than one timeframe triggers a
        history resync instead of appending across missing candles.
        Sync and async callbacks are both supported; cancellation
        propagates. Unknown indicators raise immediately.
        """
        if params is None:
            params = {}
        if not callable(callback):
            raise ValueError("Callback function must be provided")
        if not isinstance(timeframe, int) or isinstance(timeframe, bool) or timeframe <= 0:
            raise ValueError("timeframe must be a positive int")
        indicator_upper = str(indicator).upper()
        defaults = {"RSI": 14, "MACD": 26, "BOLLINGER": 20, "STOCHASTIC": 14,
                    "ADX": 28, "ATR": 15, "SMA": 20, "EMA": 20, "ICHIMOKU": 52}
        if indicator_upper not in defaults:
            raise ValueError(f"Indicator {indicator} not supported")
        param_periods = [v for k, v in params.items()
                         if "period" in k and isinstance(v, int) and v > 0]
        required = max([defaults[indicator_upper]] + param_periods)
        if indicator_upper == "ADX":
            required = max(required, 2 * int(params.get("period", 14)))
        cap = max(500, required + 50)
        ti = TechnicalIndicators()
        prices: list[float] = []
        highs: list[float] = []
        lows: list[float] = []
        last_ts = 0

        async def load_history() -> None:
            nonlocal prices, highs, lows, last_ts
            history = await self.get_candles(
                asset, time.time(), timeframe * (required + 20), timeframe)
            rows: dict[int, tuple[float, float, float]] = {}
            for c in history or []:
                if not isinstance(c, dict):
                    continue
                try:
                    t = int(float(c["time"]))
                    vals = (float(c["close"]),
                            float(c.get("high", c.get("max", c["close"]))),
                            float(c.get("low", c.get("min", c["close"]))))
                except (KeyError, TypeError, ValueError):
                    continue
                if all(math.isfinite(v) for v in vals):
                    rows[t] = vals
            ordered = [rows[t] for t in sorted(rows)]
            prices = [r[0] for r in ordered][-cap:]
            highs = [r[1] for r in ordered][-cap:]
            lows = [r[2] for r in ordered][-cap:]
            last_ts = max(rows) if rows else 0

        def extract(msg: Any) -> tuple[int, float, float, float] | None:
            if not isinstance(msg, dict):
                return None
            raw = msg.get("candle") or msg.get("data") or msg
            try:
                if isinstance(raw, (list, tuple)) and len(raw) >= 5:
                    t, _o, c, h, low = (float(v) for v in raw[:5])
                elif isinstance(raw, dict):
                    t = float(raw.get("time", msg.get("index", 0)))
                    c = float(raw["close"])
                    h = float(raw.get("high", raw.get("max", c)))
                    low = float(raw.get("low", raw.get("min", c)))
                else:
                    return None
            except (KeyError, TypeError, ValueError):
                return None
            if not all(math.isfinite(v) for v in (t, c, h, low)) or t <= 0:
                return None
            return int(t), c, h, low

        started = False
        try:
            await self.start_candles_stream(asset, timeframe)
            started = True
            await load_history()
            event_name = f"candle_sync_{asset}"
            await self.api.event_registry.clear_event(event_name)
            while await self.check_connect():
                try:
                    try:
                        msg_data = await self.api.event_registry.wait_event(
                            event_name, timeout=timeframe + 10)
                    except TimeoutError:
                        check = getattr(self.api, "candle_generated_check", {})
                        msg_data = check.get(str(asset), {}).get(timeframe) \
                            if isinstance(check, dict) else None
                    parsed = extract(msg_data)
                    if parsed is None:
                        await asyncio.sleep(1)
                        continue
                    current_ts, close, high, low = parsed
                    if current_ts < last_ts:
                        continue
                    if current_ts == last_ts and prices:
                        prices[-1], highs[-1], lows[-1] = close, high, low
                        continue
                    if last_ts and current_ts - last_ts > timeframe * 1.5:
                        await load_history()  # gap: resync, don't append across it
                        if current_ts <= last_ts:
                            continue
                        if last_ts and current_ts - last_ts > timeframe * 1.5:
                            continue
                    prices.append(close)
                    highs.append(high)
                    lows.append(low)
                    last_ts = current_ts
                    prices, highs, lows = prices[-cap:], highs[-cap:], lows[-cap:]
                    if len(prices) < required:
                        continue
                    result: dict[str, Any] = {
                        "time": last_ts, "timeframe": timeframe,
                        "asset": asset, "indicator": indicator_upper}
                    if indicator_upper == "RSI":
                        vals = ti.calculate_rsi(prices, params.get("period", 14))
                        result["value"] = vals[-1] if vals else None
                        result["all_values"] = vals
                    elif indicator_upper == "MACD":
                        result.update(ti.calculate_macd(
                            prices, params.get("fast_period", 12),
                            params.get("slow_period", 26),
                            params.get("signal_period", 9)))
                    elif indicator_upper == "BOLLINGER":
                        result.update(ti.calculate_bollinger_bands(
                            prices, params.get("period", 20), params.get("std", 2)))
                    elif indicator_upper == "STOCHASTIC":
                        result.update(ti.calculate_stochastic(
                            prices, highs, lows, params.get("k_period", 14),
                            params.get("d_period", 3)))
                    elif indicator_upper == "SMA":
                        vals = ti.calculate_sma(prices, params.get("period", 20))
                        result["value"] = vals[-1] if vals else None
                        result["all_values"] = vals
                    elif indicator_upper == "EMA":
                        vals = ti.calculate_ema(prices, params.get("period", 20))
                        result["value"] = vals[-1] if vals else None
                        result["all_values"] = vals
                    elif indicator_upper == "ADX":
                        result.update(ti.calculate_adx(
                            highs, lows, prices, params.get("period", 14)))
                    elif indicator_upper == "ATR":
                        vals = ti.calculate_atr(highs, lows, prices,
                                                params.get("period", 14))
                        result["value"] = vals[-1] if vals else None
                        result["all_values"] = vals
                    elif indicator_upper == "ICHIMOKU":
                        result.update(ti.calculate_ichimoku(
                            highs, lows,
                            params.get("tenkan_period", params.get("tenkan", 9)),
                            params.get("kijun_period", params.get("kijun", 26)),
                            params.get("senkou_b_period", params.get("senkou", 52)),
                            closes=prices))
                    outcome = callback(result)
                    if inspect.isawaitable(outcome):
                        await outcome
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning("Error in indicator loop: %s", e)
                    await asyncio.sleep(1)
        finally:
            if started:
                try:
                    await self.stop_candles_stream(asset)
                except Exception:
                    pass

    async def start_candles_stream(self, asset: str = "EURUSD", period: int = 0) -> None:
        """Start streaming candle data for a specified asset."""
        if self.api:
            self.api.current_asset = asset
            await self.api.subscribe_realtime_candle(asset, period)
            await self.api.chart_notification(asset)
            await self.api.follow_candle(asset)
            self.api._track_subscription("candle", asset, period)

    async def stop_candles_stream(self, asset: str) -> None:
        """Stops streaming candle data for a specified asset."""
        if self.api:
            await self.api.unsubscribe_realtime_candle(asset)
            await self.api.unfollow_candle(asset)
            self.api._forget_subscription("candle", asset)

    async def start_signals_data(self) -> None:
        """Subscribes to the global trading signals stream."""
        if self.api:
            await self.api.signals_subscribe()

    async def opening_closing_current_candle(self, asset: str, period: int = 60) -> dict[str, Any]:
        """Opening/closing/remaining for the current candle.

        Handles both realtime shapes (raw tick list and candle dict);
        previously a list tick always produced {} and period=0 made
        closing == opening.
        """
        if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
            raise ValueError("period must be a positive int")
        raw = await self.get_realtime_candles(asset)
        candle: dict[str, Any] | None = None
        if isinstance(raw, dict) and raw:
            if "time" in raw or "timestamp" in raw:
                candle = dict(raw)
                candle.setdefault("timestamp", raw.get("time"))
            else:
                aggregate = aggregate_candle(raw, {})
                if aggregate:
                    candle = dict(next(iter(aggregate.values())))
        elif isinstance(raw, list) and len(raw) >= 3:
            processed = process_tick(raw, period, {})
            if processed:
                candle = dict(next(iter(processed.values())))
        if not candle or candle.get("timestamp") is None:
            return {}
        opening = int(float(candle.pop("timestamp")))
        candle["opening"] = opening
        candle["closing"] = opening + period
        candle["remaining"] = candle["closing"] - int(time.time())
        return candle

    async def start_realtime_price(
            self, asset: str, period: int = 0, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[str, Any]:
        """Starts following real-time price for an asset."""
        if self.api is None:
            raise RuntimeError("API not initialized")

        # Wait for a tick that arrives after subscribing; returning
        # pre-existing data presented stale prices as live. A tick
        # within the last 2s counts as fresh.
        last_tick_at = getattr(self.api, "last_tick_at", {})
        fresh = (isinstance(last_tick_at, dict)
                 and time.monotonic() - float(last_tick_at.get(asset, 0) or 0) < 2
                 and bool(self.api.realtime_price.get(asset)))
        await self.start_candles_stream(asset, period)
        if fresh:
            return {k: list(v) for k, v in self.api.realtime_price.items()}
        ev = self.api.get_tick_event(asset)
        ev.clear()
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(
                f"Timeout waiting for realtime price data for {asset}.") from None
        return {k: list(v) for k, v in self.api.realtime_price.items()}
        ev = self.api.get_tick_event(asset)
        ev.clear()
        if self.api.realtime_price.get(asset):
            return self.api.realtime_price
        try:
            await asyncio.wait_for(ev.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError(f"Timeout waiting for realtime price data for {asset}.")
        return self.api.realtime_price

    async def start_realtime_sentiment(
            self, asset: str, period: int = 0, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[str, Any]:
        """Starts following real-time trader sentiment for an asset."""
        if self.api is None:
            raise RuntimeError("API not initialized")

        before = self.api.realtime_sentiment.get(asset)
        before_copy = dict(before) if isinstance(before, dict) else before
        await self.start_candles_stream(asset, period)
        start = time.time()
        while True:
            current = self.api.realtime_sentiment.get(asset)
            if current and current is not before and current != before_copy:
                return dict(current) if isinstance(current, dict) else current
            if time.time() - start > timeout:
                raise TimeoutError(f"Timeout waiting for realtime sentiment data for {asset}.")
            await asyncio.sleep(0.2)

    async def start_realtime_candle(
            self, asset: str, period: int = 0, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[int, Any]:
        """Starts following and processing real-time candle ticks for
        an asset."""
        if self.api is None:
            raise RuntimeError("API not initialized")

        if not isinstance(period, int) or isinstance(period, bool) or period <= 0:
            raise ValueError("period must be a positive int")
        before = self.api.realtime_candles.get(asset)
        await self.start_candles_stream(asset, period)
        data: dict[int, Any] = {}
        start = time.time()
        while True:
            candle_data = self.api.realtime_candles.get(asset)
            if candle_data and candle_data is not before:
                if isinstance(candle_data, list) and len(candle_data) >= 3:
                    return process_tick(candle_data, period, data)
                if isinstance(candle_data, dict) and "time" in candle_data:
                    ts = int(float(candle_data["time"]))
                    return {ts: dict(candle_data, timestamp=ts)}
                return data
            if time.time() - start > timeout:
                raise TimeoutError(f"Timeout waiting for realtime candle data for {asset}.")
            await asyncio.sleep(0.2)

    async def get_realtime_candles(self, asset: str) -> list[Any] | dict[Any, Any]:
        """Retrieves current real-time price history for an asset from
        shared state."""
        if self.api:
            value = self.api.realtime_candles.get(asset, [])
            return dict(value) if isinstance(value, dict) else list(value)
        return []

    async def get_realtime_sentiment(self, asset: str) -> dict[str, Any]:
        """Retrieves current sentiment data for an asset from shared state."""
        if self.api:
            value = self.api.realtime_sentiment.get(asset, {})
            return dict(value) if isinstance(value, dict) else {}
        return {}

    async def get_realtime_price(self, asset: str) -> list[dict[str, Any]]:
        """Retrieves current real-time price history for an asset from
        shared state."""
        if self.api:
            # Convert deque to list for compatibility with existing strategies
            return [dict(v) if isinstance(v, dict) else v
                    for v in self.api.realtime_price.get(asset, [])]
        return []

    def get_signal_data(self) -> dict[str, Any]:
        """Retrieves the list of active signals received via signals stream."""
        if self.api:
            data = self.api.signal_data
            return dict(data) if isinstance(data, dict) else data
        return {}

    def on_tick(self, callback: Callable[[str, float, float, Any], Any]) -> None:
        """Register a push callback invoked immediately on every live price tick."""
        if self.api:
            self.api.add_tick_listener(callback)

    def off_tick(self, callback: Callable[[str, float, float, Any], Any]) -> None:
        """Unregister a live price tick callback."""
        if self.api:
            self.api.remove_tick_listener(callback)

    def on_signal(self, callback: Callable[[Any], Any]) -> None:
        """Register a push callback invoked immediately on every live signal update."""
        if self.api:
            self.api.add_signal_listener(callback)

    def off_signal(self, callback: Callable[[Any], Any]) -> None:
        """Unregister a live signal callback."""
        if self.api:
            self.api.remove_signal_listener(callback)

    async def start_candles_one_stream(self, asset: str, size: int) -> bool:
        """Internal helper to start a single candle stream."""
        if self.api is None:
            return False

        start = time.time()
        if not hasattr(self.api, "candle_generated_check"):
            return False
        if self.api.candle_generated_check[str(asset)].get(int(size)):
            if str(asset + "," + str(size)) not in self.subscribe_candle:
                self.subscribe_candle.append(asset + "," + str(size))
            return True
        self.api.candle_generated_check[str(asset)][int(size)] = {}
        # Send the subscribe request exactly once before polling.
        # Calling follow_candle() inside the loop would spam the server
        # with up to 100 subscribe messages (20 s / 0.2 s) before data
        # arrives — a ban/rate-limit risk explicitly warned about in README.
        try:
            await self.api.follow_candle(self.codes_asset.get(asset, asset))
        except Exception as e:
            logger.error("**error** start_candles_stream reconnect: %s", e)
            await self.connect()
        while True:
            if time.time() - start > 20:
                logger.error("**error** start_candles_one_stream late for 20 sec")
                return False
            try:
                if self.api.candle_generated_check[str(asset)][int(size)]:
                    if str(asset + "," + str(size)) not in self.subscribe_candle:
                        self.subscribe_candle.append(asset + "," + str(size))
                    return True
            except (KeyError, TypeError):
                pass
            await asyncio.sleep(0.2)

    async def start_candles_all_size_stream(self, asset: str) -> bool:
        """Internal helper to subscribe to all candle sizes for an asset."""
        if self.api is None:
            return False
        if not hasattr(self.api, "candle_generated_all_size_check"):
            return False
        if self.api.candle_generated_all_size_check.get(str(asset)):
            return True
        self.api.candle_generated_all_size_check[str(asset)] = {}
        # subscribe_all_size is async: it was previously called
        # un-awaited every 0.2s, so nothing was ever sent and
        # coroutines leaked. Send exactly once.
        try:
            if hasattr(self.api, "subscribe_all_size"):
                await self.api.subscribe_all_size(
                    self.codes_asset.get(asset, asset))
        except Exception as e:
            logger.error("**error** start_candles_all_size_stream: %s", e)
            return False
        self.api._track_subscription("candle_all_size", asset)
        start = time.time()
        while await self.check_connect():
            if time.time() - start > 20:
                logger.error(
                    "**error** fail %s start_candles_all_size_stream late for 20 sec",
                    asset)
                return False
            if self.api.candle_generated_all_size_check.get(str(asset)):
                if str(asset) not in self.subscribe_candle_all_size:
                    self.subscribe_candle_all_size.append(str(asset))
                return True
            await asyncio.sleep(0.2)
        return False

    async def start_mood_stream(self, asset: str, instrument: str = "turbo-option") -> None:
        """Internal helper to start the mood (sentiment) stream."""
        if self.api is None:
            return
        # subscribe_Traders_mood is async and was previously called
        # un-awaited; traders_mood[code] was also overwritten with the
        # code itself, destroying received sentiment data.
        if hasattr(self.api, "subscribe_Traders_mood"):
            await self.api.subscribe_Traders_mood(asset, instrument)
        if asset not in self.subscribe_mood:
            self.subscribe_mood.append(asset)
        self.api._track_subscription("mood", asset, instrument=instrument)
