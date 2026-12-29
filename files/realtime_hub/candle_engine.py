"""Ultra-fast tick deduplication, multi-timeframe OHLC aggregation,
streaming signals (using pyquotex.utils.streaming_indicators), and feed health tracking.
"""

from __future__ import annotations

import hashlib
import math
import time
from collections import deque
from typing import Any

from pyquotex.utils.streaming_indicators import StreamingEMA, StreamingRSI

from .config import StrategyConfig



_CRYPTO_INDEX = ("BTC", "ETH", "LTC", "XRP", "SOL", "DOGE",
                 "ADA", "BNB", "US100", "US500", "US30",
                 "NAS100", "SPX500", "XAU", "XAG", "BRENT", "WTI")


def _deviation_cap(asset: str) -> float:
    """FX/OTC 5%, crypto/index 15% spike guard (2026-12-29)."""
    core = str(asset or "").upper().replace("/", "").replace("-", "")
    if core.endswith("_OTC"):
        core = core[:-4]
    return 0.15 if any(core.startswith(k) or core.endswith(k)
                       for k in _CRYPTO_INDEX) else 0.05


def _norm_ts(value: Any) -> float | None:
    """Epoch seconds from s/ms/us/ns input; None if unusable/future."""
    if isinstance(value, bool):
        return None
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(ts) or ts <= 0:
        return None
    while ts > 4e9:  # ms/us/ns epochs are far above plausible seconds
        ts /= 1000.0
    if ts < 1e9 or ts > time.time() + 300:
        return None
    return ts


def _safe_price(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) and v > 0 else None


class TickDeduplicator:
    """Drops duplicate ticks from overlapping primary/backup feeds and stale out-of-order ticks."""

    def __init__(self, cache_size: int = 256, out_of_order_tolerance: float = 0.001) -> None:
        try:
            cache_size = int(cache_size)
        except (TypeError, ValueError):
            cache_size = 256
        self._cache_size = max(1, cache_size)
        self._tolerance = max(0.0, float(out_of_order_tolerance or 0.0))
        self._recent_order: dict[str, deque[tuple[float, float]]] = {}
        self._recent_sets: dict[str, set[tuple[float, float]]] = {}
        self._last_ts: dict[str, float] = {}
        self.duplicates_dropped: int = 0
        self.out_of_order_dropped: int = 0

    def accept(self, asset: str, ts: float, price: float) -> bool:
        """Return True iff the tick is fresh and unique for ``asset``."""
        if not asset or _safe_price(price) is None:
            return False
        ts = _norm_ts(ts)
        if ts is None:
            self.out_of_order_dropped += 1
            return False
        last_ts = self._last_ts.get(asset)
        if last_ts is not None and ts < last_ts - self._tolerance:
            self.out_of_order_dropped += 1
            return False

        key = (round(ts, 3), round(price, 8))
        seen = self._recent_sets.get(asset)
        if seen is None and len(self._recent_sets) >= 500:
            return False  # unbounded asset state guard
        if seen is None:
            seen = set()
            self._recent_sets[asset] = seen
            self._recent_order[asset] = deque(maxlen=self._cache_size)
        elif key in seen:
            self.duplicates_dropped += 1
            return False

        order = self._recent_order[asset]
        if len(order) == self._cache_size:
            evicted = order.popleft()
            seen.discard(evicted)
        order.append(key)
        seen.add(key)

        if last_ts is None or ts > last_ts:
            self._last_ts[asset] = ts
        return True



def _merge_seed_row(merged: dict[int, dict[str, Any]],
                    row: dict[str, Any]) -> None:
    """Duplicate bucket: first open, widest range, last close."""
    t = row["time"]
    prev = merged.get(t)
    if prev is None:
        merged[t] = dict(row)
        return
    prev["high"] = max(prev["high"], row["high"])
    prev["low"] = min(prev["low"], row["low"])
    prev["close"] = row["close"]
    prev["ticks"] = max(prev["ticks"], row["ticks"])
    prev["tick_time"] = max(prev["tick_time"], row["tick_time"])


class MultiTimeframeCandleEngine:
    """Maintains bounded OHLC ring buffers simultaneously across multiple timeframes."""

    def __init__(self, timeframes: list[int], max_candles: int = 300) -> None:
        self.timeframes = sorted({int(tf) for tf in (timeframes or [])
                                  if isinstance(tf, int) and not isinstance(tf, bool)
                                  and 0 < tf <= 86400}) or [60]
        try:
            max_candles = int(max_candles)
        except (TypeError, ValueError):
            max_candles = 300
        self.max_candles = max(10, min(max_candles, 100000))
        self._buffers: dict[tuple[str, int], deque[dict[str, Any]]] = {}
        self._last_price: dict[str, tuple[float, float]] = {}
        # Spike-guard jump candidates: asset -> [prices...] awaiting
        # confirmation so a genuine level shift (or a corrupt first
        # tick) cannot lock the guard out forever.
        self._jump_candidate: dict[str, list[tuple[float, float]]] = {}

    def _buf(self, asset: str, period: int) -> deque[dict[str, Any]]:
        key = (asset, period)
        buf = self._buffers.get(key)
        if buf is None:
            buf = deque(maxlen=self.max_candles)
            self._buffers[key] = buf
        return buf

    def process_tick(
        self,
        asset: str,
        price: float,
        ts: float,
        source: str = "",
    ) -> dict[int, tuple[dict[str, Any], dict[str, Any] | None]]:
        """Update every timeframe candle for ``asset``.

        Returns a mapping ``{period: (current_candle_copy, closed_candle_or_None)}``.
        """
        # Spike guard: 0/NaN ya pichli asal price se FX 5%
        # (crypto/index 15%) se zyada door tick candle me
        # kabhi nahi — CAD/CHF 0.57858 par 0.85 wali dev
        # candle isi se banti thi. Pehla tick hamesha qabool.
        if not asset or _safe_price(price) is None:
            return {}
        norm_ts = _norm_ts(ts)
        if norm_ts is None:
            return {}
        ts = norm_ts
        if asset not in self._last_price and len(self._last_price) >= 500:
            return {}  # unbounded asset state guard
        _prev = self._last_price.get(asset)
        if _prev and ts < _prev[1]:
            return {}  # older tick must not regress price/close
        if _prev and abs(price - _prev[0]) / _prev[0] > _deviation_cap(asset):
            # A stale reference (long silence) re-anchors at once;
            # otherwise require 3 confirming ticks near the new
            # level (distinct timestamps, not one repeated glitch)
            # before accepting the jump.
            if ts - _prev[1] <= 300:
                cand = self._jump_candidate.setdefault(asset, [])
                cap = _deviation_cap(asset)
                if cand and abs(price - cand[0][0]) / cand[0][0] > cap:
                    cand.clear()
                if not cand or ts > cand[-1][1]:
                    cand.append((price, ts))
                distinct = len({round(v, 8) for v, _ in cand})
                if len(cand) < 3 or distinct < 2:
                    return {}
                self._jump_candidate.pop(asset, None)
        else:
            self._jump_candidate.pop(asset, None)
        self._last_price[asset] = (price, ts)
        results: dict[int, tuple[dict[str, Any], dict[str, Any] | None]] = {}

        for tf in self.timeframes:
            bucket = int(ts // tf) * tf
            buf = self._buf(asset, tf)
            closed: dict[str, Any] | None = None

            if not buf or buf[-1]["time"] < bucket:
                if buf:
                    closed = dict(buf[-1])
                candle = {
                    "asset": asset,
                    "period": tf,
                    "time": bucket,
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "ticks": 1,
                    "tick_time": ts,
                    "source": source,
                }
                buf.append(candle)
            elif buf[-1]["time"] == bucket:
                candle = buf[-1]
                if price > candle["high"]:
                    candle["high"] = price
                if price < candle["low"]:
                    candle["low"] = price
                candle["close"] = price
                candle["ticks"] += 1
                candle["tick_time"] = ts
                if source:
                    candle["source"] = source
            else:
                # Tick belongs to an older bucket (rare race after reconnect); update safely
                candle = buf[-1]
                for existing in reversed(buf):
                    if existing["time"] == bucket:
                        if price > existing["high"]:
                            existing["high"] = price
                        if price < existing["low"]:
                            existing["low"] = price
                        # close/tick_time of a closed bucket stay
                        # as originally closed (out-of-order tick)
                        existing["ticks"] += 1
                        candle = existing
                        break

            results[tf] = (dict(candle), closed)

        return results

    def seed_history(self, asset: str, period: int, candles: list[dict[str, Any]]) -> None:
        """Merge historical candles into the ring buffer without losing live ticks."""
        if not asset or not isinstance(candles, list) or not candles:
            return
        try:
            period = int(period)
        except (TypeError, ValueError):
            return
        if period <= 0 or period > 86400:
            return
        buf = self._buf(asset, period)
        merged: dict[int, dict[str, Any]] = {}

        closes = sorted(
            v for v in (_safe_price(c.get("close")) if isinstance(c, dict)
                        else None for c in candles[:20]) if v is not None)
        _ref = closes[len(closes) // 2] if closes else None
        _cap = _deviation_cap(asset)
        _recent: list[float] = []
        _pending: list[dict[str, Any]] = []  # jump-confirmation buffer
        rows: list[dict[str, Any]] = []
        for c in candles:
            if not isinstance(c, dict):
                continue
            for key in ("asset", "symbol", "pair"):
                other = c.get(key)
                if other and str(other) != asset:
                    break
            else:
                sec = _norm_ts(c.get("time", c.get("ts")))
                o = _safe_price(c.get("open", c.get("close")))
                cl = _safe_price(c.get("close", o))
                h = _safe_price(c.get("high", c.get("max", max(o or 0, cl or 0))))
                lo = _safe_price(c.get("low", c.get("min", min(o or 0, cl or 0))))
                if sec is None or None in (o, h, lo, cl) or h < lo:
                    continue
                t = int(sec // period) * period
                try:
                    ticks = max(0, min(int(c.get("ticks", 1)), 10 ** 9))
                except (TypeError, ValueError):
                    ticks = 1
                tick_time = _norm_ts(c.get("tick_time")) or float(t)
                rows.append({
                    "asset": asset, "period": period, "time": t,
                    "open": o, "high": max(h, o, cl),
                    "low": min(lo, o, cl), "close": cl,
                    "ticks": ticks, "tick_time": tick_time,
                    "source": str(c.get("source", "history"))[:64],
                })
        rows.sort(key=lambda r: r["time"])
        for row in rows:
            o, h, lo, cl = row["open"], row["high"], row["low"], row["close"]
            if _cap <= 0.05 and period <= 60 and (h - lo) / cl > 0.03:
                continue
            cur_ref = (sorted(_recent[-20:])[len(_recent[-20:]) // 2]
                       if _recent else _ref)
            if cur_ref and any(abs(v - cur_ref) / cur_ref > _cap
                               for v in (o, h, lo, cl)):
                # Possible genuine level shift: hold as candidate;
                # 3 mutually-consistent bars re-anchor the guard
                # instead of dropping the new level forever.
                if _pending and abs(cl - _pending[0]["close"]) / _pending[0]["close"] > _cap:
                    _pending = []
                _pending.append(row)
                if len(_pending) >= 3:
                    for held in _pending:
                        _merge_seed_row(merged, held)
                        _recent.append(held["close"])
                    _pending = []
                continue
            _pending = []
            _merge_seed_row(merged, row)
            _recent.append(cl)

        # Live candles take precedence for overlapping timestamps
        for existing in buf:
            t = int(existing["time"])
            if t in merged:
                hist = merged[t]
                merged[t] = {
                    "asset": asset,
                    "period": period,
                    "time": t,
                    "open": hist["open"],
                    "high": max(hist["high"], existing["high"]),
                    "low": min(hist["low"], existing["low"]),
                    "close": existing["close"],
                    "ticks": max(hist["ticks"], existing["ticks"]),
                    "tick_time": existing["tick_time"],
                    "source": existing.get("source", ""),
                }
            else:
                merged[t] = dict(existing)

        buf.clear()
        for t in sorted(merged.keys())[-self.max_candles:]:
            buf.append(merged[t])
        # Seed must not regress the live last price.
        if buf:
            newest = buf[-1]
            prev = self._last_price.get(asset)
            seed_ts = float(newest.get("tick_time") or newest["time"])
            if prev is None or seed_ts >= prev[1]:
                self._last_price[asset] = (float(newest["close"]), seed_ts)

    def get_candles(self, asset: str, period: int, limit: int = 200) -> list[dict[str, Any]]:
        buf = self._buffers.get((asset, period))
        if not buf:
            return []
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 200
        if limit <= 0:
            return []
        limit = min(limit, self.max_candles)
        if limit >= len(buf):
            return [dict(c) for c in buf]
        return [dict(c) for c in list(buf)[-limit:]]

    def get_latest_candle(self, asset: str, period: int) -> dict[str, Any] | None:
        buf = self._buffers.get((asset, period))
        return dict(buf[-1]) if buf else None

    def get_last_price(self, asset: str) -> tuple[float, float] | None:
        return self._last_price.get(asset)


class _AssetIndicatorState:
    __slots__ = (
        "ema_fast",
        "ema_slow",
        "rsi",
        "prev_diff",
        "last_signal_at",
    )

    def __init__(self, cfg: StrategyConfig) -> None:
        self.ema_fast = StreamingEMA(period=cfg.ema_fast)
        self.ema_slow = StreamingEMA(period=cfg.ema_slow)
        self.rsi = StreamingRSI(period=cfg.rsi_period)
        self.prev_diff: float | None = None
        self.last_signal_at: float = 0.0


class StreamingSignalEngine:
    """Computes O(1) per-candle signals strictly from Feed Pool closed candles."""

    def __init__(self, cfg: StrategyConfig) -> None:
        self.cfg = cfg
        self.allowed_periods = set(cfg.periods)
        self._states: dict[tuple[str, int], _AssetIndicatorState] = {}

    def on_closed_candle(self, candle: dict[str, Any]) -> dict[str, Any] | None:
        if not isinstance(candle, dict):
            return None
        try:
            period = int(candle.get("period", 0))
        except (TypeError, ValueError):
            return None
        if period not in self.allowed_periods:
            return None
        asset = str(candle.get("asset") or "")
        close = _safe_price(candle.get("close"))
        ts = _norm_ts(candle.get("tick_time") or candle.get("time")) or time.time()
        if not asset or close is None:
            return None

        key = (asset, period)
        state = self._states.get(key)
        if state is None:
            state = _AssetIndicatorState(self.cfg)
            self._states[key] = state

        fast = state.ema_fast.update(close)
        slow = state.ema_slow.update(close)
        rsi = state.rsi.update(close)

        if fast is None or slow is None or rsi is None:
            return None

        diff = fast - slow
        prev_diff = state.prev_diff
        state.prev_diff = diff

        if prev_diff is None:
            return None

        if ts - state.last_signal_at < self.cfg.cooldown_seconds:
            return None

        direction: str | None = None
        reason = ""
        confidence = 0

        if prev_diff <= 0 < diff and rsi <= self.cfg.rsi_call_max:
            direction = "call"
            reason = f"EMA({self.cfg.ema_fast}/{self.cfg.ema_slow}) bullish cross | RSI={rsi:.1f}"
            confidence = min(95, max(58, int(68 + (55 - rsi) * 0.4)))
        elif prev_diff >= 0 > diff and rsi >= self.cfg.rsi_put_min:
            direction = "put"
            reason = f"EMA({self.cfg.ema_fast}/{self.cfg.ema_slow}) bearish cross | RSI={rsi:.1f}"
            confidence = min(95, max(58, int(68 + (rsi - 45) * 0.4)))

        if not direction:
            return None

        state.last_signal_at = ts
        sig_id = hashlib.md5(f"strat:{asset}:{period}:{int(ts)}:{direction}".encode()).hexdigest()[:12]
        return {
            "id": f"strat_{sig_id}",
            "source": "strategy",
            "feed_id": candle.get("source", "feed_pool"),
            "asset": asset,
            "period": period,
            "direction": direction,
            "price": close,
            "rsi": round(rsi, 2),
            "ema_fast": round(fast, 6),
            "ema_slow": round(slow, 6),
            "confidence": confidence,
            "reason": reason,
            "timestamp": ts,
            "expires_at": int(ts) + period,
        }


class BrokerSignalTracker:
    """Normalizes and deduplicates raw Quotex broker signal payloads across parallel feeds."""

    def __init__(self, max_signals: int = 100) -> None:
        self._recent_ids: deque[str] = deque(maxlen=500)
        self._recent_set: set[str] = set()
        self.signals: deque[dict[str, Any]] = deque(maxlen=max_signals)

    def _remember(self, sig_id: str) -> bool:
        if sig_id in self._recent_set:
            return False
        if len(self._recent_ids) == self._recent_ids.maxlen:
            old = self._recent_ids.popleft()
            self._recent_set.discard(old)
        self._recent_ids.append(sig_id)
        self._recent_set.add(sig_id)
        return True

    def _normalize_one(self, item: Any, feed_id: str) -> dict[str, Any] | None:
        if not isinstance(item, dict):
            return None
        asset = str(item.get("asset") or item.get("symbol") or item.get("pair") or "").strip()
        raw_dir = str(
            item.get("direction") or item.get("action") or item.get("type") or item.get("signal") or ""
        ).lower()
        if raw_dir in {"call", "buy", "up", "1"}:
            direction = "call"
        elif raw_dir in {"put", "sell", "down", "-1", "0"}:
            direction = "put"
        else:
            return None
        if not asset or len(asset) > 32 or any(
                ch in asset for ch in "<>\"\'&; "):
            return None
        ts = _norm_ts(item.get("timestamp") or item.get("time")
                      or item.get("created_at")) or time.time()
        try:
            period = int(item.get("period") or item.get("timeframe")
                         or item.get("duration") or 60)
        except (TypeError, ValueError):
            return None
        if period <= 0 or period > 86400:
            return None
        raw_price = item.get("price") or item.get("entry") or item.get("open_price")
        price = _safe_price(raw_price) if raw_price is not None else None
        if raw_price is not None and price is None:
            return None
        try:
            confidence = int(float(item.get("confidence")
                                   or item.get("strength")
                                   or item.get("score") or 70))
        except (TypeError, ValueError):
            return None
        confidence = max(0, min(confidence, 100))
        sig_key = str(item.get("id") or f"{asset}:{direction}:{period}:{int(ts // 5)}")
        sig_id = f"qx_{hashlib.md5(sig_key.encode()).hexdigest()[:12]}"
        # Remember only after every field validated, so a malformed
        # first copy cannot burn the id for the valid redelivery.
        if not self._remember(sig_id):
            return None
        return {
            "id": sig_id,
            "source": "broker",
            "feed_id": str(feed_id)[:64],
            "asset": asset,
            "period": period,
            "direction": direction,
            "price": price,
            "confidence": confidence,
            "reason": str(item.get("reason") or "Quotex live signal stream")[:200],
            "timestamp": ts,
            "expires_at": int(ts) + period,
        }

    def ingest(self, payload: Any, feed_id: str = "feed_pool") -> list[dict[str, Any]]:
        candidates: list[Any] = []
        if isinstance(payload, list):
            candidates.extend(payload)
        elif isinstance(payload, dict):
            if isinstance(payload.get("signals"), list):
                candidates.extend(payload["signals"])
            elif isinstance(payload.get("data"), list):
                candidates.extend(payload["data"])
            else:
                candidates.append(payload)

        accepted: list[dict[str, Any]] = []
        for raw in candidates:
            norm = self._normalize_one(raw, feed_id)
            if norm is not None:
                self.signals.appendleft(norm)
                accepted.append(norm)
        return accepted

    def add_strategy_signal(self, sig: dict[str, Any]) -> bool:
        if not isinstance(sig, dict):
            return False
        sig_id = str(sig.get("id", ""))
        if not sig_id or not self._remember(sig_id):
            return False
        self.signals.appendleft(sig)
        return True

    def list_signals(self, asset: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        try:
            limit = max(0, min(int(limit), 500))
        except (TypeError, ValueError):
            limit = 50
        out: list[dict[str, Any]] = []
        for s in self.signals:
            if asset and s.get("asset") != asset:
                continue
            out.append(s)
            if len(out) >= limit:
                break
        return out


class FeedHealthTracker:
    """Tracks per-worker liveness, TPS, failover ownership, and stale feeds."""

    def __init__(
        self,
        feed_ids: list[str],
        asset_feed_map: dict[str, list[str]],
        stale_seconds: float = 8.0,
    ) -> None:
        self.stale_seconds = stale_seconds
        self.asset_feed_map = {a: list(fids) for a, fids in asset_feed_map.items()}
        self._active_owner: dict[str, str] = {
            a: fids[0] for a, fids in self.asset_feed_map.items() if fids
        }
        self._workers: dict[str, dict[str, Any]] = {
            fid: {
                "id": fid,
                "connected": False,
                "status": "starting",
                "assets": [],
                "ticks_total": 0,
                "dropped_ticks": 0,
                "reconnects": 0,
                "last_tick_mono": 0.0,
                "last_tick_ts": 0.0,
                "last_heartbeat_mono": time.monotonic(),
                "host": "",
                "browser_profile": "",
                "using_proxy": False,
                "pause_recoveries": 0,
                "error": "",
            }
            for fid in feed_ids
        }
        self._tick_times: deque[float] = deque(maxlen=5000)
        self._asset_last_tick_mono: dict[str, float] = {}
        self.failover_count: int = 0
        self.last_failover: dict[str, Any] | None = None

    def register_worker_status(self, data: dict[str, Any]) -> None:
        if not isinstance(data, dict):
            return
        fid = str(data.get("id", ""))
        w = self._workers.get(fid)
        if w is None:
            return
        w["connected"] = bool(data.get("connected", False))
        w["status"] = str(data.get("status", "unknown"))
        if isinstance(data.get("assets"), list):
            w["assets"] = [str(a)[:32] for a in data["assets"][:200]
                           if isinstance(a, str)]
        for _k in ("dropped_ticks", "reconnects", "pause_recoveries"):
            if _k in data:
                try:
                    w[_k] = max(0, int(data[_k]))
                except (TypeError, ValueError):
                    pass
        if "host" in data:
            w["host"] = str(data.get("host", ""))
        if "browser_profile" in data:
            w["browser_profile"] = str(data.get("browser_profile", ""))
        if "using_proxy" in data:
            w["using_proxy"] = bool(data.get("using_proxy", False))
        if "error" in data:
            w["error"] = str(data.get("error", ""))
        w["last_heartbeat_mono"] = time.monotonic()

    def record_tick(self, feed_id: str, asset: str, ts: float) -> None:
        now = time.monotonic()
        self._tick_times.append(now)
        if asset in self.asset_feed_map or len(self._asset_last_tick_mono) < 500:
            self._asset_last_tick_mono[asset] = now
        w = self._workers.get(feed_id)
        if w is not None:
            w["ticks_total"] += 1
            w["connected"] = True
            w["status"] = "streaming"
            w["last_tick_mono"] = now
            w["last_tick_ts"] = ts
            w["last_heartbeat_mono"] = now

    def is_worker_healthy(self, feed_id: str) -> bool:
        w = self._workers.get(feed_id)
        if not w or not w["connected"]:
            return False
        now = time.monotonic()
        if w["last_tick_mono"] > 0 and (now - w["last_tick_mono"]) > self.stale_seconds:
            return False
        return (now - w["last_heartbeat_mono"]) <= max(self.stale_seconds * 2.0, 10.0)

    def healthy_workers_for_asset(self, asset: str) -> list[str]:
        preferred = self.asset_feed_map.get(asset, [])
        healthy = [fid for fid in preferred if self.is_worker_healthy(fid)]
        if healthy:
            return healthy
        return [fid for fid in self._workers if self.is_worker_healthy(fid)]

    def evaluate_failover(self) -> list[dict[str, Any]]:
        """Promote a healthy backup worker whenever a primary goes stale/offline."""
        events: list[dict[str, Any]] = []
        for asset, candidates in self.asset_feed_map.items():
            current = self._active_owner.get(asset)
            if current and self.is_worker_healthy(current):
                continue
            for fid in candidates:
                if fid != current and self.is_worker_healthy(fid):
                    self._active_owner[asset] = fid
                    self.failover_count += 1
                    evt = {
                        "asset": asset,
                        "from": current,
                        "to": fid,
                        "timestamp": time.time(),
                    }
                    self.last_failover = evt
                    events.append(evt)
                    break
        return events

    def ticks_per_second(self, window_s: float = 5.0) -> float:
        now = time.monotonic()
        cutoff = now - window_s
        count = 0
        for t in reversed(self._tick_times):
            if t >= cutoff:
                count += 1
            else:
                break
        return round(count / max(window_s, 0.1), 1)

    def snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        workers_out = []
        healthy_count = 0
        for fid, w in self._workers.items():
            healthy = self.is_worker_healthy(fid)
            if healthy:
                healthy_count += 1
            workers_out.append(
                {
                    "id": fid,
                    "connected": w["connected"],
                    "healthy": healthy,
                    "status": "stale" if (w["connected"] and not healthy) else w["status"],
                    "assets": w["assets"],
                    "ticks_total": w["ticks_total"],
                    "dropped_ticks": w["dropped_ticks"],
                    "reconnects": w["reconnects"],
                    "last_tick_age_s": (
                        round(now - w["last_tick_mono"], 2) if w["last_tick_mono"] > 0 else None
                    ),
                    "host": w["host"],
                    "browser_profile": w["browser_profile"],
                    "using_proxy": w["using_proxy"],
                    "pause_recoveries": w["pause_recoveries"],
                    "error": w["error"],
                }
            )
        return {
            "healthy_feeds": healthy_count,
            "total_feeds": len(self._workers),
            "ticks_per_second": self.ticks_per_second(),
            "active_owners": dict(self._active_owner),
            "failover_count": self.failover_count,
            "last_failover": self.last_failover,
            "workers": workers_out,
        }
