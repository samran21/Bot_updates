"""Parallel Quotex feed accounts.

Feed accounts are the primary live-data source for chart/tick/candle
AND for signals: Generate/Auto signal candles, payout and pairs come
from the feed accounts first. The main Quotex account is only for
trading (manual buy / auto-trade execution) and as backup feed
when every feed account is down: chart AND Generate/Auto signals
then come from the main account (Samran 2026-12-28: feed pehle,
feed down to main backup). The moment a feed account is live
again it is primary and the main account returns to backup.
No fake ticks, no fake signals, no trades on feed accounts,
no parallel Auto Trade.

Passwords live only in the app-private data folder (accounts.json,
mode 0600, same protection level as the existing saved login) and are
never returned by the API.
"""

import asyncio
import contextvars
import hashlib
import json
import os
import re
import shutil
import sys
import math
import threading
import time
import weakref
from collections import deque

MAX_FEED_ACCOUNTS = 7
_BACKOFF_START_S = 30.0
# Still rate limited (2026-12-28, Samran v131 ke baad bhi):
# har 60-300s fresh sign-in retry block ko zinda rakhta tha.
# Rate limit par ab lambi khamoshi hai (300/600/900s), screen
# par countdown dikhta hai, aur tab tak chart+signal main
# backup se chalte hain. Saved-token connect is se nahi rukta.
_BACKOFF_MAX_S = 900.0
# Fast fetching (Samran 2026-12-29: 1 sec me 50-100 tick ya
# jitne zyada possible): poll ceiling 4/sec se 100/sec.
# Asal tick broker jitne bhejega utne hi aayenge, nakli tick
# kabhi nahi; push callback pehle hi foran hai, ye poll
# backup rasta bhi ab tick ko der nahi karega.
_POLL_S = 0.01
_CANDLE_CLAIM = {}  # asset -> bucket already fetched by a feed account
_FEED_TICK = {}  # asset -> freshest real feed-account tick (primary)
_TICK_DEDUPE = {}  # asset -> {(round(ts,3), price): arrival}
_LAST_VALID_PRICE = {}  # asset -> (price, [candidate prices])
_TICK_COUNT = {}  # account_id -> [count, window_start]
_FEED_FRESH_S = 6.0
# Broker clock may run ahead into the next bucket; beyond
# this a future tick wedges the pair (real ticks then all
# look stale) and is rejected. 65s bounds any wedge to
# about one bucket while tolerating broker clock skew.
_FUTURE_TICK_S = 65.0
_FEED_MAX_LAG_S = 3.0
_GATE_INSTALLED = False
_SIGNAL_GATE_INSTALLED = False
_MOBILE_GATE_INSTALLED = False
_WARM_CLAIM = {}  # asset -> time a feed account claimed signal warming
_WARM_CLAIM_S = 30.0
# Warmer bojh (2026-12-28, Samran: feed login hi nahi ho raha):
# 7 account x batch 6 x parallel 3 har 5s me 340-candle fetch
# Quotex par itna bojh dalta tha ke sign-in/websocket 429 kha
# kar waiting par atak jata tha. Ab har account dheere garam
# karta hai aur pool bhar me ek waqt me zyada se zyada 3 warm
# fetch chalti hain; saare pair phir bhi background garam rehte
# hain, bas burst nahi banta.
_WARM_ROUND_S = 5.0
_WARM_BATCH = 4
_WARM_PARALLEL = 1
_WARM_ACTIVE = [0]
_WARM_ACTIVE_MAX = 7  # saare feed account parallel (Samran)
class _SignalContext:
    """ContextVar-backed placeholder flags (not threading.local).

    Async signal tasks share one thread: a thread-local flag set
    by one Generate leaked into a concurrent task on the same
    thread. Each attribute is its own ContextVar, so a task
    sees only the value set in its own context.
    """

    def __init__(self):
        object.__setattr__(self, "_vars", {})

    def __getattr__(self, name):
        var = self._vars.get(name)
        return var.get() if var is not None else None

    def __setattr__(self, name, value):
        var = self._vars.get(name)
        if var is None:
            var = contextvars.ContextVar(
                "feed_signal_" + name, default=None)
            self._vars[name] = var
        var.set(value)


_SIGNAL_LOCAL = _SignalContext()
_PUBLISH_LOCK = threading.Lock()
# Ek signal running ho to doosra Generate (2026-12-28, Samran:
# ek signal chal raha ho to doosra generate nahi hota, fresh
# feed wala error aata hai): boundary ke foran baad broker tail
# peeche hoti hai aur warmer unhi feed clients par history
# fetch kar raha hota hai. Generate ab tail-lag par bounded
# retry karega, aur ek feed client par ek waqt me ek hi candle
# fetch chalegi taake history requests takra kar stale/short
# jawab na den. Auto sequential settle rule is se nahi badalta;
# manual Generate us gate se nahi rukta.
_ENSURE_ROUNDS = 2
_ENSURE_RETRY_S = 0.35
_ENSURE_ACTIVE = [0]
# Signal candle floor (2026-12-29, Samran prompt): 300 hard
# gate khatam. 270 (ya 80) taaza band candles par bhi signal
# foran bane ga, "required 300 / not enough" kabhi nahi jab
# 60+ hon. 300 sirf target/ideal hai: 60-299 par signal
# available candles (candles.db merge sameet) se banta hai
# aur history background top-up hoti rehti hai. Compiled
# core ka _min_candles_for / selector MIN_CANDLES bhi gate
# install par isi floor par aa jata hai (neeche dekho).
MIN_SIGNAL_CANDLES = 60
_SIGNAL_MIN_CANDLES = MIN_SIGNAL_CANDLES
_SIGNAL_TARGET_CANDLES = 300
_TOPUP_CLAIM = {}
# Stale 3m (2026-12-29 screenshot, USD/ARS Generate): deadline
# 2.5s thi aur parallel fetch gather se sab se dheeme client ka
# intezar karti thi, to ek feed fresh la bhi de to baqi timeout
# deadline kha jata tha aur purani stale candles hi reh jati
# thin. Ab pehla fresh jeet-ta hai (race) aur kul hadd 6s hai;
# generation timeout 8s ke andar evaluate ko waqt milta hai.
_ENSURE_DEADLINE_S = 6.0
_ENSURE_BG_TASKS = set()
_SIGNAL_GENERATION_TIMEOUT_S = 8.0
_FETCH_LOCKS = {}
_FETCH_LOCKS_GUARD = threading.Lock()
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
       "AppleWebKit/537.36 (KHTML, like Gecko) "
       "Chrome/124.0.0.0 Safari/537.36")

_LOCK = threading.Lock()
_WORKERS = {}  # id -> {thread, stop, status, error, last_tick_at, asset}
# Feed logins run one at a time. Several fresh Quotex logins in the
# same second trip the sign-in block, which is how a newly added
# third account sat in 'starting' while the first two were live.
_LOGIN_LOCK = threading.Lock()
# Connect timeout 40s hai (fresh sign-in dheeme network par 25s
# se zyada le sakta hai; beech me cancel karna retry storm
# banata tha), watchdog us se pehle worker na mare.
_STUCK_AFTER_S = 60.0
_CONNECT_TIMEOUT_S = 40.0
_OTP_TIMEOUT_S = 180.0
_MIRROR_HOSTS = ("quotex.com",)  # single domain v1.4.02
# A stream with no fresh tick this long is dead even if poll()
# keeps returning an old state without raising: reconnect the
# client instead of sitting 'stale' forever.
_STALE_RECONNECT_S = 20.0
# Pool rate-limit pause: ek account 429/block par ho to doosre
# account ka fresh login usi waqt sign-in page par ja kar block
# ko aur lamba karta hai (board check 2026-12-28). Fresh login
# pool bhar ke liye rukta hai; saved-token connect (sign-in page
# chhoota hi nahi) kabhi nahi rukta.
_POOL_PAUSE_UNTIL = [0.0]
_POOL_PAUSE_S = 60.0
# Fresh sign-in ek ke baad ek foran nahi: do fresh login ke
# darmiyan kam se kam itna gap, aur jab fresh login chal raha
# ho to warmer fetch bojh bilkul band (login pehle).
_FRESH_LOGIN_GAP_S = 4.0
_FRESH_LOGIN_ACTIVE = [0]
_LAST_FRESH_LOGIN_AT = [0.0]


# --- Always-warm Market Data Store (2026-12-28 prompt) ---
# Feed live hotay hi saare open payout pairs shard ho kar
# background garam rehte hain: candle history ring buffer me,
# live tick push callback se O(1) update, signal/chart garam
# store se parhte hain. Main account par background feeding
# nahi (feed down ho to purana main-backup rasta barkarar).
_STORE_PERIODS = (5, 15, 30, 60, 300)
_STORE_WARM_MIN_CANDLES = 120
# Saare pair jaldi subscribe hon to kul tick rate barhta
# hai (har pair broker ~1 tick/sec bhejta hai, 50-100 pair
# = 50-100 tick/sec kul). Pace 0.4s se 0.05s: 50 pair
# 20 sec ke bajaye ~2.5 sec me subscribe. Rebalance 5s.
_SUBSCRIBE_PACE_S = 0.02
_REBALANCE_S = 3.0
_PAIR_STALE_SOFT_S = 12.0
_PAIR_STALE_HARD_S = 28.0


def _store_sec(value):
    if isinstance(value, bool):
        return 0.0
    try:
        sec = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(sec):
        return 0.0
    if sec > 1e10:
        sec /= 1000.0
    return sec if sec > 1e9 else 0.0


def _valid_period(period):
    """Integral store period or None (60.5/NaN/'x' never truncate)."""
    if isinstance(period, bool):
        return None
    try:
        per = int(period)
    except (TypeError, ValueError, OverflowError):
        return None
    if isinstance(period, float) and period != per:
        return None
    return per if per in _STORE_PERIODS else None


def _finite_positive(value):
    if isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return num if math.isfinite(num) and num > 0 else None


def _deviation_cap(asset):
    try:
        import candle_db as _cdb
        cap = float(_cdb.deviation_cap(asset))
        if math.isfinite(cap) and 0 < cap < 1:
            return cap
    except Exception:
        pass
    core = str(asset).upper().replace("/", "")
    return 0.15 if any(core.startswith(k) for k in (
        "BTC", "ETH", "LTC", "XRP", "SOL", "DOGE",
        "US100", "US500", "US30", "XAU", "XAG")) else 0.05


def _sanitize_series(asset, rows, period, reference=None):
    """Rolling-median candle guard that survives a real jump.

    Outliers vs the recent median drop, but three consecutive
    mutually consistent outliers are a genuine new level (not a
    glitch): they are kept and become the reference, instead of
    every post-jump candle dropping forever.
    """
    cap = _deviation_cap(asset)
    kept, recent, pending = [], [], []
    ref = _finite_positive(reference)
    valid = []
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        vals = [_finite_positive(r.get(k)) for k in
                ("open", "high", "low", "close")]
        sec = _store_sec(r.get("time"))
        if not sec or any(v is None for v in vals):
            continue
        o, h, l, c = vals
        if h < l:
            continue
        row = {"time": float(int(sec // period) * period),
               "open": o, "high": max(h, o, c),
               "low": min(l, o, c), "close": c}
        if r.get("partial"):
            row["partial"] = True
        valid.append(row)
    if ref is None and valid:
        head = sorted(x["close"] for x in valid[:20])
        ref = head[len(head) // 2]
    for row in valid:
        o, c = row["open"], row["close"]
        if cap <= 0.05 and period <= 60 and \
                (row["high"] - row["low"]) / c > 0.03:
            pending = []
            continue
        base = (sorted(recent[-20:])[len(recent[-20:]) // 2]
                if recent else ref)
        if base is None or all(
                abs(row[k] - base) / base <= cap
                for k in ("open", "high", "low", "close")):
            kept.append(row)
            recent.append(c)
            pending = []
            continue
        pending = (pending + [row])[-3:]
        closes = [x["close"] for x in pending]
        if len(pending) == 3 and max(closes) / min(closes) <= 1.02:
            kept.extend(pending)
            recent.extend(closes)
            pending = []
    return kept


def _glitch_confirmed(candidates, price, ts, arrival):
    """3 distinct, unexpired, consistent outlier ticks confirm.

    candidates: [(price, ts, arrival)]. A replayed identical
    tick (same ts+price) never counts twice, and stale
    candidates expire, so one glitch repeated cannot confirm
    itself. Returns (confirmed, new_candidates).
    """
    live = [c for c in candidates or []
            if arrival - c[2] <= 15.0 and c[1] <= ts]
    if any(c[0] == price and abs(c[1] - ts) < 0.001
           for c in live):
        return False, live
    live = (live + [(price, ts, arrival)])[-3:]
    prices = [c[0] for c in live]
    if len(live) < 3 or max(prices) / min(prices) > 1.02:
        return False, live
    if len({round(c[1], 3) for c in live}) < 3:
        return False, live
    return True, []


class MarketDataStore:
    """Sanitized always-hot per-pair candles + live metadata."""

    def __init__(self):
        self._lock = threading.Lock()
        self._pairs = {}

    def _row(self, asset):
        row = self._pairs.get(asset)
        if row is None:
            # M1 hadd 420 (2026-12-29, chart live signal stale):
            # 300 ki hadd par forming candle nikal kar band
            # candles 299 hi rehti thin, signal gate ko store
            # se 300 kabhi milte hi nahi thay. Chart forming
            # sameet dikhata tha, signal purani history par
            # atka rehta tha (stale 3m).
            row = {"periods": {per: deque(
                        maxlen=420 if per == 60 else 300)
                        for per in _STORE_PERIODS},
                   "last_price": None, "last_tick_ts": 0.0,
                   "last_tick_arrival": 0.0, "payout": None,
                   "is_open": False, "active_feed_id": None,
                   "indicators": {}, "seen": {}, "candidates": []}
            self._pairs[asset] = row
        return row

    def mark_pair(self, asset, payout=None, is_open=None, feed_id=None):
        if not asset:
            return
        with self._lock:
            row = self._row(asset)
            pay = _finite_positive(payout)
            if pay is not None:
                row["payout"] = pay
            if is_open is not None:
                row["is_open"] = bool(is_open)
            if feed_id is not None:
                row["active_feed_id"] = feed_id

    def seed_candles(self, asset, candles, period=60, payout=None,
                     is_open=None, feed_id=None):
        """Seed sanitized history; invalid/outlier candles drop.

        Y-axis explosion guard (2026-12-29, USD/NGN 1405 par
        0/15000+ leak): cross-pair bar, 0/NaN/bool, high<low
        aur maujooda pair reference (last price / purani closes
        median) se FX/OTC +-5% (crypto/index +-15%) bahar ki
        OHLC bar kabhi store nahi
        hoti. Saaf candles candles.db me bhi mehfooz hoti hain.
        """
        per = _valid_period(period)
        if not asset or per is None:
            return 0
        with self._lock:
            row0 = self._pairs.get(asset) or {}
            reference = _finite_positive(row0.get("last_price"))
            if reference is None:
                buf0 = (row0.get("periods") or {}).get(per)
                closes0 = sorted(
                    c["close"] for c in buf0 or []
                    if _finite_positive(c.get("close")))
                if closes0:
                    reference = closes0[len(closes0) // 2]
        # Future buckets wedge the pair (every real tick then
        # looks stale); only the forming bucket may be ahead.
        horizon = time.time() + per
        raw = [r for r in candles or []
               if isinstance(r, dict)
               and 0 < _store_sec(r.get("time")) <= horizon]
        try:
            import candle_db
            rows = candle_db.sanitize_candles(
                asset, raw, per, reference)
            # Re-check whatever the DB sanitizer returned: a
            # corrupt/future row must not resurrect via merge.
            rows = _sanitize_series(asset, rows, per, reference)
        except Exception:
            # candle_db na mile to bhi candles khamoshi se na
            # giren: wahi 5%/15% median guard yahin chalega,
            # asal jump par permanent drop bhi nahi hoga.
            dedup = {}
            for r in _sanitize_series(asset, raw, per, reference):
                dedup[int(r["time"])] = r
            rows = [dedup[k] for k in sorted(dedup)]
        with self._lock:
            row = self._row(asset)
            buf = row["periods"][per]
            # Existing cache is re-sanitized too: merging must
            # not resurrect a corrupt bucket already in store.
            existing = _sanitize_series(asset, list(buf), per)
            merged = {int(c["time"]): c for c in existing}
            for r in rows:
                merged[int(r["time"])] = r
            buf.clear()
            buf.extend(merged[k]
                       for k in sorted(merged)[-buf.maxlen:])
            pay = _finite_positive(payout)
            if pay is not None:
                row["payout"] = pay
            if is_open is not None:
                row["is_open"] = bool(is_open)
            if feed_id is not None:
                row["active_feed_id"] = feed_id
            if rows and row["last_price"] is None:
                row["last_price"] = rows[-1]["close"]
            self._indicators_locked(row)
            count = len(buf)
        _persist_candles(asset, rows, per)
        return count

    def _indicators_locked(self, row):
        closes = [c["close"] for c in row["periods"][60]][-80:]
        if len(closes) < 15:
            return
        def ema(n):
            k = 2.0 / (n + 1)
            v = closes[0]
            for c in closes[1:]:
                v = c * k + v * (1 - k)
            return v
        gains = losses = 0.0
        for a, b in zip(closes[-15:-1], closes[-14:]):
            d = b - a
            gains += max(d, 0.0)
            losses += max(-d, 0.0)
        rsi = (50.0 if gains == 0 else 100.0) if losses == 0 \
            else 100 - 100 / (1 + gains / losses)
        row["indicators"] = {"ema20": ema(20), "ema50": ema(50),
                             "rsi14": rsi,
                             "trend": "up" if ema(20) > ema(50) else "down"}

    def put_tick(self, asset, ts, price, feed_id=None, arrival=None):
        """Fastest-feed-first dedupe + sanitizer, O(1) candle update."""
        if not asset or isinstance(price, bool):
            return False
        ts = _store_sec(ts)
        price = _finite_positive(price)
        if not ts or price is None:
            return False
        try:
            arrival = time.time() if arrival is None \
                else float(arrival)
        except (TypeError, ValueError, OverflowError):
            return False
        if not math.isfinite(arrival):
            return False
        # Future tick (beyond broker clock skew) wedges the
        # pair: every real tick after it looks stale.
        if ts > arrival + _FUTURE_TICK_S:
            return False
        with self._lock:
            row = self._row(asset)
            key = (round(ts, 3), price)
            if key in row["seen"]:
                return False
            if ts < row["last_tick_ts"] - 0.001:
                return False  # stale out-of-order, fastest already won
            last = _finite_positive(row["last_price"])
            if last and abs(price - last) / last > 0.12:
                confirmed, cand = _glitch_confirmed(
                    row["candidates"], price, ts, arrival)
                row["candidates"] = cand
                if not confirmed:
                    return False
            row["seen"][key] = arrival
            if len(row["seen"]) > 2000:
                for old in sorted(row["seen"],
                                  key=row["seen"].get)[:1000]:
                    row["seen"].pop(old, None)
            row["candidates"] = []
            new_m1 = False
            for per, buf in row["periods"].items():
                bucket = int(ts // per) * per
                if buf and int(buf[-1]["time"]) == bucket:
                    cur = buf[-1]
                    # Corrupt cached extremes/open must not be
                    # resurrected by every live tick merge.
                    if not all(_finite_positive(cur.get(k))
                               for k in ("open", "high", "low")) \
                            or cur["high"] / cur["low"] > 1.12:
                        cur["open"] = _finite_positive(
                            cur.get("open")) or price
                        cur["high"] = max(cur["open"], price)
                        cur["low"] = min(cur["open"], price)
                    cur["close"] = price
                    cur["high"] = max(cur["high"], price)
                    cur["low"] = min(cur["low"], price)
                elif not buf or bucket > int(buf[-1]["time"]):
                    open_price = price  # asal pehla tick, gap-open nahi
                    candle = {"time": float(bucket),
                              "open": open_price,
                              "high": max(open_price, price),
                              "low": min(open_price, price),
                              "close": price}
                    if per == 60 and ts - bucket > 20:
                        # Bucket ke beech se tick shuru hua:
                        # chart par dikhegi, lekin adhoori
                        # OHLC signal ki band candle nahi
                        # banegi jab tak broker history/sync
                        # usay mukammal na kar de.
                        candle["partial"] = True
                    buf.append(candle)
                    if per == 60:
                        new_m1 = True
            row["last_price"] = price
            row["last_tick_ts"] = max(row["last_tick_ts"], ts)
            if new_m1 and len(row["periods"][60]) >= 2:
                # Band hui candle DB me mehfooz (async, tick
                # kabhi nahi rukta); forming har tick par nahi.
                _persist_candles(
                    asset, [dict(row["periods"][60][-2])], 60,
                    source="tick")
            row["last_tick_arrival"] = arrival
            if feed_id is not None:
                row["active_feed_id"] = feed_id
            if new_m1:
                self._indicators_locked(row)
            return True

    def get_closed_candles(self, asset, min_candles=60, period=60,
                           now=None):
        """Fresh closed candles from store, else None (no stale signal)."""
        per = _valid_period(period)
        if per is None:
            return None
        try:
            now = time.time() if now is None else float(now)
            need = int(min_candles)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(now) or need < 1:
            return None
        bucket = int(now // per) * per
        with self._lock:
            row = self._pairs.get(asset)
            if not row:
                return None
            candles = [dict(c) for c in row["periods"][per]
                       if c["time"] < bucket
                       and not c.get("partial")
                       and c["time"] + per <= now + 2.5]
        # Signal series must be contiguous: a gap in the middle
        # silently distorts every indicator. Only the unbroken
        # tail ending at the newest candle counts.
        tail = []
        expect = None
        for candle in reversed(candles):
            if expect is not None and int(candle["time"]) != expect:
                break
            tail.append(candle)
            expect = int(candle["time"]) - per
        candles = tail[::-1]
        if len(candles) < need:
            return None
        newest_bucket = int(candles[-1]["time"] // per) * per
        if newest_bucket < bucket - 2 * per:
            return None
        return candles

    def sync_candle(self, asset, candle, period=60):
        """Broker candle-generated merge: open hist, extremes max/min,
        close live. Invalid/0/cross-asset candle kabhi store me nahi."""
        if not asset or not isinstance(candle, dict):
            return None
        per = _valid_period(period)
        if per is None:
            return None
        for _key in ("asset", "symbol", "pair"):
            _other = candle.get(_key)
            if _other and str(_other).upper().replace("/", "") \
                    .replace("-", "") != str(asset).upper() \
                    .replace("/", "").replace("-", ""):
                return None  # doosre pair ki candle, kabhi nahi
        sec = _store_sec(candle.get("time"))
        o = _finite_positive(candle.get("open"))
        c = _finite_positive(candle.get("close"))
        if o is None or c is None:
            return None
        h = _finite_positive(candle.get(
            "high", candle.get("max", max(o, c))))
        l = _finite_positive(candle.get(
            "low", candle.get("min", min(o, c))))
        if not sec or h is None or l is None or h < l:
            return None
        bucket = int(sec // per) * per
        if bucket > time.time() + per:
            return None  # future candle wedges the pair
        with self._lock:
            row = self._row(asset)
            buf = row["periods"][per]
            cur = next((x for x in buf
                        if int(x["time"]) == bucket), None)
            last = _finite_positive(row["last_price"])
            _ref = last or c
            _cap = _deviation_cap(asset)
            # Corrupt sync open (e.g. 999) must not fail the
            # deviation check when merging into a bucket whose
            # real open we already hold: the merged candle
            # keeps the stored open, so only the values that
            # actually enter the merge are deviation-checked.
            cur_open = _finite_positive(cur.get("open")) \
                if cur else None
            if cur_open is not None and abs(cur_open - _ref) / _ref > _cap:
                cur_open = None  # cached open itself is corrupt
            open_used = cur_open if cur_open is not None else o
            checked = [open_used, h, l, c]
            jumped = False
            if any(abs(v - _ref) / _ref > _cap for v in checked):
                # Genuine jump with no ticks: three distinct
                # buckets at a consistent new level confirm it,
                # instead of rejecting the new level forever.
                cand = [x for x in row.get("sync_candidates", [])
                        if time.time() - x[2] <= 180.0
                        and x[1] != bucket]
                cand = (cand + [(c, bucket, time.time())])[-3:]
                row["sync_candidates"] = cand
                closes = [x[0] for x in cand]
                if len(cand) < 3 or \
                        max(closes) / min(closes) > 1.02 or \
                        any(abs(v - c) / c > _cap
                            for v in (h, l)):
                    return None  # spike leak Y-axis na phailaye
                row["sync_candidates"] = []
                _ref = c
                jumped = True
            if not jumped and _cap <= 0.05 and per <= 60 and \
                    (max(h, open_used, c)
                     - min(l, open_used, c)) / c > 0.03:
                return None  # M1 range 3% se zyada FX par corrupt
            if cur is not None:
                # Open hist wala hi; sync open extremes me nahi,
                # warna ghalat open wick ko shoot kar dega.
                # Corrupt cached extremes are dropped, not
                # resurrected by the merge.
                extremes = [v for v in (
                    _finite_positive(cur.get("high")),
                    _finite_positive(cur.get("low")))
                    if v is not None
                    and abs(v - _ref) / _ref <= _cap]
                merged = {"time": float(bucket),
                          "open": open_used,
                          "high": max(extremes + [h, open_used, c]),
                          "low": min(extremes + [l, open_used, c]),
                          "close": c, "partial": False}
                cur.update(merged)
            else:
                if buf and bucket < int(buf[-1]["time"]):
                    return None
                merged = {"time": float(bucket), "open": o,
                          "high": max(h, o, c),
                          "low": min(l, o, c),
                          "close": c, "partial": False}
                buf.append(merged)
            # Only the newest bucket may move last_price: an
            # older sync must not regress the live price.
            if not buf or bucket >= int(buf[-1]["time"]):
                row["last_price"] = c
            out = dict(merged)
        _persist_candles(asset, [out], per, source="sync")
        return out

    def get_snapshot(self, asset, period=60, min_candles=20):
        """Instant chart snapshot from memory; None if cold (<20)."""
        per = _valid_period(period)
        if per is None:
            return None
        try:
            need = int(min_candles)
        except (TypeError, ValueError, OverflowError):
            return None
        if need < 0:
            return None
        with self._lock:
            row = self._pairs.get(asset)
            if not row:
                return None
            candles = [dict(c) for c in row["periods"][per]]
            if len(candles) < need:
                return None
            return {"asset": asset, "period": per,
                    "candles": candles,
                    "last_price": row["last_price"],
                    "last_tick_ts": row["last_tick_ts"],
                    "payout": row["payout"],
                    "is_open": row["is_open"]}

    def is_warm(self, asset, now=None):
        try:
            now = time.time() if now is None else float(now)
        except (TypeError, ValueError, OverflowError):
            return False
        if not math.isfinite(now):
            return False
        with self._lock:
            row = self._pairs.get(asset)
            if not row:
                return False
            return (len(row["periods"][60]) >= _STORE_WARM_MIN_CANDLES
                    and row["last_tick_arrival"]
                    and -_FUTURE_TICK_S < now - row["last_tick_arrival"] < 5.0)

    def status(self, now=None):
        try:
            now = time.time() if now is None else float(now)
        except (TypeError, ValueError, OverflowError):
            now = time.time()
        if not math.isfinite(now):
            now = time.time()
        pairs = {}
        warm = 0
        with self._lock:
            for asset, row in self._pairs.items():
                age_ms = int(max(0.0, now - row["last_tick_arrival"])
                             * 1000) if row["last_tick_arrival"] else None
                is_warm = (len(row["periods"][60])
                           >= _STORE_WARM_MIN_CANDLES
                           and age_ms is not None and age_ms < 5000)
                warm += 1 if is_warm else 0
                pairs[asset] = {
                    "warm": bool(is_warm),
                    "candle_count": len(row["periods"][60]),
                    "last_price": row["last_price"],
                    "last_tick_age_ms": age_ms,
                    "payout": row["payout"], "is_open": row["is_open"],
                    "active_feed_id": row["active_feed_id"],
                    "indicators": dict(row["indicators"])}
        return {"total_pairs": len(pairs), "warm_pairs": warm,
                "pairs": pairs}


MARKET_STORE = MarketDataStore()

# Candle DB (2026-12-29, Samran): asal candles SAMRAN_DATA_DIR/
# candles.db me mehfooz, app khulte hi hydrate. Env na ho
# (desktop test) to DB band, koi side-effect nahi. Login/
# session files is se kabhi nahi chhooti.
_DB_HYDRATED = [False]
_GAP_CLAIM = {}
_GAP_STATE_CACHE = {}


def _candle_db():
    if not os.environ.get("SAMRAN_DATA_DIR"):
        return None
    try:
        import candle_db
        return candle_db.get_db()
    except Exception:
        return None


def _persist_candles(asset, candles, period=60, source="feed",
                     reference=None):
    db = _candle_db()
    if db is not None and candles:
        try:
            db.upsert_async(asset, candles, period, source,
                            reference)
        except Exception:
            pass


def hydrate_store_from_db():
    """Startup: DB candles memory store me, broker fetch se pehle."""
    if _DB_HYDRATED[0]:
        return 0
    db = _candle_db()
    if db is None:
        return 0
    _DB_HYDRATED[0] = True
    total = 0
    try:
        for asset in db.assets(60):
            rows = db.get_candles(asset, 60, limit=420)
            if rows:
                MARKET_STORE.seed_candles(asset, rows, period=60)
                total += len(rows)
        db.cleanup()
    except Exception:
        pass
    return total


def shard_pairs(pairs, feed_ids):
    """Even primary shards; high-payout pairs get a backup feed.

    pairs: {asset: row} or [(asset, payout)]. Deterministic:
    payout desc, round-robin primary, backup = next feed for
    payout >= 85 (or top 10) when >= 2 feeds are live.
    Returns {feed_id: [assets]}, {asset: {primary, backup}}.
    """
    feeds = []
    for f in feed_ids or []:
        if f and f not in feeds:
            feeds.append(f)
    raw_items = []
    if isinstance(pairs, dict):
        raw_items = [(a, _finite_positive(r.get("payout")))
                     for a, r in pairs.items()
                     if a and isinstance(r, dict) and r.get("open")]
    else:
        for entry in pairs or []:
            try:
                asset, payout = entry
            except (TypeError, ValueError):
                continue
            if asset:
                raw_items.append(
                    (asset, _finite_positive(payout)))
    # NaN payout would poison the sort; duplicate assets keep
    # only their best payout instead of two shard slots.
    best = {}
    for asset, payout in raw_items:
        if payout is not None and payout > best.get(asset, 0):
            best[asset] = payout
    items = sorted(best.items(), key=lambda x: (-x[1], str(x[0])))
    shards = {f: [] for f in feeds}
    owners = {}
    if not feeds:
        return shards, owners
    for i, (asset, payout) in enumerate(items):
        primary = feeds[i % len(feeds)]
        backup = None
        if len(feeds) >= 2 and (payout >= 85 or i < 10):
            backup = feeds[(i + 1) % len(feeds)]
        owners[asset] = {"primary": primary, "backup": backup,
                         "payout": payout}
        shards[primary].append(asset)
        if backup:
            shards[backup].append(asset)
    return shards, owners


def market_status():
    try:
        return _market_status()
    except Exception:
        out = MARKET_STORE.status()
        out["healthy_feeds"] = 0
        return out


def _market_status():
    out = MARKET_STORE.status()
    live = live_feed_clients()
    out["healthy_feeds"] = len(live)
    _ds = data_source_state()
    out["data_source"] = _ds["data_source"]
    out["data_source_message"] = _ds["message"]
    out["ticks_per_second"] = round(sum(
        float((_WORKERS.get(a) or {}).get("ticks_per_second") or 0)
        for a, _c in live), 1)
    shards, owners = shard_pairs(discovered_assets(),
                                 [a for a, _c in live])
    out["shards"] = {k: len(v) for k, v in shards.items()}
    out["owners"] = owners
    return out


def _seed_store_from_warm(qb, asset, feed_id=None):
    try:
        raw = ((getattr(qb, "_WARM_CANDLES", None) or {})
               .get(asset) or {}).get("raw") or []
        try:
            row = discovered_assets().get(asset) or {}
        except Exception:
            row = {}  # discovery na mile to bhi candles seed hon
        return MARKET_STORE.seed_candles(
            asset, raw, payout=row.get("payout"),
            is_open=row.get("open"), feed_id=feed_id)
    except Exception:
        return 0


def _invalidate_gap_cache(asset):
    for key in [k for k in _GAP_STATE_CACHE
                if k == asset or (isinstance(k, tuple)
                                  and k and k[0] == asset)]:
        _GAP_STATE_CACHE.pop(key, None)


def _chart_gap_state(asset, period=60, now=None):
    """(gaps, contiguous_count) memory+DB merged series par."""
    per = _valid_period(period)
    if per is None:
        return [], 0, []
    try:
        now = time.time() if now is None else float(now)
    except (TypeError, ValueError, OverflowError):
        now = time.time()
    if not math.isfinite(now):
        now = time.time()
    _cached = _GAP_STATE_CACHE.get((asset, per))
    if _cached and 0 <= now - _cached[0] < 60:
        return _cached[1]
    rows = {}
    db = _candle_db()
    if db is not None:
        try:
            for r in db.get_candles(asset, per, limit=420) or []:
                if isinstance(r, dict) and _store_sec(r.get("time")):
                    rows[int(_store_sec(r["time"]) // per) * per] = r
        except Exception:
            pass
    snap = MARKET_STORE.get_snapshot(asset, per, min_candles=1)
    for r in (snap or {}).get("candles") or []:
        if isinstance(r, dict) and _store_sec(r.get("time")):
            rows[int(_store_sec(r["time"]) // per) * per] = r
    merged = _sanitize_series(
        asset, [rows[k] for k in sorted(rows)], per)
    try:
        import candle_db
        gaps = candle_db.find_gaps(merged, per, now=now)
        contiguous = len(candle_db.contiguous_tail(merged, per))
    except Exception:
        gaps = []
        contiguous = 0
        expect = None
        for candle in reversed(merged):
            if expect is not None and int(candle["time"]) != expect:
                break
            contiguous += 1
            expect = int(candle["time"]) - per
    out = (gaps, contiguous, merged)
    _GAP_STATE_CACHE[(asset, per)] = (now, out)
    return out


async def _gap_fill_chart(qb, client, account_id, asset):
    """Chart khulte hi missing buckets broker se bharo.

    Latest 200 me gap ho ya contiguous 120 se kam, to feed
    account se 200-candle snapshot, sanitize+DB+store merge
    bucket ke hisaab se. Nakli candle kabhi nahi; broker na
    de to khaali slot waisa hi rahega. Ek asset par 30s me
    ek hi koshish, main account kabhi nahi.
    """
    now = time.time()
    gaps, contiguous, _merged = _chart_gap_state(asset, 60, now)
    if not gaps and contiguous >= 120:
        return []  # no fetch needed: claim not consumed
    with _PUBLISH_LOCK:
        if now - _GAP_CLAIM.get(asset, 0) < 30:
            return []
        _GAP_CLAIM[asset] = now
    got = await _fetch_feed_candles(qb, client, asset, False, 8,
                                    wait=False, count=200)
    if got is None:
        with _PUBLISH_LOCK:
            _GAP_CLAIM.pop(asset, None)
        return []
    _seed_store_from_warm(qb, asset, account_id)
    _invalidate_gap_cache(asset)
    gaps2, contiguous2, merged2 = _chart_gap_state(asset, 60)
    return merged2


async def _subscribe_shard(client, account_id, worker, stop):
    """Paced background tick subscriptions for this feed's shard.

    Direct instruments/update (api.subscribe_realtime_candle)
    so chart follow/current_asset is never disturbed. Rebalance
    every 15s as feeds join/leave; silent pair >12s soft
    re-subscribe. Main account never runs this.
    """
    subscribed = set()
    last_resub = {}
    api = getattr(client, "api", None)
    subscribe = getattr(api, "subscribe_realtime_candle", None)
    unsubscribe = getattr(api, "unsubscribe_realtime_candle", None)
    if subscribe is None:
        return
    try:
        while not stop.is_set():
            try:
                live_ids = [a for a, _c in live_feed_clients()]
                if account_id not in live_ids:
                    live_ids.append(account_id)
                discovered = discovered_assets()
                for asset, row in discovered.items():
                    if isinstance(row, dict):
                        MARKET_STORE.mark_pair(
                            asset, payout=row.get("payout"),
                            is_open=row.get("open"))
                shards, _owners = shard_pairs(discovered, live_ids)
                wanted = set(shards.get(account_id) or [])
                for asset in sorted(subscribed - wanted):
                    if unsubscribe is not None:
                        try:
                            await asyncio.wait_for(unsubscribe(asset),
                                                   timeout=3)
                        except Exception:
                            pass
                    subscribed.discard(asset)
                for asset in sorted(wanted - subscribed):
                    if stop.is_set():
                        break
                    try:
                        await asyncio.wait_for(subscribe(asset, 60),
                                               timeout=5)
                        track = getattr(api, "_track_subscription", None)
                        if track is not None:
                            track("candle", asset, 60)
                        subscribed.add(asset)
                    except Exception:
                        pass
                    await asyncio.sleep(_SUBSCRIBE_PACE_S)
                worker["subscribed_pairs"] = len(subscribed)
                now = time.time()
                status = MARKET_STORE.status(now)["pairs"]
                for asset in list(subscribed):
                    age = (status.get(asset) or {}).get("last_tick_age_ms")
                    if age is not None and age > _PAIR_STALE_SOFT_S * 1000 \
                            and now - last_resub.get(asset, 0) > 30:
                        last_resub[asset] = now
                        try:
                            if unsubscribe is not None:
                                await asyncio.wait_for(unsubscribe(asset),
                                                       timeout=3)
                            await asyncio.wait_for(subscribe(asset, 60),
                                                   timeout=5)
                        except Exception:
                            pass
                        await asyncio.sleep(_SUBSCRIBE_PACE_S)
            except Exception:
                pass
            waited = 0.0
            while not stop.is_set() and waited < _REBALANCE_S:
                await asyncio.sleep(1.0)
                waited += 1.0
    finally:
        # Stop/reconnect must not leave subscriptions behind
        # on the old client.
        if unsubscribe is not None:
            for asset in list(subscribed):
                try:
                    await asyncio.wait_for(
                        unsubscribe(asset), timeout=2)
                except Exception:
                    pass
        worker["subscribed_pairs"] = 0

def _qb():
    import quotex_bot
    return quotex_bot


def _root():
    qb = _qb()
    base = getattr(qb, "DATA_DIR", None) or getattr(qb, "BASE_DIR", ".")
    path = os.path.join(str(base), "feed_accounts")
    os.makedirs(path, exist_ok=True)
    try:
        os.chmod(path, 0o700)  # passwords live under here
    except OSError:
        pass
    return path


def _atomic_write(path, write_fn, mode=0o600):
    """Write via a private tmp file created 0600 from birth.

    chmod-after-write left a window where the credential file
    was world-readable, and os.replace of a default-mode tmp
    downgraded an existing 0600 session file. The tmp name is
    per-process/thread so concurrent writers cannot clobber
    each other's tmp file either.
    """
    tmp = "%s.tmp.%d.%d" % (path, os.getpid(),
                            threading.get_ident())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            write_fn(f)
            f.flush()
            os.fsync(f.fileno())
        try:
            os.chmod(tmp, mode)
        except OSError:
            pass
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    try:
        os.chmod(path, mode)
    except OSError:
        pass


def _store_path():
    return os.path.join(_root(), "accounts.json")


def _repair_rows(rows):
    """One unique id per account, always derived from its email.

    An old store with a duplicated/missing id would make one
    On/Off button address two accounts (and share one worker).
    Repairing the id from the email keeps every account's toggle,
    worker and session folder separate. Returns (rows, changed).
    """
    out = []
    seen = set()
    changed = False
    for row in rows or []:
        if not isinstance(row, dict) or not row.get("email"):
            changed = True
            continue
        # Email normalized once, here: Foo@X and foo@x are one
        # account, and the session key must not orphan on case.
        email = str(row["email"]).strip().lower()
        account_id = _account_id(email)
        if row.get("id") != account_id or row.get("email") != email:
            row = dict(row)
            row["id"] = account_id
            row["email"] = email
            changed = True
        if account_id in seen:
            changed = True
            continue
        seen.add(account_id)
        out.append(row)
    return out, changed


# Optimize (2026-12-27): the store file was read + parsed on every
# feed_configured()/list call. Cache the parsed rows keyed by the
# file's mtime+size; callers always get copies, so a toggle mutating
# its row can never corrupt the cache, and an external edit is seen
# on the next call through the changed stamp.
_STORE_CACHE = {}
_STORE_LOCK = threading.RLock()


def _load_store():
    """Saved rows; a corrupt store is preserved, never wiped.

    Returning [] for unparseable JSON meant the next save
    overwrote the file and every account was gone. The corrupt
    file is moved aside (0600) so a fresh store can start
    without destroying the original; if even that fails, raise
    instead of letting a caller save over it.
    """
    path = _store_path()
    with _STORE_LOCK:
        try:
            st = os.stat(path)
            stamp = (st.st_mtime_ns, st.st_size)
        except OSError:
            return []
        cached = _STORE_CACHE.get(path)
        if cached is not None and cached[0] == stamp:
            return [dict(row) for row in cached[1]]
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            rows = data.get("accounts") \
                if isinstance(data, dict) else None
            if not isinstance(rows, list):
                raise ValueError("accounts is not a list")
            repaired, _changed = _repair_rows(rows)
        except Exception:
            backup = "%s.corrupt.%d" % (path, int(st.st_mtime))
            n = 0
            while os.path.exists(backup):
                n += 1
                backup = "%s.corrupt.%d.%d" % (
                    path, int(st.st_mtime), n)
            try:
                os.replace(path, backup)
                os.chmod(backup, 0o600)
            except OSError:
                raise RuntimeError(
                    "Feed account store is corrupt and could "
                    "not be preserved; not overwriting it.")
            _STORE_CACHE.pop(path, None)
            return []
        _STORE_CACHE[path] = (stamp,
                              [dict(row) for row in repaired])
        return repaired


def _save_store(rows):
    path = _store_path()
    with _STORE_LOCK:
        _atomic_write(path, lambda f: json.dump(
            {"accounts": rows}, f))
        _STORE_CACHE.pop(path, None)


def _account_id(email):
    return hashlib.sha256(email.strip().lower().encode("utf-8")).hexdigest()[:12]


def _masked(email):
    email = str(email or "")
    if "@" not in email:
        return "***"
    name, domain = email.split("@", 1)
    head = name[:2] if len(name) > 2 else name[:1]
    return head + "***@" + domain


def _set_status(worker, status, error=None):
    worker["status"] = status
    worker["status_since"] = time.time()
    if error is not None:
        worker["error"] = error
        worker["last_error"] = error
        worker["last_error_at"] = time.time() if error else None


def _normalize_ssid(raw):
    """Extract a clean SSID token from bare token, quoted text, session=..., or Socket.IO auth frame."""
    text = str(raw or "").strip()
    if not text:
        return ""
    m = re.search(r'"session"\s*:\s*"([^"]+)"', text)
    if m:
        return m.group(1).strip()
    m = re.search(r"'session'\s*:\s*'([^']+)'", text)
    if m:
        return m.group(1).strip()
    m = re.match(r"^(?:session|ssid)\s*[:=]\s*(.+)$", text, flags=re.I)
    if m:
        text = m.group(1).strip()
    return text.strip().strip('"').strip("'").strip()


def _is_real_block_marker(text):
    """True only for genuine WAF/Cloudflare challenge/403/503 blocks (not bare CDN URLs)."""
    low = str(text or "").lower()
    return any(x in low for x in (
        "403", "503", "just a moment", "checking your browser",
        "cf-chl-", "challenge-platform", "cf-mitigated",
        "attention required! | cloudflare", "cloudflare ray id",
        "sorry, you have been blocked", "access denied",
        "access page", "blocked:"))


def _status_for_error(text):
    low = str(text or "").lower()
    if "captcha" in low or "turnstile" in low or "recaptcha" in low:
        return "captcha_required"
    if "otp" in low or "2fa" in low or "pin" in low:
        return "otp_required"
    if any(x in low for x in ("429", "rate limit", "rate_limited", "too many",
                              "error 1015", "try again later", "being rate limited")) \
            or _is_real_block_marker(low):
        return "blocked"
    if any(x in low for x in ("auth_failed", "invalid email",
                              "incorrect password", "wrong password", "password wrong",
                              "credentials do not match")):
        return "auth_failed"
    return "error"


def _mirror_host(row, attempt):
    # Last good host pehle, phir har nakami par agla mirror:
    # blocked domain dobara hammer nahi hota.
    hosts = list(_MIRROR_HOSTS)
    good = str((row or {}).get("last_good_host") or "").strip()
    if good in hosts:
        hosts = hosts[hosts.index(good):] + hosts[:hosts.index(good)]
    try:
        attempt = int(attempt or 0)
    except (TypeError, ValueError, OverflowError):
        attempt = 0
    return hosts[attempt % len(hosts)]


def _remember_good_host(account_id, host):
    if host not in _MIRROR_HOSTS:
        return
    try:
        with _STORE_LOCK:
            rows = _load_store()
            changed = False
            for r in rows:
                if r.get("id") == account_id and r.get("last_good_host") != host:
                    r["last_good_host"] = host
                    changed = True
            if changed:
                _save_store(rows)
    except Exception:
        pass


def _session_key(data, email):
    """Actual session.json key for email, case-insensitively.

    pyquotex keys sessions by the exact email it was given; a
    case change on re-add orphaned the saved token under the
    old key. Lookups match on the normalized email instead.
    """
    want = str(email or "").strip().lower()
    if not want or not isinstance(data, dict):
        return None
    for key in data:
        if str(key).strip().lower() == want:
            return key
    return None


def _edit_session(email, mutate):
    """mutate(data, key) under pyquotex session_lock, atomic 0600.

    Returns mutate's result; False when no session row exists.
    A corrupt session file is left untouched, never overwritten.
    """
    path = _session_file()
    lock = None
    try:
        from pyquotex.config import session_lock as lock
    except Exception:
        lock = None
    if lock is not None:
        lock.acquire()
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return False
        key = _session_key(data, email)
        if key is None:
            return False
        result = mutate(data, key)
        if result:
            _atomic_write(path, lambda f: json.dump(data, f))
        return result
    except Exception:
        return False
    finally:
        if lock is not None:
            lock.release()


def _remove_feed_session(email):
    """Removed account: its saved token/cookies go with it."""
    email = str(email or "").strip()
    if not email or email.lower() == _main_account_email():
        return False
    return bool(_edit_session(
        email, lambda data, key: data.pop(key, None) is not None))


def _clear_poisoned_cookies(email):
    """403/429 par sirf __cf_bm/laravel_session saaf; token mehfooz."""
    email = str(email or "").strip()
    if not email or email.lower() == _main_account_email():
        return False

    def _mutate(data, key):
        row = data.get(key)
        if not isinstance(row, dict):
            return False
        cookies = str(row.get("cookies") or "")
        kept = [p.strip() for p in cookies.split(";")
                if p.strip() and not p.strip().lower().startswith(
                    ("__cf_bm=", "laravel_session="))]
        row["cookies"] = "; ".join(kept) or None
        data[key] = row
        return True

    return bool(_edit_session(email, _mutate))


def _clear_pool_pause():
    _POOL_PAUSE_UNTIL[0] = 0.0
    try:
        os.remove(_pool_pause_file())
    except Exception:
        pass
    try:
        from pyquotex.network import login_guard
        login_guard.clear_cooldown()
    except Exception:
        pass


def _proxy_dict(url):
    url = str(url or "").strip()
    return {"http": url, "https": url} if url else None


async def _otp_callback(worker, message):
    """2FA PIN from the Feed card; never blocking input()."""
    loop = asyncio.get_running_loop()
    # A second callback must not overwrite the pending future:
    # the first waiter would hang until timeout and the PIN
    # would land on the wrong login attempt. Share it.
    future = worker.get("otp_future")
    if future is None or future.done() \
            or worker.get("otp_loop") is not loop:
        future = loop.create_future()
        worker["otp_loop"] = loop
        worker["otp_future"] = future
    _set_status(worker, "otp_required",
                "Enter the PIN sent to your email.")
    try:
        code = await asyncio.wait_for(future, timeout=_OTP_TIMEOUT_S)
    except asyncio.TimeoutError:
        raise RuntimeError("otp_required: PIN entry timed out.")
    finally:
        if worker.get("otp_future") is future:
            worker["otp_future"] = None
            worker["otp_loop"] = None
    return str(code or "").strip()


def _classify_feed_error(text):
    """Short English reason for a feed worker failure.

    The screen must never sit on a bare 'starting': blocked page,
    rate limit, rejected login and timeout each read differently
    and the worker retries after backoff (no login storm).
    """
    low = str(text or "").lower()
    if "captcha" in low or "turnstile" in low or "recaptcha" in low:
        return ("Quotex requires CAPTCHA on this login — paste "
                "SSID/Cookies from browser to connect.")
    if "otp" in low or "2fa" in low:
        return "PIN required. Enter the code sent to your email."
    if "429" in low or "rate limit" in low or "too many" in low:
        return "Rate limited. Waiting to retry."
    if _is_real_block_marker(low):
        detail = str(text or "")
        if "blocked:" in detail.lower():
            detail = re.split(r"blocked:\s*", detail, maxsplit=1, flags=re.I)[-1].strip()
        detail = re.sub(r"[A-Za-z0-9_\-]{24,}", "[hidden]", detail)
        detail = re.sub(r"\s+", " ", detail).strip()[:140]
        if detail and "sign-in page blocked" not in detail.lower():
            return f"{detail} Use SSID/Cookies to connect directly."
        if detail:
            return f"{detail.rstrip('.')} — use SSID/Cookies to connect directly."
        return "Sign-in page blocked — use SSID/Cookies to connect directly."
    if _is_dead_session_text(low):
        return "Session expired. Signing in again."
    if ("auth_failed" in low or "invalid email" in low
            or "incorrect password" in low or "wrong password" in low
            or "credentials do not match" in low):
        return "Invalid email or password."
    if "login_rejected" in low:
        # Broker ki asal wajah (HTTP + chhota excerpt) screen par,
        # ghalat-password ka label nahi.
        tail = str(text or "").split("login_rejected:", 1)[-1].strip()
        return tail[:180] or "Quotex rejected sign-in. Use SSID/Cookies."
    if "timeout" in low or "timed out" in low:
        return "Connection timed out. Waiting to retry."
    if "tick stale" in low or "tick stopped" in low:
        return "Feed tick stopped. Reconnecting."
    if "websocket" in low or "connection rejected" in low \
            or "connection lost" in low or "connection closed" in low:
        return "Feed connection lost. Reconnecting."
    # Asal wajah chhupao mat (Samran 2026-12-29): generic
    # "paused" se pata nahi chalta masla kya hai. Chhota
    # saaf excerpt dikhao, token jaisi value hata kar.
    tail = re.sub(r"[A-Za-z0-9_\-]{24,}", "[hidden]",
                  str(text or "").strip())
    tail = re.sub(r"\s+", " ", tail)[:160]
    return (tail + " Waiting to retry.") if tail else \
        "Feed paused. Waiting to retry."


def _is_dead_session_text(text):
    """True only when the saved session token is proven dead.

    A rejected websocket authorization means the stored token no
    longer works; it is not a wrong password and not a blocked
    sign-in page, and the fix is a fresh sign-in.
    """
    # Sirf asal authorization-reject / session-expired hi mara
    # token sabit karta hai. pyquotex connect() HAR websocket
    # nakami (429, network, server band) par ek hi generic
    # "Websocket connection rejected." deta hai; us par token
    # saaf karke foran fresh login karna hi waiting/429 loop ki
    # jad thi (board check 2026-12-28). Generic reject par
    # token mehfooz, backoff ke baad wahi session dobara lagega,
    # sign-in page chhooye baghair.
    low = str(text or "").lower()
    return ("authorization rejected" in low
            or "authorization/reject" in low
            or "session expired" in low)


def _connect_failure_text(connected, client=None):
    """Real failure reason from pyquotex connect().

    connect() returns (False, reason), but the websocket layer
    collapses every failure to a generic "Websocket connection
    rejected." while the real reason (authorization rejected,
    429, network) sits in api.state.websocket_error_reason.
    Reading it is what separates a dead token (fresh sign-in)
    from a rate limit (keep token, back off).
    """
    reason = ""
    if isinstance(connected, (list, tuple)) and len(connected) > 1:
        reason = str(connected[1] or "").strip()
    state = getattr(getattr(client, "api", None), "state", None)
    try:
        state_reason = str(getattr(
            state, "websocket_error_reason", "") or "").strip()
    except Exception:
        state_reason = ""
    # Asal pyquotex bartao (bytecode, 2026-12-28): authorization/
    # reject par bhi websocket_error_reason generic 'Websocket
    # connection rejected.' hi rehta hai; mara token ka asal
    # saboot auth_status=FAILED / check_rejected_connection hai.
    # Ye na parhne se mara session kabhi pehchana nahi jata tha
    # aur feed account waiting par atka rehta tha.
    auth_dead = False
    try:
        auth = getattr(state, "auth_status", None)
        auth_dead = bool(getattr(state, "check_rejected_connection",
                                 False)) or (
            auth is not None and (
                str(getattr(auth, "name", auth)).upper() == "FAILED"
                or str(getattr(auth, "value", auth)) == "-1"))
    except Exception:
        auth_dead = False
    if auth_dead and "authorization rejected" not in reason.lower():
        reason = (reason + " authorization rejected").strip()
    if state_reason and state_reason.lower() not in reason.lower():
        return (reason + " " + state_reason).strip() if reason \
            else state_reason
    return reason or "feed connection failed"


def _pool_pause_file():
    return os.path.join(_root(), "rate_limit.json")


def _note_pool_rate_limit(text, seconds=None):
    """Ek account rate-limit/block par: pool ke fresh login roko.

    Pause disk par bhi likha jata hai: app band karke dobara
    kholne par foran fresh sign-in block ko phir zinda kar
    deta tha (still rate limited ki jad). Sirf waqt likha hai,
    koi credential nahi. Main account bhi login_guard ke zariye
    wahi cooldown share karta hai."""
    if not _is_rate_limit_text(text):
        return False
    shared_wait = 0.0
    hint = None
    try:
        from pyquotex.network import login_guard
        hint = login_guard.extract_retry_after(text)
    except Exception:
        login_guard = None
    try:
        wait = float(seconds or 0)
    except (TypeError, ValueError, OverflowError):
        wait = 0.0
    if not math.isfinite(wait) or wait <= 0:
        wait = hint if (hint is not None and math.isfinite(hint) and hint > 0) else _POOL_PAUSE_S
    elif hint is not None and math.isfinite(hint) and hint > wait:
        wait = hint
    wait = min(_BACKOFF_MAX_S, max(_POOL_PAUSE_S, wait))
    if login_guard is not None:
        try:
            shared_wait = float(login_guard.record_rate_limit(text, seconds=wait) or 0.0)
        except Exception:
            shared_wait = 0.0
    wait = min(_BACKOFF_MAX_S, max(wait, shared_wait))
    _POOL_PAUSE_UNTIL[0] = max(_POOL_PAUSE_UNTIL[0], time.time() + wait)
    try:
        _atomic_write(_pool_pause_file(), lambda f: json.dump(
            {"until": _POOL_PAUSE_UNTIL[0]}, f))
    except Exception:
        pass
    return True


def _fresh_login_pause_until():
    """Seconds a fresh credential login must still wait (pool + main shared)."""
    until = _POOL_PAUSE_UNTIL[0]
    try:
        with open(_pool_pause_file(), "r", encoding="utf-8") as f:
            stored = float(json.load(f).get("until") or 0)
        if math.isfinite(stored):
            until = max(until, stored)
    except Exception:
        pass
    if not math.isfinite(until):
        until = 0.0
    now = time.time()
    # A corrupt/far-future stamp must not pause logins forever.
    if until - now > _BACKOFF_MAX_S * 2:
        until = 0.0
    remain = max(0.0, until - now)
    try:
        from pyquotex.network import login_guard
        remain = max(remain, float(login_guard.remaining_cooldown() or 0.0))
    except Exception:
        pass
    return min(_BACKOFF_MAX_S, remain)


def _session_file():
    """Asal pyquotex session file: DATA_DIR/session.json.

    pyquotex token yahan email-keyed rakhta hai (load_session /
    update_session), feed_accounts/<id>/session.json me kabhi
    nahi. Purana code ghalat file dekhta aur saaf karta tha:
    mara token har retry par wapas aata tha aur account waiting
    par atka rehta tha (2026-12-28, Samran: wahi masla aa raha
    hai)."""
    qb = _qb()
    base = getattr(qb, "DATA_DIR", None) or getattr(qb, "BASE_DIR", ".")
    return os.path.join(str(base), "session.json")


def _saved_token(email):
    try:
        with open(_session_file(), "r", encoding="utf-8") as f:
            data = json.load(f)
        key = _session_key(data, email)
        row = data.get(key) if key is not None else None
        return bool(isinstance(row, dict) and row.get("token"))
    except Exception:
        return False


def _login_needs_lock(email):
    """Fresh credential logins run one at a time; saved-session
    connects run in parallel.

    A saved session token skips the sign-in page entirely (direct
    websocket), so every saved feed account can connect the
    moment the app opens, even while another account is rate
    limited on a fresh login. Only an account with no saved
    token touches the sign-in page, and those stay serialized
    so parallel fresh logins cannot trip the block.
    """
    if _saved_token(email):
        return False
    # User ka diya SSID bhi sign-in bypass hai: pool pause/lock
    # ke peeche khada karna hi captcha wale account ko atkata tha.
    try:
        return not any(
            str(r.get("email") or "").strip().lower()
            == str(email or "").strip().lower() and r.get("ssid")
            for r in _load_store())
    except Exception:
        return True


def _is_rate_limit_text(text):
    low = str(text or "").lower()
    if any(k in low for k in (
        "429", "rate limit", "rate_limited", "too many",
        "error 1015", "try again later", "being rate limited",
    )):
        return True
    return _is_real_block_marker(low)


def _main_account_email():
    """Main (trade) account email, taake feed reset use na chhoye."""
    try:
        cfg = _qb().load_config()
        email = str(getattr(cfg, "email", "") or "").strip().lower()
        if email and email != "feed@stratex.local":
            return email
    except Exception:
        pass
    try:
        mobile = sys.modules.get("mobile_app")
        env = mobile.load_env() if mobile is not None else {}
        email = str((env or {}).get("QUOTEX_EMAIL") or "").strip().lower()
        if email and email != "feed@stratex.local":
            return email
    except Exception:
        pass
    return str(os.environ.get("QUOTEX_EMAIL") or "").strip().lower()


def _session_reset_due(text, generic_rejects, had_saved_token):
    """Feed session reset kab due hai (Samran 2026-12-28: session
    reset karo). Authorization-reject par foran. Generic websocket
    reject pehli dafa network bhi ho sakta hai, is liye reset nahi;
    saved token ke saath lagatar doosri dafa wahi mara session hai,
    ek bounded reset due hai. 429/block par kabhi nahi: token
    mehfooz, backoff ke baad wahi session dobara lagega."""
    if _is_rate_limit_text(text):
        return False
    if _is_dead_session_text(text):
        return True
    low = str(text or "").lower()
    return bool(had_saved_token and int(generic_rejects or 0) >= 2
                and ("websocket" in low or "connection rejected" in low))


def _reset_feed_session(email, text, force=False):
    """Reset only this feed account's saved session.

    Token + cookies sirf isi email ke reset hotay hain taake fresh
    retry sign-in se naya session banaye. Main account ka email ho
    to kabhi reset nahi, doosre feed account mehfooz, aur
    429/block par force par bhi token saaf nahi hota."""
    if _is_rate_limit_text(text):
        return False
    if not force and not _is_dead_session_text(text):
        return False
    email = str(email or "").strip()
    if not email or email.lower() == _main_account_email():
        return False

    def _mutate(data, key):
        row = data.get(key)
        if isinstance(row, dict):
            row["token"] = None
            row["cookies"] = None
            data[key] = row
        return True

    # pyquotex apna session_lock rakhta hai; usi ke andar saaf karo
    # taake kisi doosre account ka update_session is file ko
    # aadha likha na parhe / mara token wapas na likh de.
    return bool(_edit_session(email, _mutate))


def _clear_dead_feed_session(email, text):
    return _reset_feed_session(email, text)


# Data clear (Samran 2026-12-28, Android Settings > Storage se
# data clear): saare dead session aur purane saved login data ke
# saath remove hon, taake fresh login ho. Android app-private
# DATA_DIR to saaf kar deta hai, lekin saved login BASE_DIR/.env
# me aur purana session BASE_DIR/session.json me bacha reh sakta
# hai; wahi stale login/session pehle launch par wapas aa jata
# tha. Marker DATA_DIR me rehta hai: data clear par marker bhi
# gayab, is liye pehla launch fresh pehchana jata hai aur bache
# hue dead session / purane saved login saaf ho jate hain.
# Purani app ke upar install (upgrade) par marker pehli dafa
# banta hai lekin saved feed account / history maujood hon to
# kuch purge nahi hota, login mehfooz rehta hai.
_DATA_MARKER = ".stratex_data_marker"
_DATA_CLEAR_DONE = [False]
_USER_DATA_FILES = (
    "signal_results.json", "pasted_signals.json",
    "signal_settlements.json", "training_dataset.jsonl",
    "orphan_suspects.jsonl", "trades.csv", "trade_results.json",
)


def _data_dirs():
    qb = _qb()
    data = str(getattr(qb, "DATA_DIR", None)
               or getattr(qb, "BASE_DIR", "."))
    base = str(getattr(qb, "BASE_DIR", None) or data)
    return data, base


def _existing_install(data):
    """Upgrade wala purana data maujood hai to purge kabhi nahi."""
    try:
        with open(os.path.join(data, "feed_accounts", "accounts.json"),
                  "r", encoding="utf-8") as f:
            stored = json.load(f)
        rows = stored.get("accounts") if isinstance(stored, dict) \
            else stored
        if isinstance(rows, list) and any(
                isinstance(r, dict) and r.get("email") for r in rows):
            return True
    except Exception:
        pass
    for name in _USER_DATA_FILES:
        try:
            if os.path.getsize(os.path.join(data, name)) > 2:
                return True
        except Exception:
            continue
    return False


def _purge_cleared_data_leftovers():
    """Data clear ke baad bache dead session / purane login saaf.

    Sirf fresh launch par (marker gayab + purana user data nahi):
    DATA_DIR aur BASE_DIR ke session.json, legacy per-account
    session, stale rate-limit pause, aur .env ke saved Quotex
    login keys remove hotay hain; baqi settings mehfooz. Marker
    likh diya jata hai taake normal launch par saved login kabhi
    saaf na ho. Kabhi raise nahi karta."""
    if _DATA_CLEAR_DONE[0]:
        return False
    _DATA_CLEAR_DONE[0] = True
    try:
        data, base = _data_dirs()
        os.makedirs(data, exist_ok=True)
        marker = os.path.join(data, _DATA_MARKER)
        if os.path.exists(marker):
            return False
        purged = False
        if not _existing_install(data):
            targets = [
                os.path.join(data, "session.json"),
                os.path.join(base, "session.json"),
                os.path.join(data, "login_rate_limit.json"),
                os.path.join(data, "feed_accounts", "rate_limit.json"),
                os.path.join(data, "feed_accounts", "accounts.json"),
            ]
            feed_root = os.path.join(data, "feed_accounts")
            try:
                for name in os.listdir(feed_root):
                    targets.append(os.path.join(
                        feed_root, name, "session.json"))
            except Exception:
                pass
            for path in targets:
                try:
                    if os.path.isfile(path):
                        os.remove(path)
                        purged = True
                except Exception:
                    continue
            _POOL_PAUSE_UNTIL[0] = 0.0
            # Purana saved login .env se: sirf Quotex login keys,
            # baqi settings (demo/amount waghera) mehfooz.
            for env_path in {os.path.join(base, ".env"),
                             os.path.join(data, ".env")}:
                try:
                    with open(env_path, "r", encoding="utf-8") as f:
                        lines = f.readlines()
                except Exception:
                    continue
                kept = [ln for ln in lines
                        if not ln.strip().startswith(
                            ("QUOTEX_EMAIL=", "QUOTEX_PASSWORD=",
                             "export QUOTEX_EMAIL=",
                             "export QUOTEX_PASSWORD="))]
                if len(kept) != len(lines):
                    try:
                        try:
                            _mode = os.stat(env_path).st_mode & 0o777
                        except OSError:
                            _mode = 0o600
                        _atomic_write(
                            env_path,
                            lambda f: f.writelines(kept),
                            mode=min(_mode, 0o600) or 0o600)
                        purged = True
                    except Exception:
                        continue
        try:
            with open(marker, "w", encoding="utf-8") as f:
                f.write("1\n")
        except Exception:
            pass
        return purged
    except Exception:
        return False


def _public(row):
    worker = _WORKERS.get(row.get("id")) or {}
    enabled = bool(row.get("enabled", True))
    status = (worker.get("status") if enabled else "off") \
        or ("off" if not enabled else "starting")
    error = worker.get("error") or ""
    # Waiting/blocked par asal retry waqt dikhao taake account atka na
    # lage: wajah wahi rehti hai, sirf countdown jud jata hai.
    if status in ("waiting", "blocked") and error:
        remain = float(worker.get("retry_at") or 0) - time.time()
        if remain > 1:
            mins = int(remain // 60)
            when = ("%dm %ds" % (mins, int(remain % 60))) if mins \
                else ("%ds" % int(math.ceil(remain)))
            error = error.replace("Waiting to retry.",
                                  "Retrying in " + when + ".")
            if "Retrying in" not in error:
                error = error + " Retrying in " + when + "."
    return {
        "id": row.get("id"),
        "email": _masked(row.get("email")),
        "enabled": enabled,
        "status": status,
        "error": error,
        "asset": worker.get("asset") or "",
        "lastTickAt": worker.get("last_tick_at"),
        "lastError": worker.get("last_error") or error,
        "lastErrorAt": worker.get("last_error_at"),
        "statusSince": worker.get("status_since"),
        "host": worker.get("host") or "",
        "ticksPerSecond": worker.get("ticks_per_second") or 0,
        "feedLatencyMs": worker.get("feed_latency_ms") or 0,
        "otpRequired": status == "otp_required",
    }


def _sec(v):
    if isinstance(v, bool):
        return 0.0
    try:
        v = float(v or 0)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if not math.isfinite(v):
        return 0.0
    return v / 1000.0 if v > 1e12 else v


def _clean_recent(rows, horizon=None):
    """Sanitized recent-tick rows; malformed rows drop, never crash."""
    out = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        sec = _sec(row.get("time"))
        price = _finite_positive(row.get("price"))
        if not sec or price is None:
            continue
        if horizon is not None and sec > horizon:
            continue
        out[(sec, price)] = row
    return [out[k] for k in sorted(out)][-50:]


def publish_tick(asset, state, account_id):
    """Publish a real tick only if it does not move the chart back.

    Server tick time decides order, not arrival time: with main +
    feed accounts the same tick arrives at slightly different
    moments, and an older server tick arriving later must never
    overwrite a newer price (chart jitter / wrong candle close).
    Arrival time only breaks ties. Recent ticks from every account
    merge (deduped) so forming high/low keep every real extreme.
    Nothing is mutated before every rejection check has passed:
    a rejected tick must not poison dedupe/last-valid/counts.
    """
    if not asset or not isinstance(state, dict):
        return False
    arrival = _sec(state.get("lastTickArrivalAt")
                   or state.get("lastTickAt"))
    server = _sec(state.get("lastTickAt"))
    # Phase 3 sanitizer: 0/NaN/inf/bool/cross-asset leak kabhi chart par nahi.
    price = _finite_positive(state.get("lastPrice"))
    if price is None or not arrival or not server:
        return False
    now = time.time()
    if server > arrival + _FUTURE_TICK_S \
            or arrival > now + _FUTURE_TICK_S:
        return False  # future tick wedges the pair
    if now - arrival > _FEED_FRESH_S:
        return False  # stale feed tick never becomes primary
    recent = _clean_recent(state.get("recent"), horizon=now + _FUTURE_TICK_S)
    qb = _qb()
    with _PUBLISH_LOCK:
        prev_feed = _FEED_TICK.get(asset) or {}
        prev_server = _sec(prev_feed.get("lastTickAt"))
        prev_arrival = _sec(prev_feed.get("lastTickArrivalAt")
                            or prev_feed.get("lastTickAt"))
        if prev_server and server < prev_server:
            return False
        if server == prev_server and arrival < prev_arrival:
            return False
        current = qb._TICK_STATE.get(asset) or {}
        cur_server = _sec(current.get("lastTickAt"))
        # Feed is primary. Main backup only wins when the feed tick
        # lags the main server tick by more than the lag budget
        # (feed effectively stale) — then honest fresher data shows.
        if (current.get("feedSource") != "feed"
                and cur_server and cur_server - server > _FEED_MAX_LAG_S):
            return False
        if (current.get("feedSource") == "feed"
                and price == current.get("lastPrice")
                and server == cur_server):
            return False
        # Phase 2 dedupe: fastest feed wins, duplicate baad wala drop.
        dedupe = _TICK_DEDUPE.get(asset) or {}
        key = (round(server, 3), price)
        if key in dedupe:
            return False
        last_valid, candidates = _LAST_VALID_PRICE.get(
            asset, (None, []))
        last_valid = _finite_positive(last_valid)
        if last_valid and abs(price - last_valid) / last_valid > 0.12:
            confirmed, candidates = _glitch_confirmed(
                candidates, price, server, arrival)
            _LAST_VALID_PRICE[asset] = (last_valid, candidates)
            if not confirmed:
                return False
        # All checks passed: only now mutate shared state.
        _LAST_VALID_PRICE[asset] = (price, [])
        dedupe = _TICK_DEDUPE.setdefault(asset, {})
        dedupe[key] = arrival
        if len(dedupe) > 2000:
            for old in sorted(dedupe, key=dedupe.get)[:1000]:
                dedupe.pop(old, None)
        worker = _WORKERS.get(account_id)
        if worker is not None:
            count, started = _TICK_COUNT.get(
                account_id, (0, time.time()))
            count += 1
            span = max(1.0, time.time() - started)
            worker["ticks_per_second"] = round(count / span, 1)
            worker["feed_latency_ms"] = max(
                0, int((arrival - server) * 1000)) \
                if arrival >= server else 0
            if span > 10:
                count, started = 0, time.time()
            _TICK_COUNT[account_id] = (count, started)
        feed_state = dict(prev_feed)
        feed_state.update(state)
        feed_state["lastPrice"] = price
        # Fast tick: nayi recent rows na hon to purani list
        # waisi hi rakho, har tick par 50-row sort na karo.
        if recent:
            feed_state["recent"] = _clean_recent(
                (prev_feed.get("recent") or []) + recent,
                horizon=now + _FUTURE_TICK_S)
        elif prev_feed.get("recent"):
            feed_state["recent"] = _clean_recent(
                prev_feed.get("recent"), horizon=now + _FUTURE_TICK_S)
        feed_state["feedSource"] = "feed"
        feed_state["feedAccountId"] = account_id
        _FEED_TICK[asset] = feed_state
        out = dict(current)
        out.update(feed_state)
        # Merge recent real ticks from all accounts, deduped, newest
        # last. When the shown tick already came from a feed
        # account, feed_state["recent"] is that same all-feed merge,
        # so merging again would only repeat the work every poll.
        if current.get("feedSource") != "feed":
            merged = _clean_recent(
                (current.get("recent") or [])
                + (feed_state.get("recent") or []),
                horizon=now + _FUTURE_TICK_S)
            if merged:
                out["recent"] = merged
        out["feedSource"] = "feed"
        out["feedAccountId"] = account_id
        qb._TICK_STATE[asset] = out
        MARKET_STORE.put_tick(asset, server, price,
                              feed_id=account_id, arrival=arrival)
        return True


def _claim_candle_fetch(asset, now):
    """One feed account per asset per minute fetches fallback candles.

    Feed accounts are the primary candle source: just after the
    boundary one feed account fetches the complete broker candle
    (chart correction window). Exactly one claim per asset per
    minute across all feed accounts, so no duplicate hammering
    and 429 risk stays low. Returns True for the claiming worker.
    """
    bucket = int(now // 60) * 60
    if not (3.0 <= now - bucket <= 20.0):
        return False
    with _PUBLISH_LOCK:
        if _CANDLE_CLAIM.get(asset) == bucket:
            return False
        _CANDLE_CLAIM[asset] = bucket
        # Keep the claim map tiny.
        for key in [k for k, v in _CANDLE_CLAIM.items()
                    if now - v > 180]:
            del _CANDLE_CLAIM[key]
    return True


def _release_candle_claim(asset, now):
    """Busy/failed fetch frees the claim for another feed."""
    bucket = int(now // 60) * 60
    with _PUBLISH_LOCK:
        if _CANDLE_CLAIM.get(asset) == bucket:
            _CANDLE_CLAIM.pop(asset, None)


def feed_tick_fresh(asset, now=None):
    """Freshest feed tick if it may stay primary, else None."""
    state = _FEED_TICK.get(asset)
    if not state:
        return None
    now = time.time() if now is None else now
    arrival = _sec(state.get("lastTickArrivalAt")
                   or state.get("lastTickAt"))
    if not arrival or now - arrival > _FEED_FRESH_S \
            or arrival - now > _FUTURE_TICK_S:
        return None
    return state


def live_feed_clients():
    """[(account_id, client)] for connected feed accounts."""
    out = []
    for account_id, worker in list(_WORKERS.items()):
        client = (worker or {}).get("client")
        if client is not None and worker.get("status") in ("live", "stale"):
            out.append((account_id, client))
    return out


def has_live_feed():
    return bool(live_feed_clients())


def data_source_state(main_logged_in=None):
    """Feed primary, main sirf conditional backup (2026-12-29).

    >=1 feed live -> "feed" (main par chart/signal subscription
    nahi). Zero feed live + main login -> "main_backup" (sirf
    on-demand chart/signal pair, all-pair warmer main par kabhi
    nahi). Dono offline -> "offline" asal wajah ke saath. Feed
    live hotay hi agli routing khud feed par wapas (handback):
    har faisla isi function se fresh hota hai, chipka state nahi.
    """
    if has_live_feed():
        return {"data_source": "feed", "healthy_feeds": len(live_feed_clients()),
                "message": ""}
    if main_logged_in is None:
        try:
            main_logged_in = bool(_main_account_email())
        except Exception:
            main_logged_in = False
    if main_logged_in:
        return {"data_source": "main_backup", "healthy_feeds": 0,
                "message": "Backup \u00b7 Main"}
    return {"data_source": "offline", "healthy_feeds": 0,
            "message": ("No active Feed or Main Account \u2014 connect a "
                        "Feed Account in Settings or sign in to Main Account")}


def feed_configured():
    """True when at least one enabled feed account is saved."""
    try:
        return any(row.get("enabled", True) for row in _load_store())
    except Exception:
        return False


def signal_clients():
    """Live feed clients, freshest tick first."""
    def _freshness(item):
        worker = _WORKERS.get(item[0]) or {}
        return _sec(worker.get("last_tick_at"))

    return [client for _account_id, client in
            sorted(live_feed_clients(), key=_freshness, reverse=True)]


def signal_client():
    """Freshest live feed client for signal data, or None."""
    clients = signal_clients()
    return clients[0] if clients else None


def _candle_sec(value):
    """Candle timestamp in seconds (broker may send ms), or None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    sec = float(value)
    if not math.isfinite(sec):
        return None
    if sec > 1e10:
        sec /= 1000.0
    return sec if sec > 1e9 else None


def _effective_min_candles(min_candles):
    """Hard floor 60: caller 300 maange to bhi 60 par signal."""
    if isinstance(min_candles, bool):
        return MIN_SIGNAL_CANDLES
    try:
        asked = int(min_candles)
    except (TypeError, ValueError, OverflowError):
        return MIN_SIGNAL_CANDLES
    if asked < 1:
        return MIN_SIGNAL_CANDLES
    return min(asked, MIN_SIGNAL_CANDLES)


def _feed_warm_candles(qb, asset, period=60, min_candles=60,
                       _orig=None):
    """Warm closed candles with bucket-true freshness.

    The old gate measured age from the newest closed candle's
    close and rejected anything over 75s. When the broker tail
    runs one bucket behind (chart tick live, last closed candle
    not in the list yet) that age is 60-120s all minute, so
    Generate said "fresh feed candles are not ready" while the
    chart ran fine. Freshness is a bucket question: the newest
    closed candle must be the last closed bucket, or exactly
    one bucket behind it. Two buckets behind is stale and
    still gives no signal. Millisecond timestamps are
    normalised first (the old age math read them as seconds
    and rejected every candle).
    """
    try:
        if _valid_period(period) != 60:
            return None
        min_candles = _effective_min_candles(min_candles)
        stored = MARKET_STORE.get_closed_candles(
            asset, min_candles=int(min_candles), period=60)
        if stored is not None:
            return stored
        warm = getattr(qb, "_WARM_CANDLES", None)
        raw = ((warm or {}).get(asset) or {}).get("raw") or []
        now = time.time()
        bucket = int(now // 60) * 60
        by_bucket = {}
        for row in raw:
            if not isinstance(row, dict):
                continue
            sec = _candle_sec(row.get("time"))
            if sec is None:
                continue
            if sec >= bucket or sec + 60 > now + 2.5:
                continue  # forming candle, never signal on it
            by_bucket[int(sec // 60) * 60] = dict(row, time=sec)
        # Chart live, signal stale 3m (2026-12-29 screenshot):
        # chart asal feed tick se band candle bana raha tha,
        # lekin signal sirf purani history raw parhta tha.
        # Wahi live tick wali band candles history ke aakhir
        # par merge karo (asal tick, nakli candle nahi);
        # adhoori partial bucket store pehle hi rokta hai.
        # candles.db merge: purani mehfooz candles raw ke
        # saath mil kar count barhati hain (270 raw + DB
        # history), taake floor/target dono qareeb hon.
        _db = _candle_db()
        if _db is not None:
            try:
                for row in _db.get_candles(asset, 60, limit=420):
                    sec = _candle_sec(row.get("time"))
                    if sec is None or sec >= bucket \
                            or sec + 60 > now + 2.5:
                        continue
                    by_bucket.setdefault(
                        int(sec // 60) * 60, dict(row, time=sec))
            except Exception:
                pass
        tail = MARKET_STORE.get_closed_candles(
            asset, min_candles=1, period=60, now=now) or []
        for row in tail:
            clean = {k: v for k, v in row.items()
                     if k != "partial"}
            by_bucket[int(clean["time"] // 60) * 60] = clean
        # Warm raw was unsanitized: 0/NaN/cross-pair rows and
        # mid-series gaps reached signal indicators. Sanitize
        # the merged series and keep only its contiguous tail.
        merged = _sanitize_series(
            asset, [by_bucket[k] for k in sorted(by_bucket)], 60)
        candles = []
        expect = None
        for candle in reversed(merged):
            if expect is not None \
                    and int(candle["time"]) != expect:
                break
            candles.append(candle)
            expect = int(candle["time"]) - 60
        candles = candles[::-1]
        if len(candles) < int(min_candles):
            if _orig and len(raw) < int(min_candles):
                return _orig(asset, period, min_candles)
            return None
        newest = max(c["time"] for c in candles)
        newest_bucket = int(newest // 60) * 60
        if newest_bucket < bucket - 120:
            return None  # two+ buckets behind: stale, no signal
        if now - (newest + 60) > 135:
            return None
        candles.sort(key=lambda c: c["time"])
        return candles
    except Exception:
        return None


def _warm_fresh(qb, asset, min_candles=None):
    try:
        return qb._warm_generate_candles(
            asset, 60,
            _SIGNAL_MIN_CANDLES if min_candles is None
            else _effective_min_candles(min_candles))
    except Exception:
        return None


_WARM_TARGET_CACHE = {}


def _warm_target_reached(qb, asset):
    """300 target asal count se; floor clamp isay na roke.

    Lag fix: warmer har round saare shard pairs par ye bulata
    tha aur har call DB merge (420 rows) kar sakti thi. 20s
    cache: candle count minute me ek dafa badalta hai, Generate
    ka rasta cache nahi parhta."""
    now = time.time()
    hit = _WARM_TARGET_CACHE.get(asset)
    if hit and now - hit[0] < 20:
        return hit[1]
    fresh = _warm_fresh(qb, asset)
    reached = (fresh is not None
               and len(fresh) >= _SIGNAL_TARGET_CANDLES)
    _WARM_TARGET_CACHE[asset] = (now, reached)
    return reached


def _fresh_candle_reason(qb, asset):
    """Short English reason fresh signal candles are not ready."""
    try:
        raw = ((getattr(qb, "_WARM_CANDLES", None) or {})
               .get(asset) or {}).get("raw") or []
        now = time.time()
        bucket = int(now // 60) * 60
        closed = []
        for row in raw:
            if not isinstance(row, dict):
                continue
            sec = _candle_sec(row.get("time"))
            if sec is not None and sec < bucket:
                closed.append(sec)
        # Wajah bhi merged series se: live tick tail taaza ho
        # to purani history ki bunyad par stale na kaho.
        tail = MARKET_STORE.get_closed_candles(
            asset, min_candles=1, period=60, now=now) or []
        closed.extend(float(row["time"]) for row in tail)
        closed = sorted({int(sec // 60) * 60 for sec in closed})
        if closed:
            newest_bucket = int(max(closed) // 60) * 60
            behind = (bucket - 60 - newest_bucket) // 60
            if behind >= 2:
                return ("Feed candles are stale (%dm old). "
                        "No signal on stale candles."
                        % int(behind + 1))
            if len(closed) < _SIGNAL_MIN_CANDLES:
                return ("Not enough fresh candles yet (%d/%d). "
                        "Try again in a moment."
                        % (len(closed), _SIGNAL_MIN_CANDLES))
    except Exception:
        pass
    return ("Fresh feed candles are not ready yet. "
            "No signal on stale candles.")


def _client_fetch_lock(client):
    """Per-client fetch lock, keyed by identity not bare id().

    A dead client's id() can be reused by a new client, which
    then inherited the old (possibly locked) lock. The entry
    holds a weakref and is dropped when the client dies; a
    reused id with a different live object gets a fresh lock.
    """
    key = id(client)
    with _FETCH_LOCKS_GUARD:
        entry = _FETCH_LOCKS.get(key)
        if entry is not None:
            ref, lock = entry
            if ref is None or ref() is client:
                return lock
        lock = threading.Lock()
        try:
            ref = weakref.ref(client)
        except TypeError:
            ref = None  # non-weakref-able: id entry, best effort
        _FETCH_LOCKS[key] = (ref, lock)
        if ref is not None:
            def _drop(_key=key, _ref=ref):
                with _FETCH_LOCKS_GUARD:
                    cur = _FETCH_LOCKS.get(_key)
                    if cur is not None and cur[0] is _ref:
                        _FETCH_LOCKS.pop(_key, None)
            weakref.finalize(client, _drop)
        return lock


async def _acquire_lock(lock, timeout):
    """Acquire a threading.Lock without blocking the loop.

    asyncio.to_thread(lock.acquire) leaked the lock when the
    queued fetch was cancelled: the thread kept waiting, later
    acquired, and nobody ever released. Polling non-blocking
    acquire means cancellation simply stops waiting.
    """
    deadline = time.time() + max(0.0, timeout)
    while True:
        if lock.acquire(blocking=False):
            return True
        left = deadline - time.time()
        if left <= 0:
            return False
        await asyncio.sleep(min(0.01, left))


async def _fetch_feed_candles(qb, client, asset, quick, timeout,
                              wait=True, count=340):
    """One candle-history fetch per feed client at a time.

    Warmer, boundary claim and a manual Generate all ask the
    same websocket for history; overlapping requests on one
    client answer stale/short or steal each other's reply,
    which is how a second Generate failed while a signal (and
    its warming) was running. Different clients still fetch in
    parallel. wait=False (background warming) skips instead of
    queueing behind a Generate.
    """
    try:
        timeout = float(timeout)
        count = int(count)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(timeout) or timeout <= 0:
        return None
    count = min(420, max(1, count))
    lock = _client_fetch_lock(client)
    # Busy client par poora timeout queue me na guzre: doosre
    # feed account parallel fetch kar rahe hain, wahi jeetega.
    # Timeout kul budget hai: lock intezar bhi usi me gina jaye,
    # warna lock ke baad doosra poora timeout deadline tor deta
    # tha aur fresh fetch beech me cancel ho jati thi.
    started = time.time()
    # Lock intezar poora budget na khaye: fetch ke liye kam
    # az kam 1.5s bacha kar rakho, warna warmer ke peeche
    # khari Generate bina fetch kiye stale error de deti thi.
    acquire_timeout = (max(0.05, min(3.0, timeout - 1.5))
                       if wait else 0.05)
    got = await _acquire_lock(lock, acquire_timeout)
    if not got:
        return None
    try:
        left = timeout - (time.time() - started)
        if left <= 0.2:
            return None
        return await asyncio.wait_for(
            qb.fetch_ohlc(client, asset, count=count, period=60,
                          quick=quick),
            timeout=left)
    finally:
        lock.release()


def _tail_lag_retryable(qb, asset):
    """True when fresh candles are plausibly seconds away.

    Right after a boundary (a signal just started running and
    the user generates the next one) the broker tail is one or
    two closed buckets behind for a few seconds, or the feed
    tick for this pair is live. Retrying briefly then is the
    difference between a signal and a fresh-feed error. A tail
    far behind stays stale: no retry, honest error.
    """
    now = time.time()
    if now % 60 < 15:
        return True
    if feed_tick_fresh(asset, now) is not None:
        return True
    try:
        raw = ((getattr(qb, "_WARM_CANDLES", None) or {})
               .get(asset) or {}).get("raw") or []
        times = [_candle_sec(row.get("time")) for row in raw
                 if isinstance(row, dict)]
        times = [t for t in times if t is not None]
        if not times:
            return False
        bucket = int(now // 60) * 60
        newest_bucket = int(max(times) // 60) * 60
        return bucket - 180 <= newest_bucket < bucket - 60
    except Exception:
        return False


def _schedule_history_topup(qb, asset, have):
    """60-299 candles: signal roke baghair background top-up.

    Ek asset par 60s me ek hi koshish, feed account se 420
    candle snapshot, store+DB seed. Main account kabhi nahi,
    signal is ka intezar kabhi nahi karta.
    """
    try:
        if int(have) >= _SIGNAL_TARGET_CANDLES:
            return False
        clients = signal_clients()[:1]
        if not clients:
            return False  # no client: claim not consumed
        loop = asyncio.get_running_loop()
        now = time.time()
        with _PUBLISH_LOCK:
            if now - _TOPUP_CLAIM.get(asset, 0) < 60:
                return False
            _TOPUP_CLAIM[asset] = now
    except Exception:
        return False

    async def _topup():
        try:
            got = await _fetch_feed_candles(
                qb, clients[0], asset, True, 5, wait=False,
                count=420)
            if got is not None:
                _seed_store_from_warm(qb, asset)
                _invalidate_gap_cache(asset)
            else:
                # Busy client consumed nothing: free the claim
                # so the next round/another feed can top up.
                with _PUBLISH_LOCK:
                    _TOPUP_CLAIM.pop(asset, None)
        except Exception:
            with _PUBLISH_LOCK:
                _TOPUP_CLAIM.pop(asset, None)

    task = loop.create_task(_topup())
    _ENSURE_BG_TASKS.add(task)
    task.add_done_callback(_ENSURE_BG_TASKS.discard)
    return True


async def _ensure_fresh_feed_candles(qb, asset):
    """Fresh closed candles for THIS pair, fetched right now.

    Every pair is warmed in the background, but a pair the user
    selects must never wait on that rotation: if its candles are
    not fresh yet, up to three live feed accounts fetch the pair
    in parallel (one history fetch per client at a time) and
    the first fresh result wins. A full multi-method fetch is
    the fallback. While another signal is running the user
    generates right after a boundary, when the broker tail is
    still a bucket or two behind: that tail-lag case retries
    a bounded number of rounds instead of failing at once with
    the fresh-feed error. Still stale after that = None, and
    the caller gives no signal — never a signal on stale
    candles, and never a fake one.
    """
    fresh = _warm_fresh(qb, asset)
    if fresh is not None:
        # 60-299: signal foran, 300 tak top-up peeche.
        _schedule_history_topup(qb, asset, len(fresh))
        return fresh
    # Khali feed pehle: warmer me busy client Generate ka
    # deadline kha jata tha jab ke doosra feed khali tha.
    # Ek hi fetch (Samran 2026-12-31): teen parallel fetch
    # Quotex rate limit laga deti thi signal generate par.
    clients = sorted(signal_clients()[:6],
                     key=lambda c: _client_fetch_lock(c).locked())[:1]
    if not clients:
        return None
    _ENSURE_ACTIVE[0] += 1
    deadline = time.time() + float(_ENSURE_DEADLINE_S)
    try:
        for round_no in range(max(1, int(_ENSURE_ROUNDS))):
            for quick, timeout in ((True, 3.0), (False, 3.0)):
                remaining = deadline - time.time()
                if remaining <= 0:
                    return _warm_fresh(qb, asset)
                # Race, gather nahi: pehla feed jo fresh candles
                # la de wahi jeet-ta hai. Dheeme client ka intezar
                # deadline kha kar stale error deta tha, halanke
                # fresh candles cache me aa chuki hoti thin.
                # Baqi fetch background me chalti rehti hai aur
                # warm cache taaza kar deti hai, cancel nahi hoti.
                pending = set()
                for client in clients:
                    task = asyncio.ensure_future(_fetch_feed_candles(
                        qb, client, asset, quick,
                        min(timeout, remaining), count=420))
                    _ENSURE_BG_TASKS.add(task)
                    task.add_done_callback(_ENSURE_BG_TASKS.discard)
                    pending.add(task)
                while pending:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        return _warm_fresh(qb, asset)
                    done, pending = await asyncio.wait(
                        pending, timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED)
                    if not done:
                        return _warm_fresh(qb, asset)
                    _seed_store_from_warm(qb, asset)
                    fresh = _warm_fresh(qb, asset)
                    if fresh is not None:
                        return fresh
            if round_no + 1 >= max(1, int(_ENSURE_ROUNDS)):
                break
            # Floor se kam lekin tail-lag ho to retry; 60+
            # fresh upar hi return ho chuka hota hai.
            if not _tail_lag_retryable(qb, asset) \
                    and _warm_fresh(qb, asset) is None:
                break
            await asyncio.sleep(max(0.0, float(_ENSURE_RETRY_S)))
            fresh = _warm_fresh(qb, asset)
            if fresh is not None:
                return fresh
        return _warm_fresh(qb, asset)
    finally:
        _ENSURE_ACTIVE[0] -= 1


# Optimize (2026-12-27): every feed worker's warm round and every
# Generate merged the pair list from all live clients again. One
# merge now serves all callers for 2 seconds (pair sync itself is
# 15s), and callers get a copy so nobody mutates the cached merge.
_DISCOVERED_CACHE = {}
_DISCOVERED_CACHE_S = 2.0


def discovered_assets(now=None):
    """Pairs + payout + open status merged from live feed accounts.

    Local instrument read per feed client (no login, no network
    hammering). A row with open+payout wins over a blank row.
    """
    try:
        now = time.time() if now is None else float(now)
    except (TypeError, ValueError, OverflowError):
        now = time.time()
    if not math.isfinite(now):
        now = time.time()
    cached = _DISCOVERED_CACHE.get("merged")
    if cached is not None and 0 <= now - cached[0] < _DISCOVERED_CACHE_S:
        return dict(cached[1])
    qb = _qb()
    merged = {}
    for _account_id, client in live_feed_clients():
        try:
            found = qb.discover_assets(client) or {}
        except Exception:
            found = {}
        for asset, row in found.items():
            if not isinstance(row, dict):
                continue
            prev = merged.get(asset) or {}
            prev_good = bool(prev.get("open")) and \
                _finite_positive(prev.get("payout")) is not None
            row_good = bool(row.get("open")) and \
                _finite_positive(row.get("payout")) is not None
            if row_good or not prev_good:
                merged[asset] = row
    _DISCOVERED_CACHE["merged"] = (now, merged)
    for _asset, _row in merged.items():
        if isinstance(_row, dict):
            MARKET_STORE.mark_pair(_asset, payout=_row.get("payout"),
                                   is_open=_row.get("open"))
    return dict(merged)


async def _warm_signal_round(qb, client, account_id, now):
    """Warm signal candles from ONE feed account.

    ALL open pairs with a payout stay warm in the background in
    real time — not only the top pair — so whichever pair the
    user selects, Generate finds fresh closed candles at once.
    Stalest pair first, fresh warm cache skipped, one claim per
    asset across all feed accounts so the 7 accounts divide the
    pairs between them and never fetch the same pair together.
    fetch_ohlc notes the candles into the shared warm cache that
    Generate/Auto read, so signal data comes from feed accounts
    and the main account is never connected for a signal.
    Returns the assets fetched this round.
    """
    _apply_signal_floor(qb)
    if _ENSURE_ACTIVE[0] > 0:
        return []  # manual Generate pehle, warming baad me
    if _FRESH_LOGIN_ACTIVE[0] > 0 or _fresh_login_pause_until() > 0:
        return []  # fresh login / rate limit: fetch bojh band
    if _WARM_ACTIVE[0] >= _WARM_ACTIVE_MAX:
        return []  # pool bhar me warm fetch mehdood, login pehle
    discovered = discovered_assets(now)
    pairs = [asset for asset, row in discovered.items()
             if isinstance(row, dict) and row.get("open")
             and _finite_positive(row.get("payout")) is not None]
    # Sharding: har feed sirf apne primary+backup pairs garam
    # karta hai; feed join/leave par agle round me rebalance.
    _live_ids = [a for a, _c in live_feed_clients()]
    if account_id not in _live_ids:
        _live_ids.append(account_id)
    _shards, _owners = shard_pairs(discovered, _live_ids)
    _mine = set(_shards.get(account_id) or [])
    if _mine:
        pairs = [a for a in pairs if a in _mine]

    # Staleness once per pair per round (was recomputed in the
    # sort and again for the never-warmed head).
    staleness = {}
    for asset in pairs:
        # Seconds since the newest warm candle opened; unknown =
        # stalest, so a never-warmed pair is fetched first.
        try:
            age = qb._warm_candle_raw_age(asset)
        except Exception:
            age = None
        try:
            age = float(age)
        except (TypeError, ValueError, OverflowError):
            age = None
        staleness[asset] = age if age is not None \
            and math.isfinite(age) else 1e9
    pairs.sort(key=lambda a: staleness[a], reverse=True)
    # Priority (2026-12-29): chart pair + selected signal pair
    # sab se pehle garam, baqi saare open pairs us ke baad.
    _priority = []
    for _cand in (_chart_asset(qb),):
        if _cand in pairs and _cand not in _priority:
            _priority.append(_cand)
    try:
        _snap = qb.LIVE_STATE.snapshot()
        for _cand in (_snap.get("selected_asset"),
                      _snap.get("asset")):
            if _cand in pairs and _cand not in _priority:
                _priority.append(_cand)
    except Exception:
        pass
    if _priority:
        pairs = _priority + [a for a in pairs
                             if a not in _priority]
    if pairs:
        # Rotate equal-staleness pairs per account so the 7 feed
        # accounts spread over the whole list instead of queueing
        # on the same first pairs.
        offset = int(hashlib.sha256(
            str(account_id).encode("utf-8")).hexdigest()[:4], 16) % len(pairs)
        head = [a for a in pairs if staleness[a] >= 1e9]
        # Priority pairs were prepended, so head is not a
        # prefix: slicing rest by len(head) duplicated some
        # pairs and omitted others from the round entirely.
        _head_set = set(head)
        rest = [a for a in pairs if a not in _head_set]
        if head:
            cut = offset % len(head)
            head = head[cut:] + head[:cut]
        pairs = head + rest
    todo = []
    _delta_count = {}
    _scanned = 0
    with _PUBLISH_LOCK:
        for key in [k for k, v in _WARM_CLAIM.items()
                    if now - v > 300]:
            del _WARM_CLAIM[key]
    for asset in pairs:
        if len(todo) >= _WARM_BATCH:
            break
        # Lag fix: ek round me zyada se zyada batch*4 pairs ka
        # DB/gap scan; baqi agle round me (stalest pehle hai).
        _scanned += 1
        if _scanned > _WARM_BATCH * 4 and todo:
            break
        if _warm_target_reached(qb, asset):
            continue  # target 300 tak garam, top-up mukammal
        # DB me taaza contiguous candles hon to broker fetch
        # hi nahi: DB se store garam karo. Purani hon to sirf
        # missing delta jitni fetch, poori 340 nahi.
        _gaps, _contig, _db_rows = _chart_gap_state(asset, 60, now)
        _bucket = int(now // 60) * 60
        if _contig >= _SIGNAL_TARGET_CANDLES and not _gaps:
            if _db_rows:
                MARKET_STORE.seed_candles(asset, _db_rows)
            if _warm_target_reached(qb, asset):
                continue
        if _contig >= 120:
            # Delta + target top-up: purana pair sirf missing
            # + kami jitni fetch (poori 340 nahi), taaza short
            # pair (270) 310 la kar purani taraf se 300 poora
            # kare. find_gaps missing pehle se gin-ta hai.
            _missing = len(_gaps)
            _need = ((_SIGNAL_TARGET_CANDLES - _contig)
                     + _missing + 10 if _missing
                     else _SIGNAL_TARGET_CANDLES + 10)
            _delta_count[asset] = int(min(
                420, max(30, _missing + 10, _need)))
        with _PUBLISH_LOCK:
            claimed_at = _WARM_CLAIM.get(asset) or 0
            if now - claimed_at < _WARM_CLAIM_S:
                continue
            _WARM_CLAIM[asset] = now
        todo.append(asset)

    async def _fetch_one(asset):
        _WARM_ACTIVE[0] += 1
        got = None
        try:
            # 20s nahi: warmer fetch lock der tak rokta tha aur
            # Generate ke teeno feed busy milte thay, fresh
            # candles waqt par na aati thin (stale 3m). 5s me
            # na aaye to claim chhut-ta hai, agla round phir.
            got = await _fetch_feed_candles(
                qb, client, asset, True, 5, wait=False,
                count=_delta_count.get(asset, 340))
            await asyncio.sleep(0.1)  # pacing, 429 bojh nahi
        except BaseException:
            with _PUBLISH_LOCK:
                _WARM_CLAIM.pop(asset, None)
            raise
        finally:
            _WARM_ACTIVE[0] -= 1
        if got is None:
            # Claim chhor do: busy/nakaam fetch ke baad bhi 30s
            # claim chipka rehta tha, doosra feed us pair ko
            # garam hi nahi kar pata tha aur candles stale
            # reh jati thin. Ab agla round doosra feed le sakta hai.
            with _PUBLISH_LOCK:
                _WARM_CLAIM.pop(asset, None)
            raise RuntimeError("feed client busy")
        _seed_store_from_warm(qb, asset, account_id)
        if not _warm_target_reached(qb, asset):
            # Fetch jawab aaya lekin candles phir bhi stale/
            # short: claim 30s chipka rehne se doosra feed
            # us pair ko dobara garam nahi kar pata tha.
            with _PUBLISH_LOCK:
                _WARM_CLAIM.pop(asset, None)
        return asset

    fetched = []
    for start in range(0, len(todo), _WARM_PARALLEL):
        chunk = todo[start:start + _WARM_PARALLEL]
        results = await asyncio.gather(
            *(_fetch_one(asset) for asset in chunk),
            return_exceptions=True)
        for asset, result in zip(chunk, results):
            if not isinstance(result, Exception):
                fetched.append(asset)
    try:
        _schedule_week_backfill(client, pairs)
    except Exception:
        pass
    try:
        _publish_store_to_warm(qb, pairs)
    except Exception:
        pass
    return fetched


# --- Week backfill (2026-12-29, Samran) ---------------------------
# Kam se kam ek haftay ki purani M1 candles Quotex feed account se
# fetch karke candles.db me mehfooz; phir live tick se banti nayi
# candles usi DB me judti rehti hain (seed_candles/_persist_candles).
# Background, ek waqt me sirf ek pair, chart/selected pair pehle,
# manual Generate ya fresh login ke doran bilkul nahi — signal aur
# login hamesha pehle. Main account kabhi istemal nahi hota.
_WEEK_BACKFILL_S = 7 * 24 * 3600
_BACKFILL_ACTIVE = [False]
_BACKFILL_NEXT_TRY = {}   # asset -> earliest retry epoch
_BACKFILL_DONE_AT = {}    # asset -> epoch coverage complete mili


def _week_coverage_complete(db, asset, now=None):
    now = time.time() if now is None else now
    try:
        count, oldest, _newest = db.coverage(asset, 60)
    except Exception:
        return False
    # Hafta bhar M1 = 10080; market band/gaps ki wajah se 9000+
    # aur sab se purani candle haftay ke qareeb ho to mukammal.
    return bool(count >= 9000 and oldest
                and oldest <= now - _WEEK_BACKFILL_S + 3600)


async def _week_backfill_one(client, asset):
    """Ek pair ka hafta bhar data DB me; True agar mukammal."""
    db = _candle_db()
    if db is None:
        return False
    if _week_coverage_complete(db, asset):
        _BACKFILL_DONE_AT[asset] = time.time()
        return True
    fetch = getattr(client, "get_historical_candles", None)
    if fetch is None:
        return False
    lock = _client_fetch_lock(client)
    if not await _acquire_lock(lock, 0.05):
        return False  # client busy: signal/warm pehle, baad me
    try:
        rows = await asyncio.wait_for(
            fetch(asset, _WEEK_BACKFILL_S, 60,
                  timeout=20, max_workers=2),
            timeout=240)
    except Exception:
        return False
    finally:
        lock.release()
    if not rows:
        return False
    try:
        written = await asyncio.to_thread(
            db.upsert, asset, rows, 60, "backfill")
    except Exception:
        return False
    if written:
        _invalidate_gap_cache(asset)
        try:
            latest = db.get_candles(asset, 60, limit=420)
            if latest:
                MARKET_STORE.seed_candles(asset, latest, period=60)
        except Exception:
            pass
    if _week_coverage_complete(db, asset):
        _BACKFILL_DONE_AT[asset] = time.time()
        return True
    return written > 0


def _schedule_week_backfill(client, pairs):
    """Warm round ke baad ek pair ka backfill background me."""
    if _BACKFILL_ACTIVE[0] or not pairs:
        return False
    if _ENSURE_ACTIVE[0] > 0 or _FRESH_LOGIN_ACTIVE[0] > 0:
        return False
    if _fresh_login_pause_until() > 0:
        return False
    db = _candle_db()
    if db is None:
        return False
    now = time.time()
    target = None
    for asset in pairs:
        if now - _BACKFILL_DONE_AT.get(asset, 0) < 6 * 3600:
            continue  # haal hi me mukammal check ho chuka
        if now < _BACKFILL_NEXT_TRY.get(asset, 0):
            continue
        if _week_coverage_complete(db, asset, now):
            _BACKFILL_DONE_AT[asset] = now
            continue
        target = asset
        break
    if target is None:
        return False
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False
    _BACKFILL_ACTIVE[0] = True
    # Nakaami par 30 minute baad dobara; kamyabi par done-at
    # upar wali 6 ghantay wali check sambhal legi.
    _BACKFILL_NEXT_TRY[target] = now + 1800

    async def _run():
        try:
            await _week_backfill_one(client, target)
        except Exception:
            pass
        finally:
            _BACKFILL_ACTIVE[0] = False

    task = loop.create_task(_run())
    _ENSURE_BG_TASKS.add(task)
    task.add_done_callback(_ENSURE_BG_TASKS.discard)
    return True


_WARM_PUBLISH_AT = [0.0]


def _publish_store_to_warm(qb, pairs):
    """Saare garam pairs ki candles chart cache me pehle se rakho.

    Chart switch par mobile_app._chart_seed_warm sirf
    quotex_bot._WARM_CANDLES parhta hai; jo pair feed store/DB
    me garam tha lekin warm cache me nahi, us par switch loading
    dikhata tha. Ab har warm round ke baad (30s throttle) saare
    open pairs ki taaza 340 candles warm cache me publish hoti
    hain, taake kisi bhi pair par switch zero-latency paint ho.
    Asal candles hi jati hain, freshness candle time se hi
    napti hai — nakli taazgi kabhi nahi banti.
    """
    now = time.time()
    if now - _WARM_PUBLISH_AT[0] < 30:
        return 0
    note = getattr(qb, "note_warm_candles", None)
    if note is None or not pairs:
        return 0
    _WARM_PUBLISH_AT[0] = now
    published = 0
    for asset in pairs:
        try:
            snap = MARKET_STORE.get_snapshot(asset, 60, min_candles=20)
            rows = (snap or {}).get("candles") or []
            if rows:
                note(asset, rows[-340:])
                published += 1
        except Exception:
            continue
    return published


def _feed_signal_error(asset=None):
    return {
        "ok": False,
        "signal": None,
        "asset": asset,
        "error": "Feed accounts are not live yet. No signal given.",
    }



_FLOOR_APPLIED = [0.0, -1]
_SIGNAL_FLOOR_MODULES = (
    "strategy_selector", "strategies_v5", "signal_decision",
    "central_signal", "superior_strategy", "quotex_bot",
    "mobile_app")
_SIGNAL_FLOOR_ATTRS = (
    "MIN_CANDLES", "MIN_SIGNAL_CANDLES", "REQUIRED_CANDLES",
    "SCAN_MIN_CANDLES")


def _adaptive_ema(closes, period):
    """EMA asal closes se; candles period se kam hon to
    period = len(closes) (166 par EMA200 adaptive, nakli
    price nahi, wahi asal series ka EMA hai)."""
    vals = [v for v in (_finite_positive(c) for c in closes or [])
            if v is not None]
    if not vals:
        return None
    try:
        period = int(period)
    except (TypeError, ValueError, OverflowError):
        return None
    period = max(1, min(period, len(vals)))
    k = 2.0 / (period + 1.0)
    ema = sum(vals[:period]) / period
    for v in vals[period:]:
        ema = v * k + ema * (1.0 - k)
    return ema


def _install_adaptive_snapshot():
    """166 candles par EMA200 None reh jata tha, selector
    "indicator snapshot unavailable" keh kar har pair par
    signal rok deta tha (Samran 2026-12-29: 166 mili, signal
    nahi diya; ye har pair par karo). Snapshot wrapper:
    ema200/ema50 None ho aur 60+ asal candles hon to
    adaptive period se wahi EMA bhar do. Har pair, har
    strategy path (Generate/Scan/loop/mobile) isi snapshot
    se guzarta hai, is liye fix kisi ek pair ke liye nahi.
    """
    try:
        import importlib
        ind = sys.modules.get("indicators")
        if ind is None:
            ind = importlib.import_module("indicators")
    except Exception:
        return False
    orig = getattr(ind, "compute_indicator_snapshot", None)
    if orig is None:
        return False
    if not getattr(orig, "_signal_floor60", False):
        def _adaptive_snapshot(candles, _orig=orig):
            snap = _orig(candles)
            try:
                if isinstance(snap, dict) and candles and \
                        len(candles) >= MIN_SIGNAL_CANDLES:
                    closes = [row.get("close") for row in candles
                              if isinstance(row, dict)]
                    if snap.get("ema200") is None:
                        snap["ema200"] = _adaptive_ema(closes, 200)
                    if snap.get("ema50") is None:
                        snap["ema50"] = _adaptive_ema(closes, 50)
            except Exception:
                pass
            return snap
        _adaptive_snapshot._signal_floor60 = True
        _adaptive_snapshot._orig = orig
        ind.compute_indicator_snapshot = _adaptive_snapshot
        orig = _adaptive_snapshot
    # Jin modules ne function naam se bandha hua hai
    # (price_action.analyze_market_structure waghera) wahan
    # bhi wahi wrapper lagao, warna purana snapshot chalega.
    for name in ("price_action", "strategies_v5",
                 "strategy_selector", "signal_decision",
                 "superior_strategy"):
        mod = sys.modules.get(name)
        if mod is not None and hasattr(
                mod, "compute_indicator_snapshot"):
            try:
                mod.compute_indicator_snapshot = orig
            except Exception:
                pass
    return True


def _apply_signal_floor(qb=None, force=False):
    """Har signal se pehle 300 hard gate floor 60 par lao.

    Pichla fix sirf gate-install ke waqt loaded modules ko
    patch karta tha. Compiled core strategy_selector ko
    evaluation ke andar lazy import karta hai, to us ka
    MIN_CANDLES=300 patch se reh jata tha aur 270 candles
    par phir "300 needed" aa jata tha (Samran 2026-12-29:
    ye wala fix phir nahi hua). Ab har Generate/Scan/warm/
    mobile signal se pehle: known strategy modules pehle
    import kar ke un ke candle-floor constants 60, aur
    quotex_bot._min_candles_for bhi 60. Idempotent hai,
    300 sirf background target rehta hai. Ye har pair par
    hai, kisi ek pair ke liye nahi (Samran: ye har pair
    par karo).
    """
    # Lag fix (2026-12-29): ye har warm round/generate par
    # saare sys.modules scan + 7 import karta tha. Module
    # list na badli ho to 60s cache; lazy import count badal
    # dega to floor foran dobara lagega (300 gate wapas nahi).
    # Cache ki kamzori: module reload par count wahi rehta
    # hai aur MIN_CANDLES=300 wapas aa sakta hai, is liye
    # cache se pehle known modules ki asal value check karo;
    # koi bhi 60 se upar ho to cache tor kar floor lagao.
    # force=True (refusal retry) cache hamesha torta hai.
    _now_floor = time.time()
    _mod_count = len(sys.modules)
    if (not force
            and _now_floor - _FLOOR_APPLIED[0] < 60
            and _FLOOR_APPLIED[1] == _mod_count):
        _floor_ok = True
        for _name in _SIGNAL_FLOOR_MODULES:
            _mod = sys.modules.get(_name)
            if _mod is None:
                continue
            for _attr in _SIGNAL_FLOOR_ATTRS:
                try:
                    _val = getattr(_mod, _attr, None)
                    if isinstance(_val, (int, float)) and \
                            _val > MIN_SIGNAL_CANDLES:
                        _floor_ok = False
                except Exception:
                    pass
        if _floor_ok:
            return True
    _FLOOR_APPLIED[0] = _now_floor
    _FLOOR_APPLIED[1] = _mod_count
    _install_adaptive_snapshot()
    try:
        if qb is None:
            qb = _qb()
    except Exception:
        qb = None
    if qb is not None:
        try:
            cur = getattr(qb, "_min_candles_for", None)
            if cur is not None and not getattr(
                    cur, "_signal_floor60", False):
                def _floor_min_candles(*_args, **_kwargs):
                    return MIN_SIGNAL_CANDLES
                _floor_min_candles._signal_floor60 = True
                qb._min_candles_for = _floor_min_candles
        except Exception:
            pass
    mods = []
    for name in _SIGNAL_FLOOR_MODULES:
        mod = sys.modules.get(name)
        if mod is None:
            try:
                import importlib
                mod = importlib.import_module(name)
            except Exception:
                mod = None
        if mod is not None:
            mods.append(mod)
    if qb is not None:
        mods.append(qb)
        for attr in _SIGNAL_FLOOR_MODULES:
            mod = getattr(qb, attr, None)
            if mod is not None:
                mods.append(mod)
    for mod in list(sys.modules.values()):
        try:
            name = getattr(mod, "__name__", "") or ""
        except Exception:
            continue
        if name.split(".")[-1] in _SIGNAL_FLOOR_MODULES:
            mods.append(mod)
    seen = set()
    for mod in mods:
        if mod is None or id(mod) in seen:
            continue
        seen.add(id(mod))
        for attr in _SIGNAL_FLOOR_ATTRS:
            try:
                if hasattr(mod, attr):
                    setattr(mod, attr, MIN_SIGNAL_CANDLES)
            except Exception:
                pass
    return True


def _is_candle_count_refusal(result):
    """Compiled core ka 300-count refusal hai ya nahi."""
    if not isinstance(result, dict) or result.get("signal"):
        return False
    text = " ".join(str(result.get(k) or "") for k in
                    ("error", "reason", "strategy_reason",
                     "message", "noTradeReason")).lower()
    if "stale" in text:
        return False
    return ("300" in text and "candle" in text) or \
        "insufficient historical data" in text or \
        "full candles are not coming" in text or \
        "indicator snapshot unavailable" in text or \
        "fewer than 200" in text or \
        "ema200 unavailable" in text or \
        "not enough" in text and "candle" in text


def _install_signal_gate():
    """Route signal data through feed accounts.

    Generate (evaluate_pair_on_demand), Auto scan (select_best_pair)
    and pair/payout discovery (warm_discovered_assets) read feed
    data first. The main account is never connected for a signal
    when feed accounts are configured; it stays for trades only.
    """
    global _SIGNAL_GATE_INSTALLED
    qb = _qb()
    # Dobara install par bhi floor taaza lagao: lazy-import
    # modules pehli install ke baad aa sakte hain. Wrappers
    # neeche apne guard se ek hi dafa lagte hain.
    _apply_signal_floor(qb)

    original_warm = getattr(qb, "_warm_generate_candles", None)
    if original_warm is not None and not getattr(
            original_warm, "_feed_signal_gate", False):
        def _gated_warm(asset, period=60, min_candles=25,
                        _orig=original_warm):
            # Compiled evaluate 300 maange to bhi floor 60:
            # 270/80 taaza candles par signal rasta khula.
            _apply_signal_floor(qb)
            min_candles = _effective_min_candles(min_candles)
            fresh = _feed_warm_candles(qb, asset, period,
                                       min_candles, _orig)
            if fresh is not None:
                return fresh
            # No warm cache to judge (or truly stale): the old
            # gate decides, so nothing stale slips through.
            try:
                return _orig(asset, period, min_candles)
            except Exception:
                return None

        _gated_warm._feed_signal_gate = True
        qb._warm_generate_candles = _gated_warm

    original_load_config = getattr(qb, "load_config", None)
    if original_load_config is not None and not getattr(
            original_load_config, "_feed_signal_gate", False):
        def _gated_load_config(env_overrides=None, _orig=original_load_config):
            _apply_signal_floor(qb)
            cfg = _orig(env_overrides)
            for _field in ("scan_min_candles", "min_candles",
                           "required_candles"):
                try:
                    if hasattr(cfg, _field):
                        setattr(cfg, _field, MIN_SIGNAL_CANDLES)
                except Exception:
                    pass
            # Only inside a feed-fed Generate call, and only when the
            # main account is not logged in: a placeholder passes the
            # old main-login gate while the warm feed candles make
            # the evaluation skip connecting altogether. It is never
            # a real credential and never reaches Quotex.
            if getattr(_SIGNAL_LOCAL, "feed_signal", False) \
                    and not getattr(cfg, "email", ""):
                try:
                    cfg.email = "feed@stratex.local"
                    cfg.password = "feed-signal"
                except Exception:
                    pass
            return cfg

        _gated_load_config._feed_signal_gate = True
        qb.load_config = _gated_load_config

    original_discovered = getattr(qb, "warm_discovered_assets", None)
    if original_discovered is not None and not getattr(
            original_discovered, "_feed_signal_gate", False):
        def _gated_discovered(now=None, _orig=original_discovered):
            feed = discovered_assets()
            if any(isinstance(row, dict) and row.get("open")
                   and row.get("payout") for row in feed.values()):
                return feed
            return _orig(now)

        _gated_discovered._feed_signal_gate = True
        qb.warm_discovered_assets = _gated_discovered

    original_evaluate = getattr(qb, "evaluate_pair_on_demand", None)
    if original_evaluate is not None and not getattr(
            original_evaluate, "_feed_signal_gate", False):
        async def _call_evaluate(_orig, asset, timeout_sec, progress_cb,
                                 payout_hint):
            # Phase 1: loader kabhi latka na rahe; garam cache par
            # asal evaluate millisecond ka hai, thanda rasta bhi
            # kul 8s me saaf retry wajah ke saath rukta hai.
            try:
                cap = float(timeout_sec or 8)
            except (TypeError, ValueError, OverflowError):
                cap = 8.0
            if not math.isfinite(cap) or cap <= 0:
                cap = 8.0
            cap = min(cap, _SIGNAL_GENERATION_TIMEOUT_S)
            _apply_signal_floor(qb)
            try:
                result = await asyncio.wait_for(
                    _orig(asset, cap, progress_cb, payout_hint), timeout=cap)
                # Lazy import ne pehli call ke andar 300 gate
                # zinda kar diya ho to floor dobara laga kar
                # ek hi retry: 60+ taaza candles hon to
                # "required 300" par signal kabhi na ruke.
                if _is_candle_count_refusal(result):
                    fresh = _warm_fresh(qb, asset)
                    if fresh is not None and \
                            len(fresh) >= MIN_SIGNAL_CANDLES:
                        # 166 jaisi count par bhi: floor force
                        # se dobara (cache reload par 300 wapas
                        # la sakta tha), adaptive EMA200 sameet.
                        # Har pair par yahi rasta hai.
                        _apply_signal_floor(qb, force=True)
                        result = await asyncio.wait_for(
                            _orig(asset, cap, progress_cb,
                                  payout_hint), timeout=cap)
                return result
            except (asyncio.TimeoutError, TimeoutError):
                return {"ok": False, "signal": None,
                        "error": "Signal timed out. Try again."}

        async def _gated_evaluate(asset, timeout_sec=60, progress_cb=None,
                                  payout_hint=None, _orig=original_evaluate):
            def _stage(stage):
                if progress_cb is not None:
                    try:
                        progress_cb(stage)
                    except TypeError:
                        try:
                            progress_cb(stage, "")
                        except Exception:
                            pass
                    except Exception:
                        pass
            _stage("candles")
            if not feed_configured():
                return await _call_evaluate(_orig, asset, timeout_sec, progress_cb,
                                   payout_hint)

            async def _main_backup(feed_reason):
                # Signal feed accounts se jaye; main account se
                # tab jab feed stale ya logout ho (2026-12-29,
                # Samran ka rule). Feed theek ho to main signal
                # ke liye connect hi nahi hota; feed stale/
                # logout ho to main backup signal dega, trade
                # hamesha main se hi hota hai.
                result = await _call_evaluate(
                    _orig, asset, timeout_sec, progress_cb,
                    payout_hint)
                if isinstance(result, dict):
                    result.setdefault("data_source", "main_backup")
                    if feed_reason:
                        result.setdefault("feed_error", feed_reason)
                return result

            client = signal_client()
            if client is None:
                # Feed logout/down: main backup.
                return await _main_backup(
                    "Feed accounts are not live.")
            row = discovered_assets().get(asset) or {}
            if not row.get("open") or \
                    _finite_positive(row.get("payout")) is None:
                # Pair feed discovery me nahi (feed stale ho
                # sakta hai): main backup asal halat check
                # karega, band pair par wahi wajah dega.
                return await _main_backup(
                    "Pair is not open on the live feed yet.")
            payout_hint = _finite_positive(row.get("payout"))
            # Candles from the feed accounts into the warm cache;
            # the evaluation then runs on fresh closed candles
            # without connecting the main account. A selected pair
            # that is not warm yet is fetched right now, in
            # parallel from the live feed accounts.
            fresh = await _ensure_fresh_feed_candles(qb, asset)
            if fresh is None:
                # Feed stale/short: stale candle par signal
                # nahi, lekin signal rukega bhi nahi — main
                # account backup ban kar taaza candles se
                # signal dega (Samran ka rule, upar dekho).
                return await _main_backup(
                    _fresh_candle_reason(qb, asset))
            _stage("ticks")
            _stage("evaluating")
            _SIGNAL_LOCAL.feed_signal = True
            try:
                return await _call_evaluate(_orig, asset, timeout_sec, progress_cb,
                                   payout_hint)
            finally:
                _SIGNAL_LOCAL.feed_signal = False

        _gated_evaluate._feed_signal_gate = True
        qb.evaluate_pair_on_demand = _gated_evaluate

    original_select = getattr(qb, "select_best_pair", None)
    if original_select is not None and not getattr(
            original_select, "_feed_signal_gate", False):
        async def _gated_select(client, cfg, signal_fn, state=None,
                                cooled_until=None, stop_fn=None,
                                _orig=original_select):
            _apply_signal_floor(qb)
            for _field in ("scan_min_candles", "min_candles",
                           "required_candles"):
                try:
                    if hasattr(cfg, _field):
                        setattr(cfg, _field, MIN_SIGNAL_CANDLES)
                except Exception:
                    pass
            if not feed_configured():
                return await _orig(client, cfg, signal_fn, state=state,
                                   cooled_until=cooled_until,
                                   stop_fn=stop_fn)
            feed_client = signal_client()
            if feed_client is None:
                # Feed down: Auto scan main backup client par.
                return await _orig(client, cfg, signal_fn, state=state,
                                   cooled_until=cooled_until,
                                   stop_fn=stop_fn)
            # Auto scan discovery + candle fetch on the feed
            # account; the main client stays for trade execution.
            result = await _orig(feed_client, cfg, signal_fn,
                                 state=state,
                                 cooled_until=cooled_until,
                                 stop_fn=stop_fn)
            # Scan me bhi 166 jaisi count par candle-gate
            # refusal aaye to floor force se laga kar ek
            # retry, har pair ke liye (main backup se pehle).
            if _is_candle_count_refusal(result):
                _apply_signal_floor(qb, force=True)
                result = await _orig(feed_client, cfg, signal_fn,
                                     state=state,
                                     cooled_until=cooled_until,
                                     stop_fn=stop_fn)
            # Auto scan bhi pehle feed se; feed stale ho kar
            # khaali natija de to main backup scan chalega
            # (Samran ka rule: main tab jab feed stale/logout).
            if result is None or (isinstance(result, dict)
                                  and not result.get("ok")
                                  and not result.get("signal")
                                  and not result.get("asset")):
                return await _orig(client, cfg, signal_fn,
                                   state=state,
                                   cooled_until=cooled_until,
                                   stop_fn=stop_fn)
            return result

        _gated_select._feed_signal_gate = True
        qb.select_best_pair = _gated_select

    _SIGNAL_GATE_INSTALLED = True
    return True


def _install_mobile_gate():
    """Generate screen must not demand a main login when feed is live.

    Wraps mobile_app._handle_live_signal + load_env with a
    thread-local placeholder, only inside that one call and only
    when the main login is missing. Retried from start_all because
    mobile_app may load after the first feed start.
    """
    global _MOBILE_GATE_INSTALLED
    _apply_signal_floor()
    if _MOBILE_GATE_INSTALLED:
        return True
    mobile = sys.modules.get("mobile_app")
    if mobile is None:
        return False
    original_env = getattr(mobile, "load_env", None)
    original_handle = getattr(mobile, "_handle_live_signal", None)
    if original_env is None or original_handle is None:
        return False
    if not getattr(original_env, "_feed_signal_gate", False):
        def _gated_env(_orig=original_env):
            env = _orig()
            if isinstance(env, dict):
                # Explicit pair choice from the Signals tab wins
                # over the saved Auto flag, inside this one call
                # only: a pair the user selected there must get
                # the signal, never the pair open on the Chart
                # tab / the auto-scan best pair. Auto market
                # (auto_pair True) keeps the random/best rule.
                want_auto = getattr(_SIGNAL_LOCAL, "want_auto", None)
                if want_auto is not None:
                    env = dict(env)
                    env["QUOTEX_AUTO_PAIR"] = "1" if want_auto else "0"
                if getattr(_SIGNAL_LOCAL, "mobile_feed", False) \
                        and not env.get("QUOTEX_EMAIL"):
                    env = dict(env)
                    env["QUOTEX_EMAIL"] = "feed@stratex.local"
                    env["QUOTEX_PASSWORD"] = "feed-signal"
            return env

        _gated_env._feed_signal_gate = True
        mobile.load_env = _gated_env

    def _wrap_pair_choice(original):
        def _gated(data, _orig=original):
            data = data if isinstance(data, dict) else {}
            _apply_signal_floor()
            want_auto = data.get("auto_pair")
            _SIGNAL_LOCAL.want_auto = \
                want_auto if isinstance(want_auto, bool) else None
            if feed_configured() and has_live_feed():
                _SIGNAL_LOCAL.mobile_feed = True
            try:
                result = _orig(data)
                # Mobile Generate (M1/M2/M3) me bhi 166 jaisi
                # count par candle-gate refusal aaye to floor
                # force se laga kar ek retry, har pair par.
                if _is_candle_count_refusal(result):
                    _apply_signal_floor(force=True)
                    result = _orig(data)
                return result
            finally:
                _SIGNAL_LOCAL.mobile_feed = False
                _SIGNAL_LOCAL.want_auto = None

        _gated._feed_signal_gate = True
        return _gated

    if not getattr(original_handle, "_feed_signal_gate", False):
        mobile._handle_live_signal = _wrap_pair_choice(original_handle)
    original_prewarm = getattr(mobile, "_handle_signal_prewarm", None)
    if original_prewarm is not None and not getattr(
            original_prewarm, "_feed_signal_gate", False):
        mobile._handle_signal_prewarm = _wrap_pair_choice(original_prewarm)
    _MOBILE_GATE_INSTALLED = True
    return True


def _install_main_rate_limit_patch(qb=None):
    """Patch compiled quotex_bot.pyc in-memory for safe session & rate-limit handling.

    1. Replaces _clear_dead_session(): original unlinked DATA_DIR/session.json,
       which wiped EVERY feed account's saved SSID token whenever the main
       account's session expired (causing an all-account login storm). Now it
       clears ONLY the main account email's entry under session_lock.
    2. Bridges _note_rate_limit() and _rate_limit_remaining() with the shared
       persistent login_guard cooldown file so main + feed respect each other's
       429/block pauses (even across app restarts).
    3. Wraps verify_quotex_login() to fail fast during active cooldowns,
       avoid looping on Cloudflare blocks (attempts=1), and record 429/block
       hits into login_guard.
    """
    if qb is None:
        try:
            qb = _qb()
        except Exception:
            return False
    if qb is None:
        return False

    # 1. Safe per-account _clear_dead_session (never unlink shared session.json)
    orig_clear = getattr(qb, "_clear_dead_session", None)
    if not getattr(orig_clear, "_stratex_rl_patch", False):
        def _safe_clear_dead_session():
            email = _main_account_email()
            if not email:
                return False

            def _mutate(data, key):
                row = data.get(key)
                if isinstance(row, dict):
                    row["token"] = None
                    row["cookies"] = None
                    data[key] = row
                    return True
                return False

            return bool(_edit_session(email, _mutate))

        _safe_clear_dead_session._stratex_rl_patch = True
        qb._clear_dead_session = _safe_clear_dead_session

    # 2. Shared _note_rate_limit
    orig_note = getattr(qb, "_note_rate_limit", None)
    if orig_note is not None and not getattr(orig_note, "_stratex_rl_patch", False):
        def _shared_note_rate_limit(seconds=None):
            wait = None
            try:
                if seconds is not None:
                    f = float(seconds)
                    if math.isfinite(f) and f > 0:
                        wait = min(_BACKOFF_MAX_S, max(_POOL_PAUSE_S, f))
            except (TypeError, ValueError, OverflowError):
                wait = None
            try:
                orig_note(wait if wait is not None else seconds)
            except Exception:
                pass
            _note_pool_rate_limit("rate_limited: main account 429", wait)

        _shared_note_rate_limit._stratex_rl_patch = True
        qb._note_rate_limit = _shared_note_rate_limit

    # 3. Shared _rate_limit_remaining
    orig_rem = getattr(qb, "_rate_limit_remaining", None)
    if orig_rem is not None and not getattr(orig_rem, "_stratex_rl_patch", False):
        def _shared_rate_limit_remaining(now=None):
            base = 0.0
            try:
                base = float(orig_rem(now) or 0.0)
            except Exception:
                base = 0.0
            try:
                from pyquotex.network import login_guard
                shared = float(login_guard.remaining_cooldown(now=now) or 0.0)
            except Exception:
                shared = 0.0
            return min(_BACKOFF_MAX_S, max(base, shared, _fresh_login_pause_until()))

        _shared_rate_limit_remaining._stratex_rl_patch = True
        qb._rate_limit_remaining = _shared_rate_limit_remaining

    # 4. Rate-limit-aware verify_quotex_login
    orig_verify = getattr(qb, "verify_quotex_login", None)
    if orig_verify is not None and not getattr(orig_verify, "_stratex_rl_patch", False):
        async def _guarded_verify_login(email, password, demo=True, timeout_sec=30.0,
                                        attempts=1, domain=None):
            has_token = _saved_token(email)
            wait = _fresh_login_pause_until()
            if not has_token and wait > 0:
                mins = int(wait // 60)
                when = ("%dm %ds" % (mins, int(wait % 60))) if mins \
                    else ("%ds" % int(math.ceil(wait)))
                return {
                    "ok": False,
                    "balance": None,
                    "kind": "rate_limited",
                    "error": f"Quotex rate limit. Please wait {when} before signing in again.",
                }
            # Cap attempts to 1 so a Cloudflare/429 block never loops retries inside sign-in.
            result = await orig_verify(
                email, password, demo=demo, timeout_sec=timeout_sec,
                attempts=1, domain=domain,
            )
            try:
                if isinstance(result, dict) and not result.get("ok"):
                    kind = str(result.get("kind") or "").lower()
                    err = str(result.get("error") or "")
                    if kind in ("rate_limited", "blocked", "cloudflare_block") \
                            or _is_rate_limit_text(err):
                        _note_pool_rate_limit(f"{kind} {err}".strip())
                elif isinstance(result, dict) and result.get("ok") and not has_token:
                    _clear_pool_pause()
            except Exception:
                pass
            return result

        _guarded_verify_login._stratex_rl_patch = True
        qb.verify_quotex_login = _guarded_verify_login

    # 5. Stop bare 'cloudflare' CDN references from triggering false 'blocked' status
    orig_cf = getattr(qb, "_is_cloudflare_block", None)
    if orig_cf is not None and not getattr(orig_cf, "_stratex_rl_patch", False):
        def _safe_is_cloudflare_block(text):
            return _is_real_block_marker(text)

        _safe_is_cloudflare_block._stratex_rl_patch = True
        qb._is_cloudflare_block = _safe_is_cloudflare_block

    orig_kind = getattr(qb, "_login_failure_kind", None)
    if orig_kind is not None and not getattr(orig_kind, "_stratex_rl_patch", False):
        def _safe_login_failure_kind(err):
            s = str(err or "").lower()
            if "cloudflare" in s and not _is_real_block_marker(s) and "429" not in s:
                s_clean = s.replace("cloudflare", "")
                return orig_kind(s_clean)
            return orig_kind(err)

        _safe_login_failure_kind._stratex_rl_patch = True
        qb._login_failure_kind = _safe_login_failure_kind

    return True


def install_primary_gate():
    """Main account = backup feed. Wrap the main tick publish path
    once: after every main poll, a fresh feed tick is restored as
    primary; when feed is stale the main tick stands as backup.
    Trade paths are untouched and stay on the main account."""
    global _GATE_INSTALLED
    # Patch compiled quotex_bot main-account session wipe & rate-limit cooldown
    try:
        _install_main_rate_limit_patch()
    except Exception:
        pass
    # Signal-data gate + mobile Generate gate install alongside the
    # tick gate; mobile is retried here because mobile_app may load
    # after the first feed start.
    try:
        _install_signal_gate()
    except Exception:
        pass
    try:
        _install_mobile_gate()
    except Exception:
        pass
    if _GATE_INSTALLED:
        return True
    qb = _qb()
    original = getattr(qb, "_poll_tick_stream", None)
    if original is None or getattr(original, "_feed_primary_gate", False):
        _GATE_INSTALLED = True
        return True

    _main_backup_sub = {}
    async def _gated_poll_tick_stream(client, asset, candles=None):
        state = await original(client, asset, candles)
        feed = feed_tick_fresh(asset)
        if feed is None:
            # Feed down (Samran 2026-12-30): main account backup
            # chart pair subscribe kare taake tick aaye, signal
            # aur trade pehle hi main backup par hain.
            try:
                now = time.time()
                if now - _main_backup_sub.get(asset, 0) > 10:
                    _main_backup_sub[asset] = now
                    api = getattr(client, "api", client)
                    sub = getattr(api, "subscribe_realtime_candle", None)
                    if callable(sub):
                        r = sub(asset, 60)
                        if asyncio.iscoroutine(r):
                            await asyncio.wait_for(r, timeout=3)
            except Exception:
                pass
            return state  # feed stale: main backup tick stands
        main_server = _sec((state or {}).get("lastTickAt"))
        feed_server = _sec(feed.get("lastTickAt"))
        if main_server and feed_server \
                and main_server - feed_server > _FEED_MAX_LAG_S:
            return state  # feed lagging badly: backup wins honestly
        with _PUBLISH_LOCK:
            merged = _clean_recent(
                ((state or {}).get("recent") or [])
                + (feed.get("recent") or []),
                horizon=time.time() + _FUTURE_TICK_S)
            out = dict(state or {})
            out.update(feed)
            if merged:
                out["recent"] = merged
            out["feedSource"] = "feed"
            qb._TICK_STATE[asset] = out
            return out

    _gated_poll_tick_stream._feed_primary_gate = True
    qb._poll_tick_stream = _gated_poll_tick_stream
    _GATE_INSTALLED = True
    return True


def _chart_asset(qb):
    try:
        interest = getattr(qb, "_CHART_INTEREST", {}) or {}
        asset = interest.get("asset")
        at = float(interest.get("at") or 0)
        if asset and time.time() - at < 180:
            return str(asset)
    except Exception:
        pass
    try:
        snap = qb.LIVE_STATE.snapshot()
        asset = snap.get("asset") or snap.get("selected_asset")
        if asset:
            return str(asset)
    except Exception:
        pass
    return "EURUSD_otc"


def _backoff_for_error(text, attempt):
    """Retry delay after a failed feed connect.

    A plain failure retries soon so a new account goes live
    quickly; a rate-limit / blocked sign-in page backs off
    exponentially (honoring Retry-After) up to 15 minutes so
    retries never become a login storm.
    """
    low = str(text or "").lower()
    is_rate = ("429" in low or "rate limit" in low or "rate_limited" in low
               or "too many" in low or "error 1015" in low
               or "try again later" in low or "being rate limited" in low)
    hard = is_rate or _is_real_block_marker(low)
    try:
        attempt = max(0, min(20, int(attempt or 0)))
    except (TypeError, ValueError, OverflowError):
        attempt = 0
    if hard:
        # Respect server-provided Retry-After hint when present.
        try:
            from pyquotex.network import login_guard
            hint = login_guard.extract_retry_after(text)
            if hint is not None and math.isfinite(hint) and hint > 0:
                return min(_BACKOFF_MAX_S, max(30.0, float(hint)))
        except Exception:
            pass
        # 429: 60 -> 120 -> 240 -> 480 -> 900s (15m cap)
        # 403/503/CF: 45 -> 90 -> 180 -> 360 -> 720 -> 900s (15m cap)
        base = 60.0 if is_rate else 45.0
        return min(_BACKOFF_MAX_S, base * (2 ** min(attempt, 5)))
    return min(5.0 * (2 ** min(attempt, 4)), 60.0)


async def _await_connect_with_otp(coro, worker, timeout_s, otp_timeout_s):
    """Await client.connect() with timeout_s, extending to otp_timeout_s during OTP entry."""
    task = asyncio.ensure_future(coro)
    start = time.time()
    otp_started = None
    try:
        while not task.done():
            now = time.time()
            if worker.get("status") == "otp_required":
                if otp_started is None:
                    otp_started = now
                if now - otp_started >= otp_timeout_s:
                    task.cancel()
                    raise asyncio.TimeoutError("otp entry timed out")
            elif now - start >= timeout_s:
                task.cancel()
                raise asyncio.TimeoutError("connect timed out")
            await asyncio.wait({task}, timeout=0.5)
        return task.result()
    except BaseException:
        if not task.done():
            task.cancel()
            try:
                await task
            except BaseException:
                pass
        raise


async def _worker_async(row, stop, worker):
    qb = _qb()
    account_id = row["id"]
    attempt = 0
    host_rot = 0
    profile_rot = 0
    generic_rejects = 0
    backoff = _backoff_for_error("", 0)
    while not stop.is_set():
        client = None
        login_held = False
        try:
            from tick_stream import TickStream

            session_dir = os.path.join(_root(), account_id)
            os.makedirs(session_dir, exist_ok=True)
            try:
                os.chmod(session_dir, 0o700)
            except OSError:
                pass
            _set_status(worker, "authenticating", "")
            worker["retry_at"] = None
            worker["started_at"] = time.time()
            worker["connect_started_at"] = None

            async def _connect_once():
                # Quotex main wale raste se lo: load_quotex_class
                # pyquotex session storage DATA_DIR par redirect
                # karta hai. Seedha import karne se token cwd
                # wali session.json me jaata tha (Android par
                # read-only /), saved session kabhi milta hi
                # nahi tha aur har connect fresh login ban jaata
                # tha -- rate limit aur waiting ki jad yahi thi.
                Quotex = qb.load_quotex_class()
                host = _mirror_host(row, host_rot)
                worker["host"] = host
                try:
                    from pyquotex.network.stealth import select_profile
                    _prof = select_profile(seed=row["email"],
                                           rotation_offset=profile_rot)
                    worker["browser_profile"] = _prof.name
                except Exception:
                    _prof = None
                kwargs = dict(
                    email=row["email"],
                    password=row["password"],
                    host=host,
                    lang="en",
                    root_path=session_dir,
                    user_data_dir=os.path.join(session_dir, "browser"),
                    proxies=_proxy_dict(row.get("proxy")),
                    user_agent=(_prof.user_agent if _prof else _UA),
                    on_otp_callback=lambda msg, _w=worker:
                        _otp_callback(_w, msg),
                )
                try:
                    new_client = Quotex(**kwargs)
                except TypeError:
                    # Older Quotex signature: drop new kwargs only.
                    for key in ("host", "proxies", "on_otp_callback"):
                        kwargs.pop(key, None)
                    kwargs["user_agent"] = _prof.user_agent if _prof else _UA
                    new_client = Quotex(**kwargs)
                try:
                    new_client.profile_rotation = int(profile_rot or 0)
                except Exception:
                    pass
                # Never let account.py fire an unserialized fresh HTTP login
                # bypassing _LOGIN_LOCK / _POOL_PAUSE_UNTIL / _FRESH_LOGIN_GAP_S.
                new_client.no_inline_reauth = True
                if row.get("ssid") and not worker.get("ssid_rejected"):
                    try:
                        _existing_sess = getattr(new_client, "session_data", {}) or {}
                        _cookies = row.get("cookies") or _existing_sess.get("cookies") or None
                        new_client.set_session(
                            _existing_sess.get("user_agent") or _UA,
                            cookies=_cookies,
                            ssid=row.get("ssid"))
                    except Exception:
                        pass
                # Account mode connect se PEHLE, main wale raste
                # ki tarah (sync hai, await nahi): connect ke
                # baad await karne se mode kabhi lagta hi nahi
                # tha aur websocket ghalat mode par khulta tha.
                try:
                    new_client.set_account_mode("PRACTICE")
                except Exception:
                    pass
                try:
                    new_client.account_is_demo = 1
                except Exception:
                    pass
                # Saved-token accounts connect in parallel the
                # moment the app opens (no sign-in page touched),
                # even while another account waits out a rate
                # limit. Only a fresh credential login waits for
                # the one-at-a-time lock. A queued worker has no
                # connect_started_at, so the watchdog leaves it
                # alone instead of restarting it to 'starting'.
                held = False
                if _login_needs_lock(row["email"]):
                    # Pool pause + fresh-login gap. Lock milne ke
                    # BAAD pause dobara check hota hai: pehle sirf
                    # lock se pehle check tha, is liye lock ke
                    # peeche khada fresh login pehle account ke
                    # 429 ke baad bhi sign-in par chala jata tha
                    # aur block kabhi khatam nahi hota tha.
                    while not stop.is_set() and not held:
                        wait = max(
                            _fresh_login_pause_until(),
                            _LAST_FRESH_LOGIN_AT[0]
                            + _FRESH_LOGIN_GAP_S - time.time())
                        if wait > 0:
                            worker["status"] = "waiting"
                            worker["error"] = \
                                "Rate limited. Waiting to retry."
                            worker["retry_at"] = time.time() + wait
                            await asyncio.sleep(min(1.0, wait))
                            continue
                        # Non-blocking: acquire(timeout=1) froze
                        # this worker's whole event loop (ticks,
                        # OTP, shard) for a second per retry.
                        if not _LOGIN_LOCK.acquire(blocking=False):
                            await asyncio.sleep(0.05)
                            continue
                        if _fresh_login_pause_until() > 0 or (
                                _LAST_FRESH_LOGIN_AT[0]
                                + _FRESH_LOGIN_GAP_S > time.time()):
                            _LOGIN_LOCK.release()
                            continue
                        held = True
                    if stop.is_set():
                        if held:
                            _LOGIN_LOCK.release()
                        return new_client, (False, "stopped"), False
                    _set_status(worker, "authenticating", "")
                    worker["retry_at"] = None
                    _LAST_FRESH_LOGIN_AT[0] = time.time()
                    _FRESH_LOGIN_ACTIVE[0] += 1
                try:
                    worker["connect_started_at"] = time.time()
                    _set_status(worker, "ws_connecting", "")
                    connected = await _await_connect_with_otp(
                        new_client.connect(),
                        worker,
                        _CONNECT_TIMEOUT_S,
                        _OTP_TIMEOUT_S,
                    )
                finally:
                    if held:
                        _FRESH_LOGIN_ACTIVE[0] = max(
                            0, _FRESH_LOGIN_ACTIVE[0] - 1)
                        _LOGIN_LOCK.release()
                return new_client, connected, held

            had_saved_token = _saved_token(row["email"])
            cooldown_recorded = False
            client, connected, fresh_held = await _connect_once()
            ok = connected[0] if isinstance(connected, (list, tuple)) else bool(connected)
            failure_text = "" if ok else _connect_failure_text(
                connected, client)
            if not ok:
                # Rate limit foran note karo taake lock ke peeche
                # khade fresh login sign-in par na jayen.
                if _is_rate_limit_text(failure_text):
                    _note_pool_rate_limit(
                        failure_text, _backoff_for_error(failure_text, attempt))
                    cooldown_recorded = True
                if row.get("ssid") and _is_dead_session_text(failure_text):
                    # Avoid re-seeding the dead manual SSID forever.
                    worker["ssid_rejected"] = True
            if not ok and not _is_rate_limit_text(failure_text) \
                    and not _is_dead_session_text(failure_text):
                generic_rejects += 1
            if not ok and _session_reset_due(
                    failure_text, generic_rejects, had_saved_token):
                # Session reset (Samran 2026-12-28): sirf isi feed
                # account ka mara session reset karke ek fresh retry
                # usi attempt me. Fresh login _connect_once ke
                # one-at-a-time lock + pool pause se guzarta hai,
                # login storm nahi. Main/doosra account mehfooz,
                # 429 par reset kabhi nahi.
                _set_status(worker, "authenticating",
                            "Session expired. Signing in again.")
                _reset_feed_session(
                    row["email"], failure_text, force=True)
                generic_rejects = 0
                try:
                    close = getattr(client, "close", None)
                    if close is not None:
                        result = close()
                        if asyncio.iscoroutine(result):
                            await asyncio.wait_for(result, timeout=5)
                except Exception:
                    pass
                client, connected, fresh_held = await _connect_once()
                ok = connected[0] if isinstance(connected, (list, tuple)) else bool(connected)
            if stop.is_set():
                break
            if not ok:
                raise RuntimeError(_connect_failure_text(connected, client))
            if fresh_held:
                # Only a successful FRESH sign-in clears a sign-in cooldown.
                _clear_pool_pause()
            _set_status(worker, "subscribing", "")
            # Signal data source: this live feed client serves
            # Generate/Auto candles, payout and pairs.
            worker["client"] = client
            _remember_good_host(account_id, worker.get("host") or "")
            _set_status(worker, "live", "")
            # Always-warm: push tick seedha store me; chart pair
            # publish bhi wahi se (dedupe dohra tick rokta hai).
            def _on_feed_tick(asset, ts, price, raw=None,
                              _aid=account_id):
                MARKET_STORE.put_tick(asset, ts, price, feed_id=_aid)
                try:
                    if asset == _chart_asset(qb):
                        publish_tick(asset, {
                            "lastPrice": price, "lastTickAt": ts,
                            "lastTickArrivalAt": time.time()}, _aid)
                except Exception:
                    pass
            try:
                client.on_tick(_on_feed_tick)
            except Exception:
                pass
            worker["shard_task"] = asyncio.ensure_future(
                _subscribe_shard(client, account_id, worker, stop))
            attempt = 0
            generic_rejects = 0
            backoff = _backoff_for_error("", 0)
            stream = None
            stream_asset = None
            last_fresh_at = time.time()
            last_stream_reset = 0.0
            while not stop.is_set():
                asset = _chart_asset(qb)
                worker["asset"] = asset
                if stream is None or stream_asset != asset:
                    if stream is not None and stream_asset:
                        try:
                            stop_stream = getattr(
                                client, "stop_candles_stream", None)
                            if stop_stream is not None:
                                result = stop_stream(stream_asset)
                                if asyncio.iscoroutine(result):
                                    await asyncio.wait_for(result, timeout=2)
                        except Exception:
                            pass
                    stream = TickStream(client, asset)
                    stream_asset = asset
                    last_fresh_at = time.time()
                    last_stream_reset = last_fresh_at
                # TickStream.poll is async: without await it returns a
                # coroutine and no feed tick ever reaches the chart.
                state = await asyncio.wait_for(stream.poll(), timeout=3)
                now = time.time()
                if not isinstance(state, dict):
                    state = {}
                arrival = _sec(state.get("lastTickArrivalAt")
                               or state.get("lastTickAt"))
                if arrival and -_FUTURE_TICK_S <= now - arrival <= 6.0:
                    last_fresh_at = now
                    worker["status"] = "live"
                    worker["error"] = ""
                    attempt = 0
                elif now - last_fresh_at > _STALE_RECONNECT_S:
                    # Stream rebuilds did not bring a fresh tick:
                    # reconnect the whole client (saved session,
                    # no sign-in page) instead of sitting stale.
                    raise RuntimeError("feed tick stale, reconnecting")
                elif now - last_fresh_at > 3.0:
                    worker["status"] = "stale"
                if publish_tick(asset, state, account_id):
                    worker["last_tick_at"] = state.get("lastTickArrivalAt") or state.get("lastTickAt")
                # Wedged stream: rebuild it (no relogin) at most
                # every 15s so recovery is fast without a login storm.
                if (now - last_fresh_at > 5.0
                        and now - last_stream_reset >= 5.0):
                    last_stream_reset = now
                    stream = TickStream(client, asset)
                    # last_fresh_at deliberately NOT reset here:
                    # resetting it made the 45s stale-reconnect
                    # above unreachable, so a dead stream sat
                    # 'stale' forever instead of reconnecting.
                # Candle fallback: one feed account per boundary,
                # only when the shown tick is stale. Real complete
                # broker candles warm the cache the chart reads.
                if _claim_candle_fetch(asset, now):
                    try:
                        _got = await _fetch_feed_candles(
                            qb, client, asset, True, 30, wait=False,
                            count=120)
                        if _got is None:
                            # Busy client: free the minute claim
                            # for another feed account.
                            _release_candle_claim(asset, now)
                    except Exception:
                        _release_candle_claim(asset, now)
                # Chart gap-fill: pair khulte/badlte hi missing
                # buckets feed se bharo (claim 30s, side task).
                _gap_task = worker.get("gap_task")
                if _gap_task is None or _gap_task.done():
                    async def _gap_round(_client=client,
                                         _asset=asset):
                        try:
                            await _gap_fill_chart(
                                qb, _client, account_id, _asset)
                        except Exception:
                            pass
                    worker["gap_task"] = asyncio.ensure_future(
                        _gap_round())
                # Signal warmer: keep Generate/Auto candles warm
                # from feed accounts in a side task so the tick
                # poll never waits on a candle fetch. Failure
                # pauses warming only; tick streaming continues.
                warm_task = worker.get("warm_task")
                if (now - float(worker.get("warm_at") or 0) >= _WARM_ROUND_S
                        and now >= float(worker.get("warm_pause_until") or 0)
                        and (warm_task is None or warm_task.done())):
                    worker["warm_at"] = now

                    async def _warm_round(_client=client, _now=now):
                        try:
                            await _warm_signal_round(
                                qb, _client, account_id, _now)
                        except Exception as warm_error:
                            text = str(warm_error).lower()
                            hard = ("429" in text or "403" in text
                                    or "503" in text
                                    or "blocked" in text)
                            worker["warm_pause_until"] = time.time() + (
                                300.0 if hard else 60.0)

                    worker["warm_task"] = asyncio.ensure_future(_warm_round())
                await asyncio.sleep(_POLL_S)
        except Exception as e:
            text = type(e).__name__ + " " + str(e)
            low_err = text.lower()
            is_rate_only = any(k in low_err for k in (
                "429", "rate_limited", "rate limit", "too many",
                "error 1015", "try again later", "being rate limited"))
            is_waf_block = (not is_rate_only) and _is_rate_limit_text(text)
            if not cooldown_recorded:
                _note_pool_rate_limit(
                    text, _backoff_for_error(text, attempt))
            try:
                _clear_dead_feed_session(row["email"], text)
            except Exception:
                pass
            if is_waf_block:
                # Only clear CF cookies on WAF/403/503 challenges; keep cookies on pure 429.
                _clear_poisoned_cookies(row["email"])
                host_rot += 1
                profile_rot += 1
            elif not is_rate_only:
                host_rot += 1
            _msg = _classify_feed_error(text)
            if is_waf_block and host_rot >= len(_MIRROR_HOSTS):
                _msg = (f"Sign-in blocked on {_mirror_host(row, 0)}. "
                        "Use SSID/Cookies or Proxy.")
            _status = _status_for_error(text)
            _set_status(worker, _status, _msg)
            if _status in ("captcha_required", "auth_failed"):
                # Captcha/ghalat password par retry loop bekaar hai
                # aur block barhata hai: Retry ya SSID update par
                # hi dobara chalega. Maujooda SSID bhi mehfooz.
                worker["retry_at"] = None
                backoff = 86400.0
            else:
                backoff = _backoff_for_error(text, attempt)
                if _is_rate_limit_text(text):
                    backoff = max(backoff, _fresh_login_pause_until())
                worker["retry_at"] = time.time() + backoff
            attempt += 1
        finally:
            worker["client"] = None
            # Side tasks belong to this connection: cancelling
            # them stops the old shard/warmer subscribing and
            # fetching on a dead client after reconnect/stop.
            _side = [worker.pop(k, None) for k in
                     ("shard_task", "warm_task", "gap_task")]
            for _task in _side:
                if _task is not None and not _task.done():
                    _task.cancel()
            if any(t is not None for t in _side):
                try:
                    await asyncio.wait_for(asyncio.gather(
                        *[t for t in _side if t is not None],
                        return_exceptions=True), timeout=3)
                except Exception:
                    pass
            if client is not None:
                try:
                    close = getattr(client, "close", None)
                    if close is not None:
                        result = close()
                        if asyncio.iscoroutine(result):
                            await asyncio.wait_for(result, timeout=5)
                except Exception:
                    # Close atke/timeout ho to bhi worker zinda
                    # rahe: finally ki ghalti thread maar deti thi
                    # aur status waiting par hamesha atka rehta tha.
                    pass
        # One login attempt, then backoff. Never a login storm.
        waited = 0.0
        while not stop.is_set() and waited < backoff:
            await asyncio.sleep(1.0)
            waited += 1.0


def _start_worker(row, delay=0.0):
    account_id = row["id"]
    with _LOCK:
        old = _WORKERS.get(account_id)
        if old and old["thread"].is_alive():
            if not old["stop"].is_set():
                return False  # already running, never duplicate
            # Stop-then-start (retry/toggle/restart-stuck): the
            # old thread is still winding down. Dropping this
            # start left the account dead until the next poll;
            # a one-shot watcher starts it once the old thread
            # actually exits, unless toggled off meanwhile.
            old["desired"] = True
            if not old.get("restart_watcher"):
                old["restart_watcher"] = True

                def _watch(_old=old, _row=dict(row)):
                    _old["thread"].join()
                    with _LOCK:
                        if _WORKERS.get(account_id) is _old:
                            _WORKERS.pop(account_id, None)
                        else:
                            return
                    if _old.get("desired"):
                        _start_worker(_row)

                threading.Thread(
                    target=_watch, name="feed-restart-" + account_id,
                    daemon=True).start()
            return True
        stop = threading.Event()
        worker = {"stop": stop, "status": "starting", "error": "",
                  "status_since": time.time(), "last_error": "",
                  "last_error_at": None, "host": "",
                  "last_tick_at": None, "asset": "",
                  "desired": True,
                  "started_at": time.time(), "connect_started_at": None}
        def _run(_row=row, _stop=stop, _worker=worker,
                 _delay=float(delay or 0)):
            try:
                if _delay > 0:
                    _stop.wait(_delay)
                if not _stop.is_set():
                    asyncio.run(_worker_async(_row, _stop, _worker))
            finally:
                # Toggled off/removed: drop the stopping entry.
                # A queued restart (desired) is the watcher's.
                if not _worker.get("desired"):
                    with _LOCK:
                        if _WORKERS.get(account_id) is _worker:
                            _WORKERS.pop(account_id, None)
        thread = threading.Thread(
            target=_run, name="feed-" + account_id, daemon=True)
        worker["thread"] = thread
        _WORKERS[account_id] = worker
        thread.start()
        return True


def _stop_worker(account_id):
    with _LOCK:
        worker = _WORKERS.get(account_id)
        if worker is not None:
            worker["desired"] = False
            worker["client"] = None
            if worker["thread"].is_alive():
                # Keep the entry until the thread exits so a
                # following _start_worker can queue its restart
                # instead of racing a second worker.
                worker["status"] = "stopping"
            else:
                _WORKERS.pop(account_id, None)
    if worker:
        worker["stop"].set()


def _restart_stuck_workers(rows=None):
    """Restart only a worker stuck in starting/connecting.

    A connect that hangs past the watchdog window is stopped and
    that one account starts fresh; live accounts are untouched.
    Called from start_all, which the status list polls, so a
    stuck third account recovers by itself instead of sitting
    on 'starting' until the app is reopened.
    """
    now = time.time()
    for row in (rows if rows is not None else _load_store()):
        if not row.get("enabled", True):
            continue
        worker = _WORKERS.get(row.get("id")) or {}
        thread = worker.get("thread")
        if not thread or not thread.is_alive():
            continue
        if worker.get("status") in ("waiting", "blocked",
                                     "auth_failed", "error"):
            # Backoff khatam honay ke 60s baad bhi waiting hai to
            # worker so gaya/marr gaya hai: sirf wahi account
            # restart karo. Waqt se pehle kabhi nahi, taake rate
            # limit par login storm na bane.
            retry_at = float(worker.get("retry_at") or 0)
            if retry_at and now - retry_at > 60.0:
                _stop_worker(row["id"])
                _start_worker(row)
            continue
        if worker.get("status") not in ("starting", "connecting",
                                         "authenticating",
                                         "ws_connecting",
                                         "subscribing"):
            continue
        if worker.get("status") in ("connecting", "authenticating",
                                     "ws_connecting", "subscribing"):
            # Queued behind the fresh-login lock: no connect has
            # started yet, restarting it only sends it back to
            # 'starting'. Only a hung actual connect restarts.
            started_at = float(worker.get("connect_started_at") or 0)
            if not started_at:
                continue
        else:
            started_at = float(worker.get("started_at") or 0)
        if started_at and now - started_at > _STUCK_AFTER_S:
            _stop_worker(row["id"])
            _start_worker(row)


def _enforce_account_limit(rows):
    """Keep at most MAX_FEED_ACCOUNTS feed accounts enabled.

    Installs from the old limit-7 build can hold more saved rows
    than the new limit. Extra accounts are never deleted: the
    first five enabled rows keep running, later enabled rows are
    switched off (saved, with their session folder kept) so the
    app never runs more feed logins than the limit, and the user
    can swap one in by turning another off. Returns
    (changed, ids_switched_off).
    """
    enabled = 0
    changed = False
    switched_off = []
    for row in rows:
        if not row.get("enabled", True):
            continue
        enabled += 1
        if enabled > MAX_FEED_ACCOUNTS:
            row["enabled"] = False
            changed = True
            switched_off.append(row.get("id"))
    return changed, switched_off


def start_all():
    """Start every enabled feed account. Safe to call repeatedly."""
    try:
        # OTA rollback check (2026-12-29): confirm na hui update
        # 2 boot fail ho to purani files khud wapas. Feed logic
        # is se nahi badalti.
        import ota_update
        ota_update.boot_check()
    except Exception:
        pass
    try:
        _purge_cleared_data_leftovers()
    except Exception:
        pass
    try:
        hydrate_store_from_db()
    except Exception:
        pass
    try:
        install_primary_gate()
    except Exception:
        pass
    try:
        with _STORE_LOCK:
            rows = _load_store()
            changed, switched_off = _enforce_account_limit(rows)
            if changed:
                _save_store(rows)
                for account_id in switched_off:
                    _stop_worker(account_id)
            _restart_stuck_workers(rows)
            fresh_pos = 0
            for row in rows:
                if row.get("enabled", True):
                    # Saved-token foran parallel; fresh-login wale
                    # 1.5s stagger se (anti-flood), login lock alag hai.
                    delay = 0.0
                    try:
                        if _login_needs_lock(row.get("email") or ""):
                            delay = _FRESH_LOGIN_GAP_S * fresh_pos
                            fresh_pos += 1
                    except Exception:
                        delay = 0.0
                    _start_worker(row, delay=delay)
    except Exception:
        pass
    return True


def stop_all():
    with _LOCK:
        ids = list(_WORKERS)
    for account_id in ids:
        _stop_worker(account_id)


def handle_action(data):
    """Feed-account API. Returns (obj, http_code). Short English only."""
    if not isinstance(data, dict):
        return {"error": "Unknown feed action."}, 400
    # OTA update dispatch (2026-12-29): maujooda gate se hi
    # ota_update ko jata hai; feed actions waisay hi hain.
    if data.get("ota_action"):
        import ota_update
        return ota_update.handle_action(data)
    # Whole read-modify-write under the store lock: two
    # concurrent actions (double-tap add/toggle) must not each
    # load, mutate and save over the other's change.
    with _STORE_LOCK:
        try:
            return _handle_action_locked(data)
        except RuntimeError as exc:
            # Corrupt store that could not be preserved: report
            # it instead of saving over the accounts.
            return {"error": str(exc)}, 500


def _handle_action_locked(data):
    action = str(data.get("feed_action") or "").strip().lower()
    rows = _load_store()
    # Old limit-7 installs: switch extras off (never delete) so
    # this list, and every worker start below, stays within 5.
    _changed, _switched_off = _enforce_account_limit(rows)
    if _changed:
        _save_store(rows)
        for _account_id_off in _switched_off:
            _stop_worker(_account_id_off)

    if action in ("health", "pairs_status", "market_status"):
        return {"ok": True, "data_source": market_status().get("data_source"), "market": market_status()}, 200

    if action == "list":
        # Persist any repaired ids, and make sure every enabled
        # account actually has a worker: an enabled row with no
        # live worker would otherwise read 'starting' forever.
        # start_all only starts missing/dead workers, so polling
        # this list can never become a login storm.
        _repaired, changed = _repair_rows(rows)
        if changed:
            _save_store(rows)
        try:
            start_all()
        except Exception:
            pass
        return {"ok": True, "accounts": [_public(r) for r in rows],
                "max": MAX_FEED_ACCOUNTS,
                "market": market_status()}, 200

    if action == "otp":
        account_id = str(data.get("id") or "")
        code = str(data.get("code") or data.get("otp") or "").strip()
        worker = _WORKERS.get(account_id) or {}
        future = worker.get("otp_future")
        loop = worker.get("otp_loop")
        if not code.isdigit():
            return {"error": "Enter the numeric PIN."}, 400
        if future is None or loop is None or future.done():
            return {"error": "No PIN is being requested."}, 409
        loop.call_soon_threadsafe(
            lambda: None if future.done() else future.set_result(code))
        return {"ok": True, "message": "PIN sent."}, 200

    if action == "retry":
        account_id = str(data.get("id") or "")
        match = [r for r in rows if r.get("id") == account_id]
        if not match:
            return {"error": "Account not found."}, 404
        # Do NOT clear the global pool pause on a single-account retry:
        # doing so releases every other waiting account into /sign-in/
        # at the same moment and restarts the 429 storm.
        pause_remain = _fresh_login_pause_until()
        needs_fresh = _login_needs_lock(match[0].get("email"))
        _clear_poisoned_cookies(match[0].get("email"))
        _stop_worker(account_id)
        if match[0].get("enabled", True):
            _start_worker(match[0])
        resp = {"ok": True, "accounts": [_public(r) for r in rows]}
        if needs_fresh and pause_remain > 0:
            mins = int(pause_remain // 60)
            when = ("%dm %ds" % (mins, int(pause_remain % 60))) if mins \
                else ("%ds" % int(math.ceil(pause_remain)))
            resp["message"] = (
                f"Rate limit cooldown active. Retrying automatically in {when}.")
        return resp, 200

    if action == "main_use_ssid":
        # Direct Main Account session connect (bypasses /sign-in/ when blocked by 403/CAPTCHA).
        email = str(data.get("email") or "").strip().lower()
        ssid = _normalize_ssid(data.get("ssid"))
        cookies = str(data.get("cookies") or "").strip() or None
        demo_raw = data.get("demo", True)
        if isinstance(demo_raw, str):
            demo = demo_raw.strip().lower() in ("1", "true", "demo", "practice", "yes", "on")
        else:
            demo = bool(demo_raw)
        if not email or "@" not in email:
            return {"error": "Enter your Quotex email address."}, 400
        if not ssid or len(ssid) < 8:
            return {"error": "Paste a valid SSID token from your browser."}, 400
        qb = _qb()
        sess_path = _session_file()
        lock = None
        try:
            from pyquotex.config import session_lock as lock
            from pyquotex.network.stealth import select_profile
            ua = select_profile(seed=email).user_agent
        except Exception:
            ua = _UA
        if lock is not None:
            lock.acquire()
        try:
            existing_all = {}
            try:
                with open(sess_path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    existing_all = loaded
            except Exception:
                existing_all = {}
            prev = existing_all.get(email) if isinstance(existing_all.get(email), dict) else {}
            existing_all[email] = {
                "token": ssid,
                "cookies": cookies if cookies is not None else prev.get("cookies"),
                "user_agent": prev.get("user_agent") or ua,
            }
            if "Chrome/150.0.0.0" in str(existing_all[email]["user_agent"]):
                existing_all[email]["user_agent"] = ua
            os.makedirs(os.path.dirname(os.path.abspath(sess_path)), exist_ok=True)
            _atomic_write(sess_path, lambda f: json.dump(existing_all, f, indent=2))
        finally:
            if lock is not None:
                lock.release()
        # Persist email + demo mode via mobile_app.save_env (never overwrites unrelated keys).
        try:
            mobile = sys.modules.get("mobile_app")
            if mobile is not None and callable(getattr(mobile, "save_env", None)):
                mobile.save_env({
                    "QUOTEX_EMAIL": email,
                    "QUOTEX_DEMO": "1" if demo else "0",
                })
        except Exception:
            pass
        try:
            qb.LIVE_STATE.update(
                quotex_login_verified=True,
                quotex_verified_at=time.time(),
            )
            if callable(getattr(qb, "write_file", None)):
                qb.write_file()
        except Exception:
            pass
        try:
            if callable(getattr(qb, "start_standalone_feed", None)):
                qb.start_standalone_feed()
        except Exception:
            pass
        try:
            mobile = sys.modules.get("mobile_app")
            if mobile is not None and callable(getattr(mobile, "_start_post_login_discovery", None)):
                mobile._start_post_login_discovery()
        except Exception:
            pass
        return {
            "ok": True,
            "mode": "DEMO" if demo else "REAL",
            "message": "Session saved — connected directly using SSID/Cookies.",
        }, 200

    if action in ("update_session", "use_ssid"):
        # Failed card se seedha SSID/Cookies/Proxy update: wahi
        # account in-place, duplicate nahi, sign-in bypass.
        account_id = str(data.get("id") or "")
        match = [r for r in rows if r.get("id") == account_id]
        if not match:
            return {"error": "Account not found."}, 404
        row = match[0]
        raw_ssid = str(data.get("ssid") or "").strip()
        if raw_ssid:
            row["ssid"] = _normalize_ssid(raw_ssid)
        for key in ("cookies", "proxy"):
            value = str(data.get(key) or "").strip()
            if value:
                row[key] = value
        if not row.get("ssid"):
            return {"error": "Paste SSID to connect."}, 400
        _save_store(rows)
        # SSID connect bypasses the pool pause by itself;
        # clearing it globally would release every other
        # account's fresh login into the rate limit too.
        _stop_worker(account_id)
        if row.get("enabled", True):
            _start_worker(row)
        return {"ok": True, "accounts": [_public(r) for r in rows],
                "message": "Session updated. Connecting feed."}, 200

    if action == "add":
        email = str(data.get("email") or "").strip().lower()
        password = str(data.get("password") or "")
        norm_ssid = _normalize_ssid(data.get("ssid"))
        if not email or "@" not in email:
            return {"error": "Enter a valid email address."}, 400
        account_id = _account_id(email)
        existing = [r for r in rows if r.get("id") == account_id]
        if not password and not norm_ssid and not existing:
            return {"error": "Enter your password."}, 400
        if not existing and len(rows) >= MAX_FEED_ACCOUNTS:
            return {"error": "Feed account limit reached."}, 400
        # Re-adding a saved account updates it in place. It starts
        # only if it was already on or a slot is free, so updating
        # an extra saved account can never run a sixth feed login.
        others_on = sum(1 for r in rows
                        if r.get("id") != account_id
                        and r.get("enabled", True))
        was_on = bool(existing and existing[0].get("enabled", True))
        _old = existing[0] if existing else {}
        row = {"id": account_id, "email": email,
               "password": password or _old.get("password") or "",
               "ssid": norm_ssid or _old.get("ssid") or "",
               "cookies": str(data.get("cookies") or "").strip() or _old.get("cookies") or "",
               "proxy": str(data.get("proxy") or "").strip() or _old.get("proxy") or "",
               "last_good_host": (existing[0].get("last_good_host")
                                  if existing else ""),
               "enabled": was_on or others_on < MAX_FEED_ACCOUNTS}
        if existing:
            rows = [row if r.get("id") == account_id else r for r in rows]
        else:
            rows = rows + [row]
        _save_store(rows)
        # Adding an account must not clear the pool-wide
        # rate-limit pause for every other fresh login.
        _stop_worker(account_id)
        if row["enabled"]:
            _start_worker(row)
            message = "Feed account added. Feed only, no trades."
        else:
            message = ("Feed account saved. Turn one off to start it.")
        return {"ok": True, "accounts": [_public(r) for r in rows],
                "message": message}, 200

    if action in ("remove", "toggle"):
        account_id = str(data.get("id") or "")
        match = [r for r in rows if r.get("id") == account_id]
        if not match:
            return {"error": "Account not found."}, 404
        if action == "remove":
            _stop_worker(account_id)
            _remove_feed_session(match[0].get("email"))
            rows = [r for r in rows if r.get("id") != account_id]
            _save_store(rows)
            shutil.rmtree(os.path.join(_root(), account_id), ignore_errors=True)
            return {"ok": True, "accounts": [_public(r) for r in rows],
                    "message": "Feed account removed."}, 200
        row = match[0]
        # Per-account On/Off: the button sends the exact target
        # state for THIS id only. Repeating the same request (or a
        # double tap) can never flip it back or touch any other
        # account. No target sent = flip this account only.
        if "enabled" in data:
            target = data.get("enabled")
            if isinstance(target, str):
                target = target.strip().lower() in ("1", "true", "on", "yes")
            target = bool(target)
        else:
            target = not bool(row.get("enabled", True))
        if target and not row.get("enabled", True):
            others_on = sum(1 for r in rows
                            if r.get("id") != account_id
                            and r.get("enabled", True))
            if others_on >= MAX_FEED_ACCOUNTS:
                return {"error": ("Feed account limit reached. "
                                  "Turn one off first."),
                        "accounts": [_public(r) for r in rows],
                        "max": MAX_FEED_ACCOUNTS}, 400
        row["enabled"] = target
        _save_store(rows)
        if row["enabled"]:
            _start_worker(row)
        else:
            _stop_worker(account_id)
        return {"ok": True, "accounts": [_public(r) for r in rows]}, 200

    return {"error": "Unknown feed action."}, 400
