"""Persistent sanitized candle store (Samran 2026-12-29).

Har pair/timeframe ki asal Quotex candles SAMRAN_DATA_DIR/
candles.db (SQLite, WAL) me mehfooz rehti hain taake app
dobara khulte hi chart/signal garam mile, "Not enough fresh
candles" na aaye. Kharab/cross-pair candle (0, NaN, doosre
pair ki 15000+ wali bar) kabhi store/render nahi hoti:
per-asset sanitizer median reference se FX/OTC par +-5%
(crypto/index par +-15%) bahar wali bar gira deta hai,
Y-axis phailti nahi (CAD/CHF 0.57858 par 0.85 spike,
2026-12-29). Login/session files
is module ka kaam nahi; OTA inhe protected rakhta hai.
"""
import copy
import math
import os
import queue
import sqlite3
import threading
import time

_MAX_PER_PAIR = 15000  # >= 1 week of M1 (10080) + margin
_RETENTION_S = 30 * 24 * 3600


def normalize_asset(asset):
    """USD/NGN_otc, USDNGN_otc, usdngn-otc -> USDNGN_OTC."""
    text = str(asset or "").strip().upper()
    for ch in ("/", "-", " ", "."):
        text = text.replace(ch, "")
    return text


def _stored_asset(asset):
    """DB key: EUR/USD_otc -> EURUSD_otc (store key jaisa)."""
    text = normalize_asset(asset)
    return text[:-4] + "_otc" if text.endswith("_OTC") else text


_CRYPTO_KEYS = ("BTC", "ETH", "LTC", "XRP", "SOL", "DOGE",
                "ADA", "BNB", "TRX", "DOT", "LINK", "MATIC",
                "AVAX", "SHIB", "XLM", "ATOM", "NEAR", "UNI")
_INDEX_KEYS = ("US100", "US500", "US30", "NAS100", "SPX500",
               "DJ30", "DAX", "FTSE", "NIKKEI", "AUS200",
               "UK100", "GER30", "FRA40", "JP225", "HK50",
               "XAU", "XAG", "BRENT", "WTI", "USOIL", "UKOIL")


def deviation_cap(asset):
    """FX/OTC 5%, crypto/index/commodity 15% (2026-12-29).

    CAD/CHF jaisi FX pair ek minute me 5% nahi hilti; 0.85
    wali bar 0.57858 se 47% door hai, cross-pair/corrupt hi
    hai. Crypto/index asal me tez hil sakte hain, wahan 15%.
    """
    text = normalize_asset(asset)
    core = text[:-4] if text.endswith("_OTC") else text
    if any(core.startswith(k) or core.endswith(k)
           for k in _CRYPTO_KEYS + _INDEX_KEYS):
        return 0.15
    return 0.05


def candle_range_ok(row, period=60, asset=""):
    """M1 range close ke 3% se zyada FX par mumkin nahi.

    Period bara ho to hadd usi hisaab se dheeli: M5 par 3%
    wali sakhti asal move gira degi, is liye sirf M1 (aur
    us se chhota) par 3%, baqi par deviation cap hi kaafi.
    """
    if int(period or 60) > 60 or deviation_cap(asset) > 0.05:
        return True
    close = _price(row.get("close"))
    high = _price(row.get("high"))
    low = _price(row.get("low"))
    if None in (close, high, low):
        return False
    return (high - low) / close <= 0.03


def _median(values):
    vals = sorted(values)
    return vals[len(vals) // 2] if vals else None


def _sec(value):
    """Epoch seconds from s/ms/us/ns; 0 if unusable or future."""
    if isinstance(value, bool):
        return 0.0
    try:
        sec = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(sec):
        return 0.0
    while sec > 4e9:  # ms/us/ns epochs dwarf plausible seconds
        sec /= 1000.0
    if sec <= 1e9 or sec > time.time() + 300:
        return 0.0
    return sec


def _period(value):
    try:
        per = int(value or 60)
    except (TypeError, ValueError):
        per = 60
    return max(1, min(per, 86400))


def _price(value):
    if isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) and v > 0 else None


def sanitize_candles(asset, candles, period=60, reference=None):
    """Clean sorted deduped candles for ONE asset only.

    Cross-asset bar, <=0/NaN/inf/bool, high<low, M1 range
    >3% aur median reference se FX/OTC +-5% (crypto/index
    +-15%) bahar ki OHLC wali bar drop. Reference pichli
    20 qabool-shuda candles ke closes ka rolling median
    hai (shuru me diya gaya reference ya batch median), taake
    asal trend ki purani candles na giren aur ek corrupt
    spike (CAD/CHF 0.57858 par 0.85) kabhi pass na ho.
    """
    target = normalize_asset(asset)
    per = _period(period)
    if not target:
        return []
    collected = []
    for raw in candles or []:
        if not isinstance(raw, dict):
            continue
        bad_asset = False
        for key in ("asset", "symbol", "pair"):
            other = raw.get(key)
            if other and normalize_asset(other) != target:
                bad_asset = True
                break
        if bad_asset:
            continue
        sec = _sec(raw.get("time", raw.get("ts")))
        o = _price(raw.get("open"))
        h = _price(raw.get("high", raw.get("max")))
        l = _price(raw.get("low", raw.get("min")))
        c = _price(raw.get("close"))
        if not sec or None in (o, h, l, c) or h < l:
            continue
        bucket = int(sec // per) * per
        collected.append((sec, {"time": float(bucket), "open": o,
                                 "high": max(h, o, c),
                                 "low": min(l, o, c), "close": c}))
    # Duplicate bucket merge (not last-wins): first open by tick
    # time, widest high/low, last close.
    clean = {}
    for _sec_ts, row in sorted(collected, key=lambda x: x[0]):
        prev = clean.get(row["time"])
        if prev is None:
            clean[row["time"]] = row
        else:
            prev["high"] = max(prev["high"], row["high"])
            prev["low"] = min(prev["low"], row["low"])
            prev["close"] = row["close"]
    rows = [clean[k] for k in sorted(clean)]
    if not rows:
        return rows
    cap = deviation_cap(asset)
    ref = _price(reference)
    if ref is None:
        ref = _median([r["close"] for r in rows[:20]])
    accepted = []
    recent = []
    pending = []  # jump candidates awaiting confirmation
    for r in rows:
        cur_ref = _median(recent[-20:]) if recent else ref
        if not candle_range_ok(r, per, asset):
            pending = []
            continue
        if cur_ref and all(
                abs(r[k] - cur_ref) / cur_ref <= cap
                for k in ("open", "high", "low", "close")):
            pending = []
            accepted.append(r)
            recent.append(r["close"])
            continue
        # Deviation outlier: a lone spike stays dropped, but 3
        # mutually-consistent bars at a new level re-anchor the
        # guard (genuine jump / corrupt first reference must not
        # lock out every later legit candle, and purge_corrupt
        # must not delete a legit post-jump segment).
        if pending and abs(r["close"] - pending[0]["close"]) \
                / pending[0]["close"] > cap:
            pending = []
        pending.append(r)
        if len(pending) >= 3:
            for held in pending:
                accepted.append(held)
                recent.append(held["close"])
            pending = []
    accepted.sort(key=lambda r: r["time"])
    return accepted

def find_gaps(candles, period=60, now=None, tail=200):
    """Missing buckets in latest `tail` bars + gap to live bucket."""
    per = _period(period)
    times = sorted({int(_sec(c.get("time")) // per) * per
                    for c in (candles or [])
                    if isinstance(c, dict) and _sec(c.get("time"))})
    try:
        tail = max(0, min(int(tail), 100000))
    except (TypeError, ValueError):
        tail = 200
    times = times[-tail:] if tail else []
    gaps = []
    for prev, nxt in zip(times, times[1:]):
        t = prev + per
        while t < nxt:
            gaps.append(t)
            t += per
    if times and now is not None:
        live_bucket = int(float(now) // per) * per
        t = times[-1] + per
        while t < live_bucket:
            gaps.append(t)
            t += per
    return gaps


def contiguous_tail(candles, period=60):
    """Longest unbroken ascending run ending at the newest bar."""
    per = _period(period)
    rows = {}
    for c in sorted((c for c in (candles or [])
                     if isinstance(c, dict) and _sec(c.get("time"))),
                    key=lambda c: _sec(c["time"])):
        bucket = int(_sec(c["time"]) // per) * per
        prev = rows.get(bucket)
        if prev is None:
            rows[bucket] = dict(c)
        else:  # duplicate bucket merge, not last-wins
            merged = dict(prev)
            for hi in ("high", "max"):
                if _price(c.get(hi)) and _price(merged.get(hi)):
                    merged[hi] = max(_price(c.get(hi)), _price(merged.get(hi)))
            for lo in ("low", "min"):
                if _price(c.get(lo)) and _price(merged.get(lo)):
                    merged[lo] = min(_price(c.get(lo)), _price(merged.get(lo)))
            if _price(c.get("close")):
                merged["close"] = c["close"]
            rows[bucket] = merged
    if not rows:
        return []
    newest = max(rows)
    start = newest
    while start - per in rows:
        start -= per
    return [rows[t] for t in range(start, newest + per, per)]


class CandleDB:
    """Thread-safe WAL SQLite store + batched background writer."""

    def __init__(self, data_dir=None):
        base = (data_dir or os.environ.get("SAMRAN_DATA_DIR")
                or os.path.expanduser("~/.stratex"))
        self.path = os.path.join(str(base), "candles.db")
        self._lock = threading.Lock()
        self._writer_lock = threading.Lock()
        self._queue = queue.Queue(maxsize=2000)
        self._writer = None
        self._ready = False
        self._closed = False
        self._purged = set()
        self._conn = None
        self._seq = 0
        self._seq_lock = threading.Lock()
        # (asset, period) -> (seq, {ts,...}) of newest sync write,
        # so a stale queued async write cannot overwrite it.
        self._sync_writes = {}
        try:
            os.makedirs(str(base), exist_ok=True)
            with self._connect() as conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS candles ("
                    "asset TEXT NOT NULL, period INTEGER NOT NULL,"
                    "ts INTEGER NOT NULL, open REAL NOT NULL,"
                    "high REAL NOT NULL, low REAL NOT NULL,"
                    "close REAL NOT NULL, source TEXT,"
                    "updated_at INTEGER NOT NULL,"
                    "PRIMARY KEY (asset, period, ts))")
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_candles_range "
                    "ON candles (asset, period, ts DESC)")
            self._ready = True
        except Exception:
            self._ready = False

    def _connect(self):
        # Lag fix (2026-12-29): har DB op par naya connection +
        # WAL pragma phone par mehnga tha aur global lock ke
        # peeche chart/signal reads rukti thin. Ek hi connection
        # reuse karo; saare callers self._lock ke andar hain.
        if self._conn is None:
            conn = sqlite3.connect(self.path, timeout=5,
                                   check_same_thread=False)
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=NORMAL")
                conn.execute("PRAGMA cache_size=-2000")
            except Exception:
                conn.close()
                raise
            self._conn = conn
        return self._conn

    def _next_seq(self):
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def close(self, timeout=5.0):
        """Flush queued writes, stop writer, close connection."""
        if self._closed:
            return
        self.flush(timeout=timeout)
        self._closed = True
        self._ready = False
        try:
            self._queue.put_nowait(None)  # wake idle writer to exit
        except queue.Full:
            pass
        with self._writer_lock:
            writer = self._writer
            self._writer = None
        if writer is not None and writer.is_alive() \
                and writer is not threading.current_thread():
            writer.join(timeout=2.0)
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                self._conn = None

    # -- writes -------------------------------------------------
    def upsert(self, asset, candles, period=60, source="feed",
               reference=None, _seq=None):
        """Sanitize + upsert now; returns rows written."""
        seq = self._next_seq() if _seq is None else _seq
        rows = sanitize_candles(asset, candles, period, reference)
        if not rows or not self._ready or self._closed:
            return 0
        per = _period(period)
        key = (_stored_asset(asset), per)
        now = int(time.time())
        try:
            # Stale-check, write and sync-record all under _lock:
            # checking before the lock left a race where the
            # writer passed the check, then overwrote the sync
            # write that committed in between.
            with self._lock:
                if _seq is not None:
                    sync = self._sync_writes.get(key)
                    if sync and seq < sync[0]:
                        rows = [r for r in rows
                                if int(r["time"]) not in sync[1]]
                        if not rows:
                            return 0
                data = [(key[0], per, int(r["time"]),
                         r["open"], r["high"], r["low"], r["close"],
                         str(source or "feed"), now) for r in rows]
                with self._connect() as conn:
                    conn.executemany(
                        "INSERT INTO candles VALUES (?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(asset, period, ts) DO UPDATE SET "
                        "open=excluded.open, high=excluded.high,"
                        "low=excluded.low, close=excluded.close,"
                        "source=excluded.source,"
                        "updated_at=excluded.updated_at", data)
                if _seq is None:
                    self._sync_writes[key] = (
                        seq, {int(r["time"]) for r in rows})
            return len(data)
        except Exception:
            return 0

    def upsert_async(self, asset, candles, period=60,
                     source="feed", reference=None):
        """Queue for background writer: live tick/trade na ruke."""
        if not self._ready or self._closed or not candles:
            return False
        seq = self._next_seq()
        # Deep copy: caller mutating candle dicts after queueing
        # must not change what the writer eventually stores.
        item = (asset, copy.deepcopy(list(candles)), _period(period),
                source, reference, seq)
        with self._writer_lock:
            try:
                self._queue.put_nowait(item)
            except queue.Full:
                return False
            if self._writer is None or not self._writer.is_alive():
                self._writer = threading.Thread(
                    target=self._drain, name="candle-db-writer",
                    daemon=True)
                self._writer.start()
        return True

    def _drain(self):
        while True:
            try:
                item = self._queue.get(timeout=30)
            except queue.Empty:
                # Re-check under the writer lock so an item queued
                # just as we exit is not stranded without a writer.
                with self._writer_lock:
                    if self._queue.empty():
                        if self._writer is threading.current_thread():
                            self._writer = None
                        return
                continue
            if item is None:  # close sentinel
                self._queue.task_done()
                with self._writer_lock:
                    if self._writer is threading.current_thread():
                        self._writer = None
                return
            batch = [item]
            while len(batch) < 50:
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            try:
                for entry in batch:
                    if entry is None:
                        continue
                    asset, candles, per, source, ref, seq = entry
                    self.upsert(asset, candles, per, source, ref,
                                _seq=seq)
            finally:
                for _ in batch:
                    self._queue.task_done()

    def flush(self, timeout=5.0):
        """Test/shutdown: queued writes mukammal honay do."""
        try:
            deadline = time.time() + max(0.0, float(timeout))
        except (TypeError, ValueError):
            deadline = time.time() + 5.0
        while time.time() < deadline:
            # unfinished_tasks, not empty(): a batch being written
            # right now still counts as not flushed.
            if self._queue.unfinished_tasks == 0:
                return True
            time.sleep(0.01)
        return self._queue.unfinished_tasks == 0

    # -- reads --------------------------------------------------

    def purge_corrupt(self, asset, period=60):
        """DB me pehle se saved corrupt spike rows delete karo.

        Har (asset, period) par pehli read par ek dafa: saari
        rows sanitizer se guzren, jo bar qabool na ho (0.85
        spike jaisi) woh DB se hi hat jaye taake chart open
        par purani kharab candle dobara na aaye. Asal candles
        kabhi nahi girtin — wahi 5%/range guard hai.
        """
        if not self._ready:
            return 0
        per = _period(period)
        key = (_stored_asset(asset), per)
        if key in self._purged:
            return 0
        try:
            with self._lock, self._connect() as conn:
                rows = conn.execute(
                    "SELECT ts,open,high,low,close FROM candles "
                    "WHERE asset=? AND period=? ORDER BY ts",
                    (key[0], per)).fetchall()
                if not rows:
                    self._purged.add(key)
                    return 0
                raw = [{"time": float(ts), "open": o, "high": h,
                        "low": l, "close": c}
                       for ts, o, h, l, c in rows]
                keep = {int(r["time"]) for r in
                        sanitize_candles(asset, raw, per)}
                bad = [int(ts) for ts, *_ in rows
                       if int(ts) not in keep]
                # Aadhi se zyada rows gir rahi hon to reference
                # hi mashkook hai (pair ki asal price badal
                # chuki ho sakti hai) — purge rok do, render
                # guard phir bhi chart bachayega.
                if len(bad) > max(5, len(rows) // 2):
                    return 0
                conn.executemany(
                    "DELETE FROM candles WHERE asset=? "
                    "AND period=? AND ts=?",
                    [(key[0], per, ts) for ts in bad])
                # Mark purged only after the delete succeeded, so
                # a failed purge is retried on the next read.
                self._purged.add(key)
                return len(bad)
        except Exception:
            return 0

    def get_candles(self, asset, period=60, limit=420,
                    end_ts=None):
        if not self._ready:
            return []
        per = _period(period)
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 420
        if limit <= 0:
            return []
        limit = min(limit, _MAX_PER_PAIR)
        end_sec = _sec(end_ts) if end_ts else 0.0
        self.purge_corrupt(asset, per)
        try:
            with self._lock, self._connect() as conn:
                if end_sec:
                    cur = conn.execute(
                        "SELECT ts,open,high,low,close FROM candles "
                        "WHERE asset=? AND period=? AND ts<=? "
                        "ORDER BY ts DESC LIMIT ?",
                        (_stored_asset(asset), per,
                         int(end_sec), limit))
                else:
                    cur = conn.execute(
                        "SELECT ts,open,high,low,close FROM candles "
                        "WHERE asset=? AND period=? "
                        "ORDER BY ts DESC LIMIT ?",
                        (_stored_asset(asset), per, limit))
                rows = cur.fetchall()
        except Exception:
            return []
        out = [{"time": float(ts), "open": o, "high": h,
                "low": l, "close": c}
               for ts, o, h, l, c in reversed(rows)]
        return sanitize_candles(asset, out, per)

    def latest_ts(self, asset, period=60):
        rows = self.get_candles(asset, period, limit=1)
        return int(rows[-1]["time"]) if rows else None

    def count(self, asset, period=60):
        if not self._ready:
            return 0
        try:
            with self._lock, self._connect() as conn:
                return int(conn.execute(
                    "SELECT COUNT(*) FROM candles WHERE asset=? "
                    "AND period=?",
                    (_stored_asset(asset),
                     _period(period))).fetchone()[0])
        except Exception:
            return 0

    def coverage(self, asset, period=60):
        """(count, oldest_ts, newest_ts) for week-backfill checks."""
        if not self._ready:
            return 0, None, None
        try:
            with self._lock, self._connect() as conn:
                row = conn.execute(
                    "SELECT COUNT(*), MIN(ts), MAX(ts) FROM candles "
                    "WHERE asset=? AND period=?",
                    (_stored_asset(asset),
                     _period(period))).fetchone()
            return int(row[0] or 0), row[1], row[2]
        except Exception:
            return 0, None, None

    def assets(self, period=60):
        if not self._ready:
            return []
        try:
            with self._lock, self._connect() as conn:
                return [r[0] for r in conn.execute(
                    "SELECT DISTINCT asset FROM candles "
                    "WHERE period=?", (_period(period),))]
        except Exception:
            return []

    def cleanup(self, now=None):
        """Retention: 30 din / pair 5000 candles se zyada nahi."""
        if not self._ready:
            return 0
        cutoff = int(now or time.time()) - _RETENTION_S
        removed = 0
        for _asset in self.assets(60):
            self._purged.discard((_stored_asset(_asset), 60))
            removed += self.purge_corrupt(_asset, 60)
        try:
            with self._lock, self._connect() as conn:
                cur = conn.execute(
                    "DELETE FROM candles WHERE ts < ?", (cutoff,))
                removed += cur.rowcount or 0
                pairs = conn.execute(
                    "SELECT asset, period, COUNT(*) FROM candles "
                    "GROUP BY asset, period").fetchall()
                for asset, per, n in pairs:
                    if n > _MAX_PER_PAIR:
                        cur = conn.execute(
                            "DELETE FROM candles WHERE asset=? "
                            "AND period=? AND ts NOT IN ("
                            "SELECT ts FROM candles WHERE asset=? "
                            "AND period=? ORDER BY ts DESC LIMIT ?)",
                            (asset, per, asset, per, _MAX_PER_PAIR))
                        removed += cur.rowcount or 0
        except Exception:
            pass
        return removed


_DB = None
_DB_LOCK = threading.Lock()


def get_db(data_dir=None):
    global _DB
    with _DB_LOCK:
        want = (os.path.join(str(data_dir), "candles.db")
                if data_dir else None)
        if _DB is not None and want and _DB.path != want:
            _DB.close()  # data_dir switch must not leak the old DB
            _DB = None
        if _DB is not None and not _DB._ready:
            # Init failure is not cached forever: retry (the data
            # dir may have become writable since).
            _DB.close()
            _DB = None
        if _DB is None:
            _DB = CandleDB(data_dir)
        return _DB


def close_db():
    global _DB
    with _DB_LOCK:
        if _DB is not None:
            _DB.close()
            _DB = None
