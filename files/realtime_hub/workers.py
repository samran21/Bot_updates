"""Isolated multiprocessing (spawn-safe) workers for Data Plane and Execution Plane.

Key reliability & stealth protections:
- Unique per-account session file (`PYQUOTEX_SESSION_FILE`) + per-account spoofed
  browser TLS/header profile (`PYQUOTEX_BROWSER_PROFILE`) + per-account proxy.
- Automatic Quotex mirror host rotation (`qxbroker.com`, `quotex.com`, `qxbroker.io`,
  `quotex.io`) and profile rotation on Cloudflare / login-page blocks.
- Optional `session_only` mode so workers connect directly via cached/imported SSID
  without ever touching the Cloudflare-protected `/sign-in/` page.
- Staggered startup + paced asset subscriptions to avoid anti-flood feed throttling.
- Active anti-pause watchdog: soft re-subscribes paused assets after `soft_pause_seconds`,
  and cleanly recycles the socket after `hard_pause_seconds` while backup feeds take over.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import queue as py_queue
import random
import re
import time
import uuid
from typing import Any

logger = logging.getLogger("realtime_hub.workers")



_HOST_RE = re.compile(
    r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$")
_ASSET_RE = re.compile(r"^[A-Za-z0-9_./-]{2,32}$")


def _clean_hosts(hosts: Any, fallbacks: Any = None) -> list[str]:
    """Valid deduped hostnames; never empty (modulo-zero guard)."""
    out: list[str] = []
    for source in (hosts, fallbacks):
        if isinstance(source, (list, tuple)):
            for h in source:
                if isinstance(h, str):
                    h = h.strip().lower()
                    if _HOST_RE.match(h) and h not in out:
                        out.append(h)
        if out:
            break
    return out or ["qxbroker.com"]


def _valid_amount(value: Any, lo: float, hi: float) -> float | None:
    """Finite rounded amount in range, else None (NaN-safe)."""
    if isinstance(value, bool):
        return None
    try:
        amount = round(float(value), 2)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(amount) or amount < lo or amount > hi:
        return None
    return amount


async def _sleep_or_stop(stop_event: Any, seconds: float) -> None:
    """Sleep that wakes promptly when shutdown is requested."""
    deadline = time.monotonic() + max(0.0, float(seconds))
    while not stop_event.is_set():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        await asyncio.sleep(min(0.1, remaining))


def _safe_put_nowait(q: Any, item: Any) -> bool:
    try:
        q.put_nowait(item)
        return True
    except py_queue.Full:
        return False
    except Exception:
        return False


def _drain_cmd_queue(q: Any, limit: int = 32) -> list[dict[str, Any]]:
    cmds: list[dict[str, Any]] = []
    for _ in range(limit):
        try:
            item = q.get_nowait()
            if isinstance(item, dict):
                cmds.append(item)
        except py_queue.Empty:
            break
        except Exception:
            break
    return cmds


def _is_rate_limit_only(reason: Any) -> bool:
    txt = str(reason or "").lower()
    markers = (
        "429", "rate_limited", "rate limit", "too many",
        "error 1015", "try again later", "being rate limited",
    )
    return any(m in txt for m in markers)


def _is_block_error(reason: Any) -> bool:
    txt = str(reason or "").lower()
    if _is_rate_limit_only(txt):
        return True
    markers = (
        "blocked", "attention required! | cloudflare", "cloudflare ray id",
        "403", "503", "csrf", "challenge", "modal", "just a moment",
        "checking your browser", "cf-chl-", "cf-mitigated",
        "sorry, you have been blocked", "access denied", "access page",
    )
    return any(m in txt for m in markers)


def _is_non_retryable_login(reason: Any) -> bool:
    txt = str(reason or "").lower()
    return any(m in txt for m in (
        "captcha_required", "captcha", "turnstile", "recaptcha",
        "auth_failed", "invalid email or password", "credentials do not match",
    ))


def _login_retry_delay(reason: Any, attempt: int, blocked: bool) -> float:
    """Bounded exponential backoff honoring Retry-After and shared cooldown."""
    try:
        from pyquotex.network import login_guard
        if blocked:
            wait = login_guard.compute_backoff_seconds(reason, failures=attempt + 1)
            shared = login_guard.remaining_cooldown()
            return max(wait, shared)
    except Exception:
        pass
    if blocked:
        base = 60.0 if _is_rate_limit_only(reason) else 45.0
        return min(900.0, base * (2 ** min(max(0, attempt), 5)))
    return min(60.0, 2.5 * (1.7 ** min(max(0, attempt), 5)))


def _ensure_shared_rate_limit_file(session_file: str) -> None:
    """Share one login_rate_limit.json across all spawned hub workers."""
    if os.environ.get("PYQUOTEX_RATE_LIMIT_FILE", "").strip():
        return
    try:
        parent = os.path.dirname(os.path.abspath(session_file))
        os.environ["PYQUOTEX_RATE_LIMIT_FILE"] = os.path.join(parent, "login_rate_limit.json")
    except Exception:
        pass


# =====================================================================
# LIVE DATA PLANE WORKER (Feed Pool — Chart Data, History RPC & Signals)
# =====================================================================
def feed_worker(
    account_cfg: dict[str, Any],
    hosts: list[str],
    lang: str,
    runtime_opts: dict[str, Any],
    tick_queue: Any,
    event_queue: Any,
    cmd_queue: Any,
    rpc_response_queue: Any,
    stop_event: Any,
) -> None:
    """Run a single Quotex feed account in an isolated spawned process."""
    fid = str(account_cfg.get("id", "feed"))
    session_file = str(account_cfg.get("session_file") or f"sessions/feed_{fid}.json")
    os.environ["PYQUOTEX_SESSION_FILE"] = session_file
    _ensure_shared_rate_limit_file(session_file)
    if account_cfg.get("session_only"):
        os.environ["PYQUOTEX_SESSION_ONLY"] = "1"
    else:
        os.environ.pop("PYQUOTEX_SESSION_ONLY", None)

    from pyquotex.network.stealth import DEFAULT_HOST_FALLBACKS, select_profile
    from pyquotex.qxtypes import ReconnectPolicy
    from pyquotex.stable_api import Quotex

    host_list = _clean_hosts(hosts, list(DEFAULT_HOST_FALLBACKS))
    assets: list[str] = list(account_cfg.get("assets", []))
    subscribe_signals = bool(account_cfg.get("subscribe_signals", True))
    mode = str(account_cfg.get("mode", "PRACTICE")).upper()
    preferred_profile = str(account_cfg.get("browser_profile") or "auto")
    proxies = account_cfg.get("proxies") or None

    startup_delay = float(runtime_opts.get("startup_delay_s", 0.0))
    soft_pause_s = float(runtime_opts.get("soft_pause_seconds", 12.0))
    hard_pause_s = float(runtime_opts.get("hard_pause_seconds", 28.0))

    stats = {
        "ticks_sent": 0,
        "dropped": 0,
        "reconnects": 0,
        "pause_recoveries": 0,
    }

    async def _run() -> None:
        if startup_delay > 0 and not stop_event.is_set():
            jittered = startup_delay + random.uniform(0.3, 1.4)
            await _sleep_or_stop(stop_event, jittered)

        host_idx = 0
        profile_rotation = 0
        backoff_attempt = 0
        ssid_rejected = False

        while not stop_event.is_set():
            try:
                current_host = host_list[host_idx % len(host_list)]
                profile = select_profile(
                    seed=str(account_cfg.get("email") or fid),
                    preferred=preferred_profile,
                    rotation_offset=profile_rotation,
                )
                os.environ["PYQUOTEX_BROWSER_PROFILE"] = profile.name

                client = Quotex(
                    email=str(account_cfg.get("email", "")),
                    password=str(account_cfg.get("password", "")),
                    host=current_host,
                    lang=lang,
                    user_agent=str(account_cfg.get("user_agent") or profile.user_agent),
                    proxies=proxies,
                    reconnect_policy=ReconnectPolicy(
                        enabled=True,
                        max_attempts=0,
                        base_delay=1.5,
                        max_delay=25.0,
                        jitter=0.2,
                        stale_timeout=40.0,
                    ),
                )
                client.set_account_mode("REAL" if mode == "REAL" else "PRACTICE")

                ssid = str(account_cfg.get("ssid") or "").strip()
                cookies = str(account_cfg.get("cookies") or "").strip()
                ua = str(account_cfg.get("user_agent") or profile.user_agent).strip()
                if ssid and not ssid_rejected:
                    existing_cookies = (getattr(client, "session_data", {}) or {}).get("cookies")
                    client.set_session(
                        user_agent=ua,
                        cookies=cookies or existing_cookies or None,
                        ssid=ssid,
                    )
            except Exception as exc:
                # Construction/profile failures retry with the
                # next host instead of killing the worker process.
                stats["reconnects"] += 1
                host_idx += 1
                logger.warning("[FEED-%s] client setup failed: %s", fid, exc)
                await _sleep_or_stop(stop_event, random.uniform(3.0, 6.0))
                continue

            last_local_tick_mono: dict[str, float] = {}
            soft_recovery_sent_at: dict[str, float] = {}

            def on_tick(asset: str, ts: float, price: float, direction: Any) -> None:
                now_m = time.monotonic()
                last_local_tick_mono[asset] = now_m
                soft_recovery_sent_at.pop(asset, None)
                ok = _safe_put_nowait(
                    tick_queue,
                    {
                        "feed_id": fid,
                        "asset": asset,
                        "time": ts,
                        "price": price,
                        "dir": direction,
                    },
                )
                if ok:
                    stats["ticks_sent"] += 1
                else:
                    stats["dropped"] += 1

            def on_signal(payload: Any) -> None:
                _safe_put_nowait(
                    event_queue,
                    {"type": "broker_signal", "feed_id": fid, "payload": payload},
                )

            def emit_status(connected: bool, status: str, error: str = "") -> None:
                _safe_put_nowait(
                    event_queue,
                    {
                        "type": "feed_status",
                        "data": {
                            "id": fid,
                            "connected": connected,
                            "status": status,
                            "assets": assets,
                            "dropped_ticks": stats["dropped"],
                            "reconnects": stats["reconnects"],
                            "pause_recoveries": stats["pause_recoveries"],
                            "host": current_host,
                            "browser_profile": profile.name,
                            "using_proxy": bool(proxies),
                            "error": error,
                        },
                    },
                )

            try:
                emit_status(False, "connecting")
                connected, reason = await client.connect()
                if not connected:
                    reason_str = str(reason or "")
                    blocked = _is_block_error(reason_str)
                    rate_only = _is_rate_limit_only(reason_str)
                    if ssid and "authorization rejected" in reason_str.lower():
                        ssid_rejected = True
                    emit_status(False, "blocked" if blocked else "login_failed", reason_str)
                    stats["reconnects"] += 1
                    try:
                        await client.close()
                    except Exception:
                        pass
                    if _is_non_retryable_login(reason_str):
                        logger.warning("[FEED-%s] non-retryable login error; pausing worker: %s", fid, reason_str)
                        while not stop_event.is_set():
                            await _sleep_or_stop(stop_event, 60.0)
                        break
                    if blocked and not rate_only:
                        host_idx += 1
                        profile_rotation += 1
                    elif not rate_only:
                        host_idx += 1
                    delay = _login_retry_delay(reason_str, backoff_attempt, blocked)
                    backoff_attempt += 1
                    await _sleep_or_stop(stop_event, delay + random.uniform(0.5, 2.5))
                    continue

                backoff_attempt = 0
                client.on_tick(on_tick)
                if subscribe_signals:
                    client.on_signal(on_signal)

                try:
                    await client.get_all_assets()
                except Exception:
                    pass

                # Pace subscriptions gently with jitter so Quotex anti-flood doesn't pause the feed
                subscribed: set[str] = set()
                stream_started_at = time.monotonic()
                for asset in assets:
                    if stop_event.is_set():
                        break
                    try:
                        await client.start_candles_stream(asset, 0)
                        subscribed.add(asset)
                        last_local_tick_mono[asset] = time.monotonic()
                        await asyncio.sleep(random.uniform(0.30, 0.70))
                    except Exception as exc:
                        logger.warning("[FEED-%s] subscribe %s failed: %s", fid, asset, exc)

                if subscribe_signals:
                    try:
                        await asyncio.sleep(random.uniform(0.25, 0.55))
                        await client.start_signals_data()
                    except Exception as exc:
                        logger.warning("[FEED-%s] start_signals_data failed: %s", fid, exc)

                emit_status(True, "streaming")
                last_hb = 0.0
                last_pause_check = time.monotonic()

                while not stop_event.is_set() and await client.check_connect():
                    for cmd in _drain_cmd_queue(cmd_queue):
                        ctype = cmd.get("cmd")
                        if ctype == "shutdown":
                            stop_event.set()
                            break
                        elif ctype == "get_history":
                            req_id = cmd.get("request_id")
                            asset = str(cmd.get("asset", ""))
                            if not _ASSET_RE.match(asset):
                                continue
                            try:
                                period = max(1, min(int(cmd.get("period", 60)), 86400))
                                offset = max(1, min(int(cmd.get("offset", period * 120)), 86400 * 7))
                            except (TypeError, ValueError):
                                continue
                            end_time = cmd.get("end_time") or time.time()
                            try:
                                candles = await client.get_candles(
                                    asset, end_time, offset, period, timeout=15, use_cache=True
                                )
                                _safe_put_nowait(
                                    rpc_response_queue,
                                    {
                                        "request_id": req_id,
                                        "ok": True,
                                        "feed_id": fid,
                                        "candles": candles or [],
                                    },
                                )
                            except Exception as exc:
                                _safe_put_nowait(
                                    rpc_response_queue,
                                    {
                                        "request_id": req_id,
                                        "ok": False,
                                        "feed_id": fid,
                                        "error": str(exc),
                                        "candles": [],
                                    },
                                )
                        elif ctype == "subscribe_asset":
                            asset = str(cmd.get("asset", "")).strip()
                            if _ASSET_RE.match(asset) and asset not in subscribed \
                                    and len(subscribed) < 100:
                                await client.start_candles_stream(asset, 0)
                                assets.append(asset)
                                subscribed.add(asset)
                                last_local_tick_mono[asset] = time.monotonic()
                        elif ctype == "unsubscribe_asset":
                            asset = str(cmd.get("asset", "")).strip()
                            if asset in subscribed:
                                await client.stop_candles_stream(asset)
                                subscribed.discard(asset)
                                last_local_tick_mono.pop(asset, None)
                                if asset in assets:
                                    assets.remove(asset)

                    now = time.monotonic()

                    # Active Anti-Pause Watchdog (recovers silent/frozen Quotex streams automatically)
                    if subscribed and (now - last_pause_check) >= 2.0:
                        last_pause_check = now
                        newest_any = max(
                            (last_local_tick_mono.get(a, stream_started_at) for a in subscribed),
                            default=stream_started_at,
                        )
                        if (now - newest_any) >= hard_pause_s:
                            # Entire feed went silent — recycle socket cleanly (backup keeps chart live)
                            stats["pause_recoveries"] += 1
                            emit_status(False, "recovering_pause", "Feed paused; recycling WebSocket")
                            logger.warning(
                                "[FEED-%s] Hard pause detected (%.1fs silent); recycling connection.",
                                fid,
                                now - newest_any,
                            )
                            break

                        # Per-asset soft recovery (re-subscribe paused asset without killing whole socket)
                        for asset in list(subscribed):
                            age = now - last_local_tick_mono.get(asset, stream_started_at)
                            last_soft = soft_recovery_sent_at.get(asset, 0.0)
                            if age >= soft_pause_s and (now - last_soft) >= soft_pause_s:
                                soft_recovery_sent_at[asset] = now
                                stats["pause_recoveries"] += 1
                                emit_status(True, "recovering_pause", f"Re-subscribing paused {asset}")
                                try:
                                    if client.api and client.api.websocket:
                                        await client.api.send_websocket_request('42["tick"]')
                                    await client.stop_candles_stream(asset)
                                    await asyncio.sleep(random.uniform(0.2, 0.5))
                                    await client.start_candles_stream(asset, 0)
                                except Exception as exc:
                                    logger.debug("[FEED-%s] Soft recovery %s failed: %s", fid, asset, exc)

                    if now - last_hb >= 1.5:
                        emit_status(True, "streaming")
                        last_hb = now

                    await asyncio.sleep(0.05)

                if not stop_event.is_set():
                    stats["reconnects"] += 1
                    emit_status(False, "reconnecting", "Recycling connection")
                    try:
                        client.off_tick(on_tick)
                        client.off_signal(on_signal)
                        await client.close()
                    except Exception:
                        pass
                    await _sleep_or_stop(stop_event, random.uniform(1.8, 4.0))

            except Exception as exc:
                stats["reconnects"] += 1
                host_idx += 1
                emit_status(False, "error", str(exc))
                try:
                    await client.close()
                except Exception:
                    pass
                await _sleep_or_stop(stop_event, random.uniform(3.0, 6.0))

        emit_status(False, "stopped")

    asyncio.run(_run())


# =====================================================================
# LIVE EXECUTION PLANE WORKER (Main Account — Trades Only, Zero Charts)
# =====================================================================
def main_trade_worker(
    main_cfg: dict[str, Any],
    hosts: list[str],
    lang: str,
    trade_queue: Any,
    event_queue: Any,
    stop_event: Any,
) -> None:
    """Run the user's Main Account in an isolated process strictly for trade execution."""
    session_file = str(main_cfg.get("session_file") or "sessions/main_account.json")
    os.environ["PYQUOTEX_SESSION_FILE"] = session_file
    _ensure_shared_rate_limit_file(session_file)
    if main_cfg.get("session_only"):
        os.environ["PYQUOTEX_SESSION_ONLY"] = "1"
    else:
        os.environ.pop("PYQUOTEX_SESSION_ONLY", None)

    from pyquotex.network.stealth import DEFAULT_HOST_FALLBACKS, select_profile
    from pyquotex.qxtypes import ReconnectPolicy
    from pyquotex.stable_api import Quotex

    host_list = _clean_hosts(hosts, list(DEFAULT_HOST_FALLBACKS))
    current_mode = str(main_cfg.get("mode", "PRACTICE")).upper()
    default_time_mode = str(main_cfg.get("time_mode", "TIME")).upper()
    min_amount = float(main_cfg.get("min_amount", 1.0))
    max_amount = float(main_cfg.get("max_amount", 500.0))
    preferred_profile = str(main_cfg.get("browser_profile") or "auto")
    proxies = main_cfg.get("proxies") or None

    async def _run() -> None:
        nonlocal current_mode
        host_idx = 0
        profile_rotation = 0
        backoff_attempt = 0
        ssid_rejected = False
        currency_sym = "$"
        bg_tasks: set[asyncio.Task[Any]] = set()
        seen_order_ids: dict[str, None] = {}

        while not stop_event.is_set():
            try:
                current_host = host_list[host_idx % len(host_list)]
                profile = select_profile(
                    seed=str(main_cfg.get("email") or "main_account"),
                    preferred=preferred_profile,
                    rotation_offset=profile_rotation,
                )
                os.environ["PYQUOTEX_BROWSER_PROFILE"] = profile.name

                client = Quotex(
                    email=str(main_cfg.get("email", "")),
                    password=str(main_cfg.get("password", "")),
                    host=current_host,
                    lang=lang,
                    user_agent=str(main_cfg.get("user_agent") or profile.user_agent),
                    proxies=proxies,
                    reconnect_policy=ReconnectPolicy(
                        enabled=True,
                        max_attempts=0,
                        base_delay=1.5,
                        max_delay=20.0,
                        jitter=0.15,
                        stale_timeout=60.0,
                    ),
                )
                client.set_account_mode("REAL" if current_mode == "REAL" else "PRACTICE")

                ssid = str(main_cfg.get("ssid") or "").strip()
                cookies = str(main_cfg.get("cookies") or "").strip()
                ua = str(main_cfg.get("user_agent") or profile.user_agent).strip()
                if ssid and not ssid_rejected:
                    existing_cookies = (getattr(client, "session_data", {}) or {}).get("cookies")
                    client.set_session(
                        user_agent=ua,
                        cookies=cookies or existing_cookies or None,
                        ssid=ssid,
                    )
            except Exception as exc:
                host_idx += 1
                logger.warning("[MAIN] client setup failed: %s", exc)
                await _sleep_or_stop(stop_event, random.uniform(3.0, 6.0))
                continue

            def emit_balance(balance: float | None, connected: bool, status: str, currency: str = "$", error: str = "") -> None:
                _safe_put_nowait(
                    event_queue,
                    {
                        "type": "balance",
                        "data": {
                            "connected": connected,
                            "status": status,
                            "mode": current_mode,
                            "balance": round(float(balance), 2) if balance is not None else None,
                            "currency": currency,
                            "host": current_host,
                            "browser_profile": profile.name,
                            "using_proxy": bool(proxies),
                            "error": error,
                            "mock": False,
                            "updated_at": time.time(),
                        },
                    },
                )

            def emit_trade(trade: dict[str, Any]) -> None:
                _safe_put_nowait(event_queue, {"type": "trade_update", "data": trade})

            async def track_outcome(order_id: str | int, trade_record: dict[str, Any], duration: int, currency: str) -> None:
                try:
                    win_status, profit = await client.check_win(order_id, duration=duration)
                    updated = dict(trade_record)
                    updated["status"] = win_status
                    _p = float(profit)
                    updated["profit"] = round(_p, 2) if math.isfinite(_p) else 0.0
                    updated["closed_at"] = time.time()
                    emit_trade(updated)
                    try:
                        bal = await client.get_balance(timeout=10)
                        emit_balance(bal, True, "ready", currency)
                    except Exception:
                        pass
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("[MAIN] check_win failed for %s: %s", order_id, exc)

            try:
                emit_balance(None, False, "connecting", currency_sym)
                connected, reason = await client.connect()
                if not connected:
                    reason_str = str(reason or "")
                    blocked = _is_block_error(reason_str)
                    rate_only = _is_rate_limit_only(reason_str)
                    if ssid and "authorization rejected" in reason_str.lower():
                        ssid_rejected = True
                    emit_balance(None, False, "blocked" if blocked else "login_failed", currency_sym, reason_str)
                    try:
                        await client.close()
                    except Exception:
                        pass
                    if _is_non_retryable_login(reason_str):
                        logger.warning("[MAIN] non-retryable login error; pausing worker: %s", reason_str)
                        while not stop_event.is_set():
                            await _sleep_or_stop(stop_event, 60.0)
                        break
                    if blocked and not rate_only:
                        host_idx += 1
                        profile_rotation += 1
                    elif not rate_only:
                        host_idx += 1
                    delay = _login_retry_delay(reason_str, backoff_attempt, blocked)
                    backoff_attempt += 1
                    await _sleep_or_stop(stop_event, delay + random.uniform(0.5, 2.0))
                    continue

                backoff_attempt = 0

                # Sync server clock/profile once on connect (zero chart stream subscriptions!)
                try:
                    profile_info = await client.get_profile()
                    if profile_info and profile_info.currency_symbol:
                        currency_sym = str(profile_info.currency_symbol)
                    await client.get_server_time()
                except Exception:
                    pass

                try:
                    bal = await client.get_balance(timeout=10)
                except Exception:
                    bal = None
                emit_balance(bal, True, "ready", currency_sym)

                last_sync = time.monotonic()
                while not stop_event.is_set() and await client.check_connect():
                    for cmd in _drain_cmd_queue(trade_queue):
                        ctype = cmd.get("cmd")
                        if ctype == "shutdown":
                            stop_event.set()
                            break
                        elif ctype == "get_balance":
                            try:
                                bal = await client.get_balance(timeout=10)
                                emit_balance(bal, True, "ready", currency_sym)
                            except Exception as exc:
                                emit_balance(bal, True, "ready", currency_sym, str(exc))
                        elif ctype == "set_mode":
                            new_mode = str(cmd.get("mode", "PRACTICE")).upper()
                            if new_mode in {"PRACTICE", "REAL"} and new_mode != current_mode:
                                try:
                                    # Broker confirms first; local mode
                                    # (and trade records) switch only
                                    # after that succeeds.
                                    await client.change_account(new_mode)
                                    client.set_account_mode(new_mode)
                                    current_mode = new_mode
                                    await asyncio.sleep(0.3)
                                    bal = await client.get_balance(timeout=10)
                                    emit_balance(bal, True, "ready", currency_sym)
                                except Exception as exc:
                                    emit_balance(None, True, "ready",
                                                 currency_sym,
                                                 f"mode switch failed: {exc}")
                        elif ctype == "trade":
                            client_order_id = str(cmd.get("client_order_id") or uuid.uuid4().hex[:10])[:64]
                            if client_order_id in seen_order_ids:
                                continue  # duplicate submission, never re-buy
                            seen_order_ids[client_order_id] = None
                            if len(seen_order_ids) > 500:
                                seen_order_ids.pop(next(iter(seen_order_ids)))
                            asset = str(cmd.get("asset", ""))
                            direction = str(cmd.get("direction", "")).lower()
                            amount = _valid_amount(cmd.get("amount"), min_amount, max_amount)
                            try:
                                duration = max(5, min(int(cmd.get("duration", 60)), 86400))
                            except (TypeError, ValueError):
                                duration = 0
                            time_mode = str(cmd.get("time_mode") or default_time_mode).upper()

                            record = {
                                "id": client_order_id,
                                "broker_order_id": None,
                                "asset": asset,
                                "direction": direction,
                                "amount": amount if amount is not None else 0.0,
                                "duration": duration,
                                "mode": current_mode,
                                "time_mode": time_mode,
                                "status": "submitting",
                                "profit": 0.0,
                                "error": "",
                                "opened_at": time.time(),
                                "closed_at": None,
                            }

                            if amount is None or direction not in {"call", "put"} \
                                    or not _ASSET_RE.match(asset) or duration <= 0:
                                record["status"] = "rejected"
                                record["error"] = (
                                    f"Invalid trade or amount outside "
                                    f"{min_amount}..{max_amount}")
                                emit_trade(record)
                                continue

                            t0 = time.monotonic()
                            ok, info = await client.fast_buy(
                                amount=amount,
                                asset=asset,
                                direction=direction,
                                duration=duration,
                                time_mode=time_mode,
                            )
                            record["latency_ms"] = round((time.monotonic() - t0) * 1000, 1)

                            if ok and isinstance(info, dict):
                                broker_id = info.get("id")
                                record["broker_order_id"] = str(broker_id) if broker_id is not None else None
                                record["status"] = "open"
                                emit_trade(record)
                                if broker_id is not None:
                                    task = asyncio.create_task(
                                        track_outcome(broker_id, record, duration, currency_sym)
                                    )
                                    bg_tasks.add(task)
                                    task.add_done_callback(bg_tasks.discard)
                            else:
                                record["status"] = "rejected"
                                record["error"] = str(info)
                                emit_trade(record)

                    if time.monotonic() - last_sync >= 300.0:
                        try:
                            await client.get_server_time()
                            bal = await client.get_balance(timeout=10)
                            emit_balance(bal, True, "ready", currency_sym)
                        except Exception:
                            pass
                        last_sync = time.monotonic()

                    await asyncio.sleep(0.015)

                # Outcome trackers hold the old client; cancel them
                # before reconnecting so they cannot emit stale
                # results from a dead socket.
                for _t in list(bg_tasks):
                    _t.cancel()
                if bg_tasks:
                    await asyncio.gather(*bg_tasks, return_exceptions=True)
                    bg_tasks.clear()
                if not stop_event.is_set():
                    emit_balance(None, False, "reconnecting", currency_sym, "WebSocket disconnected")
                    try:
                        await client.close()
                    except Exception:
                        pass
                    await _sleep_or_stop(stop_event, random.uniform(2.0, 4.0))

            except Exception as exc:
                host_idx += 1
                emit_balance(None, False, "error", currency_sym, str(exc))
                try:
                    await client.close()
                except Exception:
                    pass
                await _sleep_or_stop(stop_event, random.uniform(3.0, 6.0))

        for task in list(bg_tasks):
            task.cancel()
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)
            bg_tasks.clear()
        emit_balance(None, False, "stopped", currency_sym)

    asyncio.run(_run())


# =====================================================================
# MOCK SIMULATION WORKERS (for instant local testing via --mock)
# =====================================================================
_MOCK_BASE_PRICES = {
    "EURUSD_otc": 1.08450,
    "GBPUSD_otc": 1.26820,
    "USDJPY_otc": 154.320,
    "EURJPY_otc": 167.350,
    "AUDCAD_otc": 0.89240,
}


def _generate_mock_history(asset: str, period: int, count: int = 120) -> list[dict[str, Any]]:
    base = _MOCK_BASE_PRICES.get(asset, 1.10000)
    step = 0.00018 if base < 10 else 0.018
    rng = random.Random(f"{asset}:{int(time.time() // period)}")
    now_bucket = int(time.time() // period) * period
    price = base
    candles = []
    for i in range(count, 0, -1):
        t = now_bucket - i * period
        o = price
        drift = rng.gauss(0, step)
        cl = round(o + drift, 5 if base < 10 else 3)
        hi = round(max(o, cl) + abs(rng.gauss(0, step * 0.6)), 5 if base < 10 else 3)
        lo = round(min(o, cl) - abs(rng.gauss(0, step * 0.6)), 5 if base < 10 else 3)
        candles.append(
            {
                "asset": asset,
                "period": period,
                "time": t,
                "open": o,
                "high": hi,
                "low": lo,
                "close": cl,
                "ticks": rng.randint(8, 30),
                "source": "mock_history",
            }
        )
        price = cl
    return candles


def mock_feed_worker(
    account_cfg: dict[str, Any],
    hosts: list[str],
    lang: str,
    runtime_opts: dict[str, Any],
    tick_queue: Any,
    event_queue: Any,
    cmd_queue: Any,
    rpc_response_queue: Any,
    stop_event: Any,
) -> None:
    """Simulated multi-account feed worker for testing without Quotex credentials."""
    fid = str(account_cfg.get("id", "feed_mock"))
    assets: list[str] = list(account_cfg.get("assets", ["EURUSD_otc"]))
    subscribe_signals = bool(account_cfg.get("subscribe_signals", True))
    profile_name = str(account_cfg.get("browser_profile") or "chrome124_win")
    host_name = _clean_hosts(hosts)[0]

    prices: dict[str, float] = {a: _MOCK_BASE_PRICES.get(a, 1.10000) for a in assets}
    dropped = 0
    rng = random.Random(f"seed:{fid}:{time.time()}")
    last_hb = 0.0
    last_sig = time.monotonic() + rng.uniform(5.0, 9.0)

    def emit_status() -> None:
        _safe_put_nowait(
            event_queue,
            {
                "type": "feed_status",
                "data": {
                    "id": fid,
                    "connected": True,
                    "status": "streaming",
                    "assets": assets,
                    "dropped_ticks": dropped,
                    "reconnects": 0,
                    "pause_recoveries": 0,
                    "host": host_name,
                    "browser_profile": profile_name,
                    "using_proxy": bool(account_cfg.get("proxies")),
                    "error": "",
                },
            },
        )

    emit_status()
    while not stop_event.is_set():
        now = time.time()
        mono = time.monotonic()

        for asset in assets:
            base = _MOCK_BASE_PRICES.get(asset, 1.10000)
            scale = 0.00012 if base < 10 else 0.012
            wave = (
                math.sin(now * 0.45 + hash(asset) % 7) * 0.65
                + math.sin(now * 1.9 + hash(asset) % 5) * 0.25
                + math.cos(now * 0.08 + hash(asset) % 3) * 1.2
            )
            jitter = rng.gauss(0, scale * 0.22)
            digits = 5 if base < 10 else 3
            price = round(base + wave * scale + jitter, digits)
            prices[asset] = price
            tick_ts = round(now, 1)
            ok = _safe_put_nowait(
                tick_queue,
                {
                    "feed_id": fid,
                    "asset": asset,
                    "time": tick_ts,
                    "price": price,
                    "dir": 1 if jitter >= 0 else -1,
                },
            )
            if not ok:
                dropped += 1

        if subscribe_signals and mono >= last_sig and assets:
            sig_asset = rng.choice(assets)
            direction = rng.choice(["call", "put"])
            _safe_put_nowait(
                event_queue,
                {
                    "type": "broker_signal",
                    "feed_id": fid,
                    "payload": {
                        "id": f"mk_{int(now)}_{sig_asset}_{direction}",
                        "asset": sig_asset,
                        "direction": direction,
                        "period": rng.choice([15, 30, 60]),
                        "price": prices.get(sig_asset),
                        "confidence": rng.randint(68, 92),
                        "timestamp": now,
                        "reason": "Simulated Quotex broker signal",
                    },
                },
            )
            last_sig = mono + rng.uniform(10.0, 18.0)

        for cmd in _drain_cmd_queue(cmd_queue):
            ctype = cmd.get("cmd")
            if ctype == "shutdown":
                stop_event.set()
                break
            elif ctype == "get_history":
                asset = str(cmd.get("asset", assets[0] if assets else "EURUSD_otc"))
                try:
                    period = max(1, min(int(cmd.get("period", 60)), 86400))
                    offset = max(1, min(int(cmd.get("offset", period * 120)), 86400 * 7))
                except (TypeError, ValueError):
                    continue
                count = max(20, min(250, offset // max(period, 1)))
                _safe_put_nowait(
                    rpc_response_queue,
                    {
                        "request_id": cmd.get("request_id"),
                        "ok": True,
                        "feed_id": fid,
                        "candles": _generate_mock_history(asset, period, count),
                    },
                )
            elif ctype == "subscribe_asset":
                asset = str(cmd.get("asset", "")).strip()
                if _ASSET_RE.match(asset) and asset not in assets and len(assets) < 100:
                    assets.append(asset)
                    prices[asset] = _MOCK_BASE_PRICES.get(asset, 1.10000)

        if mono - last_hb >= 1.0:
            emit_status()
            last_hb = mono

        time.sleep(0.08)

    _safe_put_nowait(
        event_queue,
        {
            "type": "feed_status",
            "data": {
                "id": fid,
                "connected": False,
                "status": "stopped",
                "assets": assets,
                "dropped_ticks": dropped,
                "reconnects": 0,
                "pause_recoveries": 0,
                "host": host_name,
                "browser_profile": profile_name,
                "using_proxy": False,
                "error": "",
            },
        },
    )


def mock_main_trade_worker(
    main_cfg: dict[str, Any],
    hosts: list[str],
    lang: str,
    trade_queue: Any,
    event_queue: Any,
    stop_event: Any,
) -> None:
    """Simulated isolated Main Account worker for testing trade execution without live funds."""
    mode = str(main_cfg.get("mode", "PRACTICE")).upper()
    balances = {"PRACTICE": 10000.0, "REAL": 250.0}
    min_amount = float(main_cfg.get("min_amount", 1.0))
    max_amount = float(main_cfg.get("max_amount", 1000.0))
    pending: list[dict[str, Any]] = []
    rng = random.Random(f"mock_main:{time.time()}")

    def emit_balance() -> None:
        _safe_put_nowait(
            event_queue,
            {
                "type": "balance",
                "data": {
                    "connected": True,
                    "status": "ready",
                    "mode": mode,
                    "balance": round(balances[mode], 2),
                    "currency": "$",
                    "host": _clean_hosts(hosts)[0],
                    "browser_profile": str(main_cfg.get("browser_profile") or "safari17_mac"),
                    "using_proxy": bool(main_cfg.get("proxies")),
                    "error": "",
                    "mock": True,
                    "updated_at": time.time(),
                },
            },
        )

    emit_balance()
    while not stop_event.is_set():
        for cmd in _drain_cmd_queue(trade_queue):
            ctype = cmd.get("cmd")
            if ctype == "shutdown":
                stop_event.set()
                break
            elif ctype == "get_balance":
                emit_balance()
            elif ctype == "set_mode":
                new_mode = str(cmd.get("mode", "PRACTICE")).upper()
                if new_mode in balances:
                    mode = new_mode
                    emit_balance()
            elif ctype == "trade":
                oid = str(cmd.get("client_order_id") or uuid.uuid4().hex[:10])[:64]
                asset = str(cmd.get("asset", "EURUSD_otc"))
                direction = str(cmd.get("direction", "call")).lower()
                amount = _valid_amount(cmd.get("amount", 1.0), min_amount, max_amount)
                try:
                    duration = max(5, min(int(cmd.get("duration", 60)), 86400))
                except (TypeError, ValueError):
                    duration = 0
                rec = {
                    "id": oid,
                    "broker_order_id": f"MOCK-{uuid.uuid4().hex[:6].upper()}",
                    "asset": asset,
                    "direction": direction,
                    "amount": amount if amount is not None else 0.0,
                    "duration": duration,
                    "mode": mode,
                    "time_mode": str(cmd.get("time_mode", "TIME")).upper(),
                    "status": "open",
                    "profit": 0.0,
                    "latency_ms": round(rng.uniform(18.0, 46.0), 1),
                    "error": "",
                    "opened_at": time.time(),
                    "closed_at": None,
                }
                if amount is None or direction not in {"call", "put"} \
                        or not _ASSET_RE.match(asset) or duration <= 0:
                    rec["status"] = "rejected"
                    rec["error"] = f"Invalid trade or amount outside {min_amount}..{max_amount}"
                    _safe_put_nowait(event_queue, {"type": "trade_update", "data": rec})
                    continue
                if amount > balances[mode]:
                    rec["status"] = "rejected"
                    rec["error"] = "Insufficient balance"
                    _safe_put_nowait(event_queue, {"type": "trade_update", "data": rec})
                    continue

                balances[mode] -= amount
                emit_balance()
                _safe_put_nowait(event_queue, {"type": "trade_update", "data": dict(rec)})
                settle_after = min(max(duration, 3), 12)
                pending.append({"settle_at": time.monotonic() + settle_after, "record": rec})

        now_mono = time.monotonic()
        still_open = []
        for item in pending:
            if now_mono >= item["settle_at"]:
                rec = item["record"]
                won = rng.random() < 0.56
                if won:
                    profit = round(rec["amount"] * 0.85, 2)
                    balances[rec["mode"]] += rec["amount"] + profit
                    rec["status"] = "win"
                    rec["profit"] = profit
                else:
                    rec["status"] = "loss"
                    rec["profit"] = round(-rec["amount"], 2)
                rec["closed_at"] = time.time()
                _safe_put_nowait(event_queue, {"type": "trade_update", "data": rec})
                emit_balance()
            else:
                still_open.append(item)
        pending = still_open

        time.sleep(0.03)
