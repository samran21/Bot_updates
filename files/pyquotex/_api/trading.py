"""Trading-related methods extracted from Quotex.

This mixin is composed into Quotex via multiple inheritance. It uses
self.api, self.account_is_demo, etc. — all set up in Quotex.__init__
inside pyquotex/stable_api.py.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any

from pyquotex import expiration
from pyquotex._api._constants import DEFAULT_TIMEOUT
from pyquotex._api._waits import wait_until
from pyquotex.utils.account_type import AccountType

logger = logging.getLogger(__name__)


def normalize_asset_code(asset):
    """UI naam -> Quotex exact code: 'NZD/USD (OTC)' -> 'NZDUSD_otc',
    'NZDUSD OTC' -> 'NZDUSD_otc', 'USD/JPY' -> 'USDJPY'."""
    raw = str(asset or "").strip()
    if not raw:
        return raw
    otc = bool(re.search(r"(?i)(?:_otc|\(otc\)|[- ]otc)$", raw))
    core = re.sub(r"(?i)(?:_otc|\(otc\)|[- ]otc)$", "", raw)
    core = re.sub(r"[^A-Za-z0-9]", "", core).upper()
    return core + "_otc" if otc and core else core


class TradingMixin:
    """Methods related to placing trades and reading their results."""

    async def _sync_trade_account_mode(self, force_change=False) -> bool:
        """Main client ka DEMO/REAL mode api payload se milao.

        Jad (2026-12-29 USD/DZD screenshot): compiled manual
        handler warm client par sirf set_account_mode /
        account_is_demo badalta hai; api.account_type purani
        connection ka reh sakta hai. Phir authorization aur
        orders/open ka isDemo screen wale DEMO se alag jata
        tha aur broker ack diye baghair order gira sakta tha,
        screen par sirf generic could-not-confirm aata tha.
        Mode pehle se sahi ho to ye sirf do value parhta hai,
        koi frame/delay nahi. Mismatch ho to account/change
        orders/open se pehle jayega; unauthorized socket par
        pehle api mode set hoga taake reauthorize sahi isDemo
        bheje, phir authorized honay par change frame jayega.
        """
        raw = getattr(self, "account_is_demo", None)
        if raw is None:
            return False
        if isinstance(raw, str):
            desired = 0 if raw.strip().upper() in (
                "REAL", "LIVE", "0", "FALSE") else 1
        else:
            try:
                desired = 1 if int(raw) else 0
            except (TypeError, ValueError):
                desired = 1 if raw else 0
        current = getattr(self.api, "account_type", None)
        try:
            current_int = int(current) if current is not None else None
        except (TypeError, ValueError):
            current_int = None
        if current_int == desired and not force_change:
            return False
        # Reauthorize/Buy payload isi value ko parhte hain.
        self.api.account_type = AccountType(desired)
        state_fn = getattr(self.api, "trade_socket_state", None)
        connected = authorized = False
        if callable(state_fn):
            try:
                connected, authorized, _rx = state_fn()
            except Exception:
                connected = authorized = False
        if connected and authorized:
            change = getattr(self.api, "change_account", None)
            if callable(change):
                try:
                    await change(AccountType(desired),
                                 tournament_id=int(getattr(
                                     self.api, "tournament_id", 0) or 0))
                except Exception:
                    # Frame never went out: local mode must not
                    # claim the broker switched.
                    if current is not None:
                        self.api.account_type = current
                    raise
                # Account switch broker par lagne ka chhota
                # waqfa sirf mismatch par hai; aam tap par nahi.
                await asyncio.sleep(0.15)
        return current_int != desired

    async def _dispatch_buy(
            self, amount: float, asset: str, direction: str, duration: int,
            time_mode: str, ack_timeout: float
    ) -> tuple[bool, Any]:
        """Tap -> orders/open foran (Samran 2026-12-29).

        Main account ka kaam sirf trade open hai; chart feed
        accounts se chalta hai. Is liye dispatch se pehle main par
        KOI chart/realtime subscription, profile/server-time HTTP
        check ya duplicate settings_apply nahi hota — purana buy()
        teeno sequential kar ke tap ko seconds rokta tha
        (start_realtime_price tick ka intezar, get_server_time
        profile HTTP, settings_apply, phir Buy channel dobara
        settings_apply). Ab seedha api.buy -> orders/open.
        Ack ka intezar trade open ko nahi rokta, sirf jawab ko
        rokta hai; timeout par caller history se confirm karta
        hai, blind retry kabhi nahi (double trade hifazat).
        OPENING/Sending 6s fix (Samran 2026-12-29): har order
        ka apna ack waiter hai — doosri entry pehli ka global
        buy_confirm slot clear kar ke us ka ack nahi kha sakti,
        aur ack hadd har buy path par zyada se zyada 4.0s hai
        (4G mobile par broker ack der se aa sakta hai; multi-
        event listener + strict send ke baad false timeout
        ki jad khatam hai, hadd sirf asal intezar hai)
        (purana buy() duration+5 = 65s tak latak sakta tha).
        """
        _t_recv = time.monotonic()
        _send_wall = time.time()
        ack_timeout = min(float(ack_timeout or 10.0), 10.0)
        if self.api is None:
            return False, "API not initialized"

        asset = normalize_asset_code(asset)
        # Socket band ho to foran saaf error (Samran 2026-12-29):
        # pehle frame khamoshi se gir jata tha aur ack ka poora
        # intezar kar ke "not confirmed" aata tha — trade kabhi
        # khulti hi nahi thi. Fail fast, blind retry nahi.
        if hasattr(self.api, "websocket") and self.api.websocket is None:
            return False, "Main WS not connected"
        # Asal connected + authorized halat (AUD/NZD timeout):
        # reconnect ke baad purana AUTHENTICATED zinda rehta
        # tha, orders/open bina authorize hue socket par ja
        # kar khamoshi se gir jata tha. Authorized na ho to
        # authorization frame ek dafa dobara bhej kar chhota
        # intezar; phir bhi na ho to orders/open bheje baghair
        # saaf wajah — unknown outcome banta hi nahi.
        # Authorized raaste par ye check sirf do bool parhta
        # hai, dispatch me koi delay nahi.
        _mode_mismatch = await self._sync_trade_account_mode()
        _state_fn = getattr(self.api, "trade_socket_state", None)
        if callable(_state_fn):
            _connected, _authorized, _rx0 = _state_fn()
            if not _connected:
                return False, "Main WS not connected"
            if not _authorized:
                _reauth = getattr(self.api, "reauthorize", None)
                _sent = False
                if callable(_reauth):
                    try:
                        _sent = bool(await _reauth())
                    except Exception:
                        _sent = False
                if _sent:
                    _deadline = time.monotonic() + 1.2
                    while time.monotonic() < _deadline:
                        _connected, _authorized, _rx0 = _state_fn()
                        if _authorized or not _connected:
                            break
                        await asyncio.sleep(0.025)
                if not _connected:
                    return False, "Main WS not connected"
                if not _authorized:
                    return False, "Main WS not authorized"
                if _mode_mismatch:
                    await self._sync_trade_account_mode(
                        force_change=True)
        # Global buy_id/slot sirf tab saaf ho jab koi doosra
        # order ack ke intezar me na ho; warna pehli entry ka
        # ack doosri entry clear kar deti thi (OPENING hang).
        _pending = getattr(self.api, "_buy_ack_waiters", None)
        if not _pending:
            self.api.buy_id = None
            self.api.buy_successful = None
        # Har orders/open ka apna requestId: pehle seconds wala
        # timestamp tha, ek hi second me doosri entry ka wahi
        # requestId ban kar broker use duplicate samajh sakta
        # tha. Ab ms + barhta counter, har tap alag.
        _now_ms = int(time.time() * 1000)
        _last = int(getattr(self.api, "_last_request_id", 0) or 0)
        request_id = max(_now_ms, _last + 1)
        self.api._last_request_id = request_id
        is_fast_option = time_mode.upper() == "TIME"

        # Ack waiter send se PEHLE register ho, taake tez ack
        # bhi isi order ko mile; purana global slot sirf un
        # fake/purane api par fallback hai jin me waiter nahi.
        _register = getattr(self.api, "register_buy_ack_waiter", None)
        _waiter = None
        if callable(_register):
            # Decide arity before calling: retrying after TypeError
            # could register a second waiter for the same order.
            import inspect
            try:
                _params = [q for q in inspect.signature(_register).parameters.values()
                           if q.kind in (q.POSITIONAL_ONLY, q.POSITIONAL_OR_KEYWORD)]
                _var = any(q.kind is q.VAR_POSITIONAL
                           for q in inspect.signature(_register).parameters.values())
            except (TypeError, ValueError):
                _params, _var = [], True
            if _var or len(_params) >= 4:
                _waiter = _register(request_id, asset, amount, direction)
            else:
                _waiter = _register(request_id)
        if _waiter is None and not _pending:
            self.api.slots.buy_confirm.clear()

        if not self.api.timesync.server_timestamp:
            self.api.timesync.server_timestamp = int(time.time())

        _t0 = _t_recv
        _rx_before = int(getattr(
            self.api, "_rx_frame_count", 0) or 0)
        try:
            await self.api.buy(
                amount, asset, direction, duration, request_id, is_fast_option, time_mode
            )
        except ConnectionError:
            _cancel = getattr(self.api, "cancel_buy_ack_waiter", None)
            if _waiter is not None and callable(_cancel):
                _cancel(_waiter)
            # Mara socket peeche recycle kar do taake agli tap
            # taaza connection par jaye. Is order ko dobara
            # NAHI bhejen ge: frame gaya ya nahi, unknown
            # outcome par blind retry double trade ban sakta
            # hai (Samran ka rule) — wajah foran screen par.
            try:
                _client = getattr(self.api, "websocket_client", None)
                _raw = getattr(_client, "_ws", None)
                if _raw is not None:
                    asyncio.ensure_future(_raw.close())
            except Exception:
                pass
            return False, "Main WS not connected"
        except asyncio.CancelledError:
            _cancel = getattr(self.api, "cancel_buy_ack_waiter", None)
            if _waiter is not None and callable(_cancel):
                _cancel(_waiter)
            raise
        except Exception:
            # Any other dispatch failure must not leak the ack waiter
            # (a later ack would resolve a dead order / confirm the
            # wrong trade). Outcome is unknown: never resend here.
            _cancel = getattr(self.api, "cancel_buy_ack_waiter", None)
            if _waiter is not None and callable(_cancel):
                _cancel(_waiter)
            raise
        _send_ms = (time.monotonic() - _t0) * 1000.0
        _timing = getattr(self.api, "_last_trade_send_timing", {}) or {}
        logger.info(
            "t_recv=0.0 t_lock_acquired_ms=%.1f t_ws_send_ms=%.1f "
            "tap_to_ws_send_ms=%.1f asset=%s direction=%s",
            float(_timing.get("lock_wait_ms", 0.0)),
            float(_timing.get("ws_send_ms", _send_ms)),
            _send_ms, asset, direction)

        try:
            if _waiter is not None and _waiter.done():
                event_data = _waiter.result()
            elif _waiter is not None:
                _remaining = ack_timeout - (time.monotonic() - _t0)
                try:
                    event_data = await asyncio.wait_for(
                        asyncio.shield(_waiter), timeout=max(0.0, _remaining))
                except asyncio.TimeoutError:
                    # Ack event miss ho gaya ho to pehle late ack
                    # ki chhoti mohlat, phir broker history se
                    # khud confirm (Samran 2026-12-29: trade
                    # Quotex par khul jati thi, bot "did not
                    # confirm" kehta tha). Dobara buy kabhi nahi.
                    # Khuli trade history me band honay se pehle
                    # nazar nahi aati; broker se pending/active
                    # deals ki taaza list maango taake wahi jawab
                    # ack waiter ko resolve kar de. Ye dobara buy
                    # nahi hai, sirf confirm query hai.
                    _send_req = getattr(
                        self.api, "send_websocket_request", None)
                    if callable(_send_req):
                        try:
                            await _send_req('42["pending/list"]')
                        except Exception:
                            pass
                    try:
                        event_data = await asyncio.wait_for(
                            asyncio.shield(_waiter), timeout=3.0)
                    except asyncio.TimeoutError:
                        event_data = await self._reconcile_open_trade(
                            asset, amount, direction, _send_wall)
                        if event_data is None:
                            _cancel = getattr(
                                self.api, "cancel_buy_ack_waiter", None)
                            if callable(_cancel):
                                _cancel(_waiter)
                            _rx_frames = int(getattr(
                                self.api, "_rx_frame_count", 0)
                                or 0) - _rx_before
                            logger.error(
                                "Broker did not confirm order "
                                "(timed out after 10.0s; sent "
                                "orders/open, rx_frames=%d in 10s, "
                                "last_rx_event=%s). "
                                "t_broker_ack_ms=%.1f",
                                _rx_frames,
                                getattr(self.api,
                                        "_last_rx_event", ""),
                                (time.monotonic() - _t0) * 1000.0)
                            return False, (
                                "Broker did not confirm order "
                                "(timed out after 10.0s; sent "
                                "orders/open, rx_frames=%d in 10s)"
                                % _rx_frames)
            elif self.api.buy_id is None:
                _remaining = ack_timeout - (time.monotonic() - _t0)
                try:
                    event_data = await self.api.slots.buy_confirm.wait(
                        timeout=max(0.0, _remaining))
                except asyncio.TimeoutError:
                    _rx_frames = int(getattr(
                        self.api, "_rx_frame_count", 0) or 0) \
                        - _rx_before
                    logger.error(
                        "Broker did not confirm order (timed out "
                        "after 4.0s; sent orders/open, "
                        "rx_frames=%d in 10s). "
                        "t_broker_ack_ms=%.1f", _rx_frames,
                        (time.monotonic() - _t0) * 1000.0)
                    return False, (
                        "Broker did not confirm order (timed out "
                        "after 4.0s; sent orders/open, "
                        "rx_frames=%d in 10s)" % _rx_frames)
            else:
                event_data = {"id": self.api.buy_id}

        except asyncio.CancelledError:
            _cancel = getattr(self.api, "cancel_buy_ack_waiter", None)
            if _waiter is not None and callable(_cancel):
                _cancel(_waiter)
            raise
        # The waiter must leave the queue on every path (reconcile
        # success previously leaked it, so a later ack could resolve
        # this dead waiter instead of its own order).
        if _waiter is not None:
            _cancel = getattr(self.api, "cancel_buy_ack_waiter", None)
            if callable(_cancel):
                _cancel(_waiter)
        # NOTE: a stale global websocket_error_reason (from an earlier
        # disconnect) must not override a concrete ack for *this*
        # order. Only this order's own ack/error decides the result.
        if isinstance(event_data, dict) and event_data.get("error"):
            _err = str(event_data["error"])
            if not _err.startswith(
                    ("Quotex rejected:", "Main WS")):
                _err = "Quotex rejected: " + _err
            return False, _err

        # Empty ack / requestId-only ack is not success: without a
        # real broker order id the outcome is unconfirmed (unknown),
        # and the caller must not treat it as an opened trade.
        _ack_id = None
        if isinstance(event_data, dict):
            for _k in ("id", "ticket", "uid", "orderId", "order_id",
                       "dealId", "deal_id"):
                if event_data.get(_k) not in (None, ""):
                    _ack_id = event_data[_k]
                    break
        elif event_data not in (None, ""):
            _ack_id = event_data
            event_data = {"id": _ack_id}
        if _ack_id is None:
            return False, ("Broker did not confirm order "
                           "(empty acknowledgement; outcome unknown)")

        logger.info("t_broker_ack_ms=%.1f tap_to_broker_ack_ms=%.1f asset=%s",
                    (time.monotonic() - _t0) * 1000.0,
                    (time.monotonic() - _t0) * 1000.0, asset)
        return True, event_data


    async def _reconcile_open_trade(self, asset, amount,
                                    direction, send_wall):
        """Ack miss ho to broker history me yehi trade dhoondo.

        Asset/amount/direction match aur khulne ka waqt send
        ke aas paas ho to trade khuli hui hai — wahi id wapas.
        Na mile to None (unknown, dobara buy kabhi nahi).
        """
        get_history = getattr(self, "get_history", None)
        if not callable(get_history):
            return None
        want_asset = "".join(ch for ch in str(asset).upper()
                             if ch.isalnum())
        want_dir = str(direction or "").lower()
        want_dir = {"buy": "call", "up": "call",
                    "sell": "put", "down": "put"}.get(
                        want_dir, want_dir)
        for _attempt in range(2):
            try:
                rows = await asyncio.wait_for(
                    get_history(), timeout=1.5)
            except Exception:
                rows = None
            _matches = []
            for row in rows or []:
                if not isinstance(row, dict):
                    continue
                row_asset = "".join(
                    ch for ch in str(row.get("asset")
                                     or row.get("symbol")
                                     or "").upper()
                    if ch.isalnum())
                # Fail closed: a row missing asset/direction/open
                # time cannot prove it is this trade. Previously
                # missing fields were treated as matches, so any
                # same-amount history row confirmed the order.
                if not row_asset or row_asset != want_asset:
                    continue
                _dir_raw = next((row[k] for k in (
                    "command", "direction", "action")
                    if row.get(k) not in (None, "")), "")
                row_dir = str(_dir_raw).lower()
                row_dir = {"buy": "call", "up": "call",
                           "sell": "put", "down": "put",
                           "1": "call", "0": "put"}.get(
                               row_dir, row_dir)
                if not row_dir or row_dir != want_dir:
                    continue
                try:
                    _amt = next((row[k] for k in (
                        "amount", "sum", "stake", "investment")
                        if row.get(k) not in (None, "")), None)
                    if abs(float(_amt) - float(amount)) > 0.01:
                        continue
                except (TypeError, ValueError):
                    continue
                opened = None
                for key in ("openTimestamp", "openTime",
                            "createdAt", "open_time", "time"):
                    if row.get(key) is not None:
                        try:
                            opened = float(row[key])
                        except (TypeError, ValueError):
                            try:
                                from datetime import datetime
                                opened = datetime.fromisoformat(
                                    str(row[key]).replace(
                                        "Z", "+00:00")).timestamp()
                            except Exception:
                                opened = None
                        break
                if opened is None:
                    continue
                if opened > 1e11:
                    opened /= 1000.0
                if opened < send_wall - 10 or \
                        opened > time.time() + 30:
                    continue
                trade_id = None
                for key in ("ticket", "id", "uid", "orderId",
                            "dealId"):
                    if row.get(key) not in (None, ""):
                        trade_id = row[key]
                        break
                if trade_id is not None:
                    _matches.append(trade_id)
            _unique = {str(m) for m in _matches}
            if len(_unique) == 1:
                trade_id = _matches[0]
                logger.info(
                    "orders/open ack miss, history se "
                    "confirm id=%s asset=%s",
                    trade_id, asset)
                return {"id": trade_id, "asset": asset,
                        "amount": amount,
                        "action": direction}
            if len(_unique) > 1:
                # Identical trades in the window: picking the first
                # could attach this order to the wrong trade id.
                logger.warning(
                    "reconcile ambiguous: %d matching trades", len(_unique))
                return None
            if _attempt == 0:
                await asyncio.sleep(0.4)
        return None

    async def buy(
            self, amount: float, asset: str, direction: str, duration: int, time_mode: str = "TIME"
    ) -> tuple[bool, Any]:
        """Places a buy order; dispatch foran, ack hadd 4.0s.

        Pehle ack_timeout=duration+5 tha — jis caller ne buy()
        bulaya us ki OPENING row 65s tak latak sakti thi.
        """
        return await self._dispatch_buy(
            amount, asset, direction, duration, time_mode,
            ack_timeout=10.0)

    async def fast_buy(
            self, amount: float, asset: str, direction: str, duration: int, time_mode: str = "TIME"
    ) -> tuple[bool, Any]:
        """Low-latency buy: wahi foran dispatch, ack hadd 4.0s.

        Broker-ack hadd 4.0s (Samran 2026-12-29): OPENING latka
        nahi rahega, asal rejection wajah foran aayegi. Timeout
        par caller history se confirm karta hai, blind retry
        nahi hota (double trade hifazat barkarar).
        """
        return await self._dispatch_buy(
            amount, asset, direction, duration, time_mode,
            ack_timeout=10.0)

    async def instant_buy(self, *args, **kwargs):
        """Zero-delay manual trade: fast_buy path, no HTTP pre-checks."""
        return await self.fast_buy(*args, **kwargs)

    async def open_pending(
            self, amount: float, asset: str, direction: str, duration: int, open_time: str | None = None
    ) -> tuple[bool, Any]:
        """Places a pending order to be executed at a specific future time.

        Serialized per API instance: pending_id/pending_confirm are
        single global slots, so concurrent calls previously cleared
        each other's state and could return the other order's id
        (stale/colliding). A timeout is *unconfirmed*, not proof the
        pending order was rejected.
        """
        if self.api is None:
            return False, "API not initialized"
        lock = getattr(self.api, "_open_pending_lock", None)
        if lock is None:
            lock = self.api._open_pending_lock = asyncio.Lock()
        async with lock:
            self.api.pending_id = None
            self.api.pending_successful = None
            self.api.slots.pending_confirm.clear()
            user_settings = await self.get_profile()
            offset_zone = user_settings.offset if user_settings else 0
            open_time_int = int(
                expiration.get_next_timeframe(int(time.time()), offset_zone, duration, open_time)
            )
            await self.api.open_pending(amount, asset, direction, duration, open_time_int)
            if self.api.pending_id is None:
                try:
                    payload = await self.api.slots.pending_confirm.wait(
                        timeout=DEFAULT_TIMEOUT)
                except asyncio.TimeoutError:
                    logger.error("Timeout pending order (unconfirmed).")
                    return False, "Timeout waiting for pending ID (unconfirmed)"
                if isinstance(payload, dict) and payload.get("error"):
                    return False, str(payload["error"])
                if self.api.pending_id is None and isinstance(payload, dict):
                    self.api.pending_id = payload.get("id")
            if self.api.pending_id is None:
                # Empty ack is not success.
                return False, "Pending order not confirmed (empty acknowledgement)"
            self.api.pending_successful = True
            # NOTE: do not call instruments_follow here — it used to
            # re-send pending/create, duplicating the pending order.
            return True, self.api.pending_successful

    async def sell_option(
            self, options_ids: list[str] | str, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[str, Any]:
        """Sells active options back to the broker before expiration.

        The WS handler now produces sold_options_respond /
        slots.sold_option_confirm on orders/cancel-style events. If
        no confirmation arrives within ``timeout`` the result is an
        explicit *unconfirmed* dict — the cancel frame was sent, so
        claiming failure (or resending) could double-act; callers
        must reconcile against open deals/history.
        """
        if self.api is None:
            raise RuntimeError("API not initialized")
        lock = getattr(self.api, "_sell_option_lock", None)
        if lock is None:
            lock = self.api._sell_option_lock = asyncio.Lock()
        async with lock:
            # Reset sentinel BEFORE sending — a fast response must
            # not be wiped out, and a stale response from a previous
            # sell must not confirm this one.
            self.api.sold_options_respond = None
            slot = getattr(self.api.slots, "sold_option_confirm", None)
            if slot is not None:
                slot.clear()
            await self.api.sell_option(options_ids)
            try:
                if slot is not None:
                    result = await slot.wait(timeout=float(timeout))
                    if isinstance(result, dict):
                        return result
                    return {"status": "confirmed", "confirmed": True,
                            "result": result}
                await wait_until(
                    lambda: self.api.sold_options_respond is not None,
                    timeout=float(timeout),
                    poll_interval=0.2,
                )
            except asyncio.TimeoutError:
                logger.error("Sell option unconfirmed after %ss", timeout)
                return {"status": "unconfirmed", "confirmed": False,
                        "options_ids": options_ids,
                        "error": "Timeout waiting for sell option "
                                 "response (outcome unknown)"}
            result = self.api.sold_options_respond
            return result if isinstance(result, dict) else {
                "status": "confirmed", "confirmed": True, "result": result}

    async def check_win(
            self, order_id: str | int, duration: int = 0,
            timeout: float | None = None) -> tuple[str, float]:
        """Checks if a trade operation resulted in a win based on its ID.

        Returns ("win"|"loss"|"draw", profit) for a known closed
        result. On timeout — or if the result was already consumed
        by an earlier check_win call — returns ("unknown", 0.0):
        a timeout is NOT a loss, and callers must not book it as one
        (martingale/P&L logic should reconcile via history instead).
        """
        if self.api is None:
            return "unknown", 0.0
        key = str(order_id)
        consumed = getattr(self.api, "_check_win_consumed", None)
        if consumed is None:
            from collections import OrderedDict
            consumed = self.api._check_win_consumed = OrderedDict()
        if key in consumed:
            return "unknown", 0.0

        def _consume(win: Any, profit: Any) -> tuple[str, float]:
            # Delete both int and str cache keys: producers stored
            # both, and deleting one left the other to be counted
            # again by the next call (double-count + leak).
            for k in (order_id, key):
                try:
                    self.api.listinfodata.delete(k)
                except Exception:
                    pass
            try:
                profit_f = float(profit or 0)
            except (TypeError, ValueError):
                profit_f = 0.0
            win_s = str(win or "").lower()
            if win_s not in ("win", "loss", "draw"):
                win_s = "win" if profit_f > 0 else \
                    "draw" if profit_f == 0 else "loss"
            consumed[key] = True
            while len(consumed) > 512:
                consumed.popitem(last=False)
            return win_s, profit_f

        # Fast path: result may already be cached (closed deal
        # arrived before this method was called).
        for k in (order_id, key):
            cached = self.api.listinfodata.get(k)
            if cached and cached.get("game_state") == 1:
                return _consume(cached.get("win"), cached.get("profit", 0))

        # Event-driven path: wait on the keyed win_result slot fired
        # by _on_message when the matching order closes. Re-check the
        # cache after creating the slot in case the close landed in
        # between (producer only sets an existing slot).
        slot = self.api.slots.win_result(key)
        for k in (order_id, key):
            cached = self.api.listinfodata.get(k)
            if cached and cached.get("game_state") == 1:
                self.api.slots.release_win_result(key)
                return _consume(cached.get("win"), cached.get("profit", 0))
        if timeout is None:
            timeout = min(300.0, float(duration) + 60.0) if duration else 300.0
        try:
            result = await slot.wait(timeout=float(timeout))
        except asyncio.TimeoutError:
            return "unknown", 0.0
        finally:
            self.api.slots.release_win_result(key)
        if not isinstance(result, dict) or not result:
            return "unknown", 0.0
        return _consume(result.get("win"), result.get("profit", 0))

    async def get_result(self, operation_id: str) -> tuple[str | None, Any]:
        """Check if the trade is a win based on its ID.

        Zero profit is a draw (refund), not a loss; a missing/null
        profitAmount is unknown rather than a crash or a loss.
        """
        data_history = await self.get_history()
        for item in data_history:
            ticket = item.get("ticket", item.get("id"))
            if ticket is not None and str(ticket) == str(operation_id):
                raw = item.get("profitAmount", item.get("profit"))
                if raw is None:
                    return None, item
                try:
                    profit = float(raw)
                except (TypeError, ValueError):
                    return None, item
                status = "win" if profit > 0 else \
                    "draw" if profit == 0 else "loss"
                return status, item
        return None, "OperationID Not Found."

    def get_profit(self) -> float:
        """Retrieves the profit amount from the current active operation."""
        if self.api:
            return self.api.profit_in_operation or 0.0
        return 0.0

    async def get_history(self) -> list[dict[str, Any]]:
        """Get the trader's history based on account type."""
        if self.api is None:
            return []

        account_type = AccountType.DEMO if self.account_is_demo else AccountType.REAL
        history = await self.api.get_trader_history(account_type, page=1)
        # Jad (2026-12-29 did-not-confirm): history dict aati
        # thi aur list(dict) sirf keys (strings) de deta tha —
        # reconcile ko ek bhi trade row nahi milti thi, khuli
        # trade bhi "not in history" ban jati thi. Har shape
        # se asal rows nikalo.
        for _ in range(3):
            if isinstance(history, list):
                return [r for r in history
                        if isinstance(r, dict)]
            if not isinstance(history, dict):
                return []
            nxt = None
            for key in ("data", "trades", "history", "items",
                        "deals", "result"):
                if isinstance(history.get(key), (list, dict)):
                    nxt = history[key]
                    break
            if nxt is None:
                return [history] if history.get("ticket") or \
                    history.get("id") else []
            history = nxt
        return []
