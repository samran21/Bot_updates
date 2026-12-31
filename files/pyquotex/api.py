import asyncio
import logging
import math
import random
import re
import time
from collections import OrderedDict, defaultdict, deque
from typing import Any, Awaitable, Callable

from .global_value import AuthStatus, ConnectionState, WebsocketStatus
from .network.history import GetHistory
from .network.login import Login
from .network.logout import Logout
from .network.navigator import Browser
from .network.settings import Settings
from .network.stealth import select_profile
from .utils import json_utils as json
from .utils.account_type import AccountType
from .utils.async_utils import EventRegistry
from .ws.channels.buy import Buy
from .ws.channels.candles import GetCandles
from .ws.channels.sell_option import SellOption
from .ws.channels.ssid import Ssid
from .ws.client import WebsocketClient
from .ws.objects.candles import Candles
from .ws.objects.listinfodata import ListInfoData
from .ws.objects.profile import Profile
from .ws.objects.timesync import TimeSync

logger = logging.getLogger(__name__)

_SECRET_RE = re.compile(
    r"(?i)((?:session|ssid|token|password|cookie|authorization)"
    r"[\"']?\s*[:=]\s*[\"']?)[^\"',\s}\]]+"
)


def _redact(text: Any) -> str:
    """Log-safe text: session/token/password values never reach logs."""
    out = str(text)
    if "authorization" in out and "session" in out:
        return '42["authorization",<redacted>]'
    return _SECRET_RE.sub(r"\1<redacted>", out)[:300]



class QuotexAPI:
    """Class for communication with Quotex API."""

    def __init__(
            self,
            host: str,
            username: str,
            password: str,
            lang: str,
            proxies: dict[str, str] | None = None,
            resource_path: str | None = None,
            user_data_dir: str = ".",
            on_otp_callback: Callable | None = None,
            reconnect_policy: Any = None,
            wss_url_override: str | None = None,
            profile_rotation: int = 0,
    ):
        """
        :param str host: The hostname or ip address of a Quotex server.
        :param str username: The username of a Quotex server.
        :param str password: The password of a Quotex server.
        :param str lang: The lang of a Quotex platform.
        :param proxies: The proxies of a Quotex server.
        :param user_data_dir: The path browser user data dir.
        :param on_otp_callback: Callback function for OTP (2FA) input.
        :param wss_url_override: Replace the computed ``wss://ws2.{host}``
            URL with this value. Primarily a test hook so the offline
            integration tests can point at a local replay server, but
            also useful for routing through a custom proxy.
        """
        self.state = ConnectionState()
        self.on_otp_callback = on_otp_callback
        self.reconnect_policy = reconnect_policy
        self._ws_send_lock = asyncio.Lock()
        # Har orders/open ka apna ack waiter (Samran 2026-12-29
        # OPENING/Sending 6s): pehle ek hi global buy_confirm
        # slot tha, doosri entry use clear kar ke pehli ka ack
        # kha jati thi aur row latak jati thi. Waiter FIFO hai,
        # ack me requestId ho to wahi waiter pehle milta hai.
        self._buy_ack_waiters: deque = deque()
        # Order ids that already confirmed a waiter: a duplicate ack
        # (placeholder + dict reprocessing, broker resend) must not
        # confirm a second, different trade.
        self._confirmed_order_ids: OrderedDict[str, float] = OrderedDict()
        self._background_tasks: set = set()
        self._connect_lock = asyncio.Lock()
        self._closed = False
        self._pending_request_id: Any = None
        self._training_balance_pending_at: float = 0.0
        self._check_win_consumed: OrderedDict[str, bool] = OrderedDict()
        self._last_trade_send_timing: dict[str, float] = {}

        self.socket_option_opened: dict[str, Any] = {}
        self.buy_id: str | int | None = None
        self.pending_id: str | int | None = None
        self.trace_ws: bool = False
        self.buy_expiration: int | None = None
        self.current_asset: str | None = None
        self.current_period: int | None = None
        self.buy_successful: bool | None = None
        self.pending_successful: bool | None = None
        self.account_balance: dict[str, Any] | None = None
        self.account_type: int | None = AccountType.DEMO
        self.tournament_id: int = 0
        self.instruments: list[Any] = []
        self.training_balance_edit_request: dict[str, Any] | None = None
        self.profit_in_operation: float | None = None
        self.sold_options_respond: Any = None
        self.sold_digital_options_respond: Any = None
        self.listinfodata = ListInfoData()
        self.timesync = TimeSync()
        self.candles = Candles()
        self.profile = Profile()

        self.host = host
        self.https_url = f"https://{host}"
        self.wss_url = (
            wss_url_override
            if wss_url_override
            else f"wss://ws2.{host}/socket.io/?EIO=3&transport=websocket"
        )
        self.wss_message: str | None = None
        self.websocket_client: WebsocketClient | None = None
        self._websocket_task: asyncio.Task | None = None
        self.set_ssid: Any = None
        self.object_id: Any = None
        self.token_login2fa: str | None = None
        self.is_logged: bool = False
        self._temp_status: str = ""
        # Placeholder FIFO (2026-12-29, Samran: trade phir open
        # nahi hui): pehle ek hi _temp_status tha, buy bhejne ke
        # baad candle/history placeholder aate hi orders/open
        # wali pehchan overwrite ho jati thi aur broker ack
        # galat branch me ja kar buy_confirm kabhi fire nahi
        # hota tha — trade khulti bhi to "could not be
        # confirmed" aata tha. Ab har placeholder apni bari
        # par queue me rehta hai, data payload sab se purana
        # wala consume karta hai.
        self._temp_queue: list[str] = []
        self._temp_queue_at: list[float] = []
        self.username = username
        self.password = password
        self.resource_path = resource_path
        self.user_data_dir = user_data_dir
        self.proxies = proxies
        self.lang = lang
        self.settings_list: dict[str, Any] = {}
        self.signal_data: dict[str, Any] = {}
        self.get_candle_data: dict[str, Any] = {}
        self.historical_candles: dict[str, Any] = {}
        self.candle_v2_data: dict[str, Any] = {}
        self.realtime_price: dict[str, deque[dict[str, Any]]] = defaultdict(
            lambda: deque(maxlen=1000)
        )
        self.last_tick_at: dict[str, float] = {}
        self._tick_events: dict[str, asyncio.Event] = {}
        self._tick_listeners: list[Callable[[str, float, float, Any], Any]] = []
        self._signal_listeners: list[Callable[[Any], Any]] = []
        self.realtime_price_data: list[Any] = []
        self.realtime_candles: dict[str, Any] = {}
        self.realtime_sentiment: dict[str, Any] = {}
        self.traders_mood: dict[str, Any] = {}
        self.candle_generated_check = defaultdict(lambda: defaultdict(dict))
        self.candle_generated_all_size_check = defaultdict(dict)
        self.top_list_leader: dict[str, Any] = {}
        self.session_data: dict[str, Any] = {}
        self.stealth_profile = select_profile(seed=username, rotation_offset=int(profile_rotation or 0))
        self.browser = Browser(proxies=proxies, stealth_profile=self.stealth_profile)
        self.browser.set_headers()
        self.settings = Settings(self)
        self.event_registry = EventRegistry()
        from pyquotex._api._waits import SlotRegistry

        self.slots = SlotRegistry()
        self.profit_today: float | None = None
        self.heartbeat_task: asyncio.Task | None = None

        # Last time an inbound frame arrived; used by the stale watchdog
        # in :class:`pyquotex.ws.client.WebsocketClient` to decide when
        # to recycle a silent connection.
        self.last_message_at: float = time.monotonic()
        # last_rx_ts: aakhri inbound frame ka waqt (heartbeat
        # half-open socket pehchanta hai, tap se pehle recycle).
        self.last_rx_ts: float = self.last_message_at
        # Trade diagnostic (Samran 2026-12-29 AUD/NZD timeout):
        # orders/open ke baad kitne inbound frame aaye, yehi
        # batata hai socket zinda tha ya broker khamosh tha.
        self._rx_frame_count: int = 0
        self._last_rx_event: str = ""
        self._auth_sent_at: float = 0.0

        # Active stream subscriptions, replayed after auto-reconnect.
        from pyquotex.qxtypes import Subscription  # local import to avoid cycle

        self._subscriptions: dict[str, Subscription] = {}

        # Dispatch table for "control" events: maps Socket.IO event name
        # to an async handler taking the event payload. Refactor of the
        # previous if/elif chain in :meth:`_on_message`.
        self._control_handlers: dict[str, Callable[[Any], Awaitable[None]]] = {
            "s_authorization": self._h_auth_ok,
            "instruments/list": self._h_instruments_list,
            "trader/history": self._h_trader_history,
            "balance": self._h_balance,
            "candle-generated": self._h_candle_generated,
            "sentiment": self._h_sentiment,
            "signals": self._h_signals,
            "signal/list": self._h_signals,
            "signals/list": self._h_signals,
            "signal/update": self._h_signals,
            "signal/new": self._h_signals,
        }

    # ------------------------------------------------------------------
    # Subscription tracking (replayed by WebsocketClient after reconnect)
    # ------------------------------------------------------------------
    def _track_subscription(
        self,
        kind: str,
        asset: str,
        period: int | None = None,
        **extra: Any,
    ) -> None:
        """Record an active stream so it can be replayed after reconnect."""
        from pyquotex.qxtypes import Subscription

        key = f"{kind}:{asset}:{period or 0}"
        self._subscriptions[key] = Subscription(
            kind=kind,  # type: ignore[arg-type]
            asset=asset,
            period=period,
            extra=dict(extra),
        )

    def _forget_subscription(self, kind: str, asset: str, period: int | None = None) -> None:
        key = f"{kind}:{asset}:{period or 0}"
        self._subscriptions.pop(key, None)

    # ------------------------------------------------------------------
    # Control-event handlers (dispatch table targets)
    # ------------------------------------------------------------------
    async def _h_auth_ok(self, data: Any) -> None:
        self.state.auth_status = AuthStatus.AUTHENTICATED
        await self.event_registry.set_event("auth_changed", self.state.auth_status)

    async def _h_instruments_list(self, data: Any) -> None:
        if isinstance(data, dict) and data.get("_placeholder"):
            self._queue_placeholder(f'451-["instruments/list",{json.dumps_str(data)}]')
        else:
            self.instruments = data
            await self.event_registry.set_event("instruments_ready", data)

    async def _h_trader_history(self, data: Any) -> None:
        await self.event_registry.set_event("history_ready", data)

    async def _h_balance(self, data: Any) -> None:
        self.account_balance = data
        if data is not None:
            self.slots.balance.set(data)
            self.slots.balance_update.set(data)
            # Producer for edit_practice_balance: a balance update
            # shortly after demo/refill is its confirmation.
            if self._training_balance_pending_at and \
                    time.monotonic() - self._training_balance_pending_at < 30:
                self._training_balance_pending_at = 0.0
                self.training_balance_edit_request = data
                self.slots.training_balance_edit.set(data)
        await self.event_registry.set_event("balance_ready", data)

    @staticmethod
    def _order_id_of(order: Any) -> Any:
        """Har ack shape se id (Samran 2026-12-29 did-not-confirm).

        Broker ack kabhi {"order": {...}}, kabhi {"deal": {...}},
        kabhi uid/orderId/dealId ke saath aata hai; purana listener
        sirf id/ticket/requestId dekhta tha, ack aa kar bhi
        "Broker did not confirm" ban jata tha.
        """
        if isinstance(order, bool):
            return None
        if isinstance(order, (int, float)):
            return int(order) if float(order).is_integer() else order
        if isinstance(order, str) and order.strip().isdigit():
            return order.strip()
        if not isinstance(order, dict):
            return None
        # requestId/request_id deliberately excluded: it identifies
        # our request, not a broker order. Treating it as the order
        # id confirmed trades with a fabricated id.
        for key in ("id", "ticket", "uid", "orderId", "order_id",
                    "dealId", "deal_id", "operationId",
                    "operation_id"):
            value = order.get(key)
            if value is not None and value != "":
                return value
        for key in ("order", "deal", "data", "result"):
            nested = order.get(key)
            if isinstance(nested, dict):
                value = QuotexAPI._order_id_of(nested)
                if value is not None:
                    return value
            elif isinstance(nested, list) and nested:
                value = QuotexAPI._order_id_of(nested[0])
                if value is not None:
                    return value
        return None

    @staticmethod
    def _unwrap_ack_order(order: Any) -> Any:
        """Nested ack ka asal order dict nikalo.

        {"data": {"id":..., "asset":...}} jaisi shape me id
        mil jata tha lekin asset/amount/action bahar wale
        khaali dict par dhoondhe jate thay; strict list match
        is liye ack ko purani trade samajh kar gira deta tha.
        Bahar wala requestId andar na ho to barkarar rakho.
        """
        current = order
        outer_request_id = None
        for _ in range(4):
            if not isinstance(current, dict):
                return current
            if outer_request_id is None:
                outer_request_id = current.get(
                    "requestId", current.get("request_id"))
            nested = None
            for key in ("order", "deal", "data", "result"):
                if isinstance(current.get(key), dict):
                    nested = current[key]
                    break
            if nested is None:
                break
            current = nested
        if isinstance(current, dict) and outer_request_id is not None \
                and current.get("requestId") is None \
                and current.get("request_id") is None:
            current = dict(current)
            current["requestId"] = outer_request_id
        return current

    @staticmethod
    def _norm_ack_asset(value: Any) -> str:
        return "".join(ch for ch in str(value or "").upper()
                       if ch.isalnum())

    @staticmethod
    def _norm_ack_action(value: Any) -> str:
        raw = str(value or "").strip().lower()
        if raw in ("call", "up", "buy", "1", "long"):
            return "call"
        if raw in ("put", "down", "sell", "0", "short"):
            return "put"
        return raw

    def register_buy_ack_waiter(self, request_id: Any = None,
                                asset: Any = None,
                                amount: Any = None,
                                action: Any = None):
        """orders/open bhejne se pehle is order ka ack waiter.

        Previous trade expiry/0:00 par ho ya doosri entry ack
        ke intezar me ho, naya dispatch is registration par
        nahi rukta — sirf ek Future queue me lagta hai.
        """
        fut = asyncio.get_running_loop().create_future()
        fut._stratex_request_id = request_id  # type: ignore[attr-defined]
        # Ack kisi bhi event naam se aaye (order/opened,
        # buy_complete, active_orders), is metadata se sahi
        # order pehchana jayega — purana listener sirf kuch
        # shapes sunta tha, ack aa kar bhi timeout hota tha.
        fut._stratex_asset = str(asset or "")  # type: ignore[attr-defined]
        fut._stratex_amount = amount  # type: ignore[attr-defined]
        fut._stratex_action = self._norm_ack_action(action)  # type: ignore[attr-defined]
        fut._stratex_created = time.monotonic()  # type: ignore[attr-defined]
        fut._stratex_created_wall = time.time()  # type: ignore[attr-defined]
        waiters = getattr(self, "_buy_ack_waiters", None)
        if waiters is None:
            waiters = self._buy_ack_waiters = deque()
        # Prune finished waiters so a leaked/done entry cannot be
        # chosen for a later ack or grow the queue unboundedly.
        for dead in [f for f in list(waiters) if f.done()]:
            try:
                waiters.remove(dead)
            except ValueError:
                pass
        waiters.append(fut)
        return fut

    def cancel_buy_ack_waiter(self, fut: Any) -> None:
        waiters = getattr(self, "_buy_ack_waiters", None)
        if waiters is not None:
            try:
                waiters.remove(fut)
            except ValueError:
                pass
        if fut is not None and not fut.done():
            fut.cancel()

    def trade_socket_state(self):
        """(connected, authorized, rx_frames) — asal halat.

        Jad: websocket property client object hone par bhi
        truthy rehti thi chahe andar ka socket mar chuka ho,
        aur auth_status pichli connection se AUTHENTICATED
        reh jata tha. Trade dispatch isi asal halat ko
        parhega, object ke wajood ko nahi.
        """
        client = getattr(self, "websocket_client", None)
        connected = False
        if client is not None:
            is_alive = getattr(client, "is_alive", None)
            if callable(is_alive):
                connected = bool(is_alive())
            elif hasattr(client, "_ws"):
                connected = getattr(client, "_ws", None) is not None
            else:  # purana fake client, wss hi saboot hai
                connected = getattr(client, "wss", None) is not None
        authorized = (
            getattr(getattr(self, "state", None), "auth_status", None)
            == AuthStatus.AUTHENTICATED)
        return connected, authorized, int(
            getattr(self, "_rx_frame_count", 0) or 0)

    async def reauthorize(self) -> bool:
        """Reconnect ke baad authorization frame dobara bhejo.

        Sirf tab jab socket asal me zinda ho aur SSID mojood
        ho; session value kabhi log nahi hoti.
        """
        connected, _authorized, _rx = self.trade_socket_state()
        if not connected or not getattr(self.state, "SSID", None):
            return False
        payload = {
            "session": self.state.SSID,
            "isDemo": int(self.account_type)
            if self.account_type is not None else 1,
            "tournamentId": 0,
        }
        self.state.auth_status = AuthStatus.AUTHENTICATING
        self._auth_sent_at = time.monotonic()
        frame = f'42["authorization",{json.dumps_str(payload)}]'
        try:
            strict = getattr(self.websocket, "send_strict", None)
            if callable(strict):
                await strict(frame)
            else:
                await self.websocket.send(frame)
        except Exception:
            # State must not claim AUTHENTICATING for a frame that
            # never went out.
            self.state.auth_status = AuthStatus.NOT_AUTHENTICATED
            raise
        return True

    def _choose_buy_waiter(self, order: Any,
                           strict_match: bool = False):
        """Ack ke liye sahi waiter: requestId pehle, phir
        (asset, amount, action) match, aakhir me FIFO.

        strict_match (active_orders/deals list): purani khuli
        trade ka update naye order ka ack nahi ban sakta —
        sirf metadata match wala waiter milega, FIFO nahi.
        """
        waiters = getattr(self, "_buy_ack_waiters", None)
        if not waiters:
            return None
        live = [f for f in list(waiters) if not f.done()]
        if not live:
            return None
        order = self._unwrap_ack_order(order)
        if isinstance(order, dict):
            req = order.get("requestId", order.get("request_id"))
            if req is not None:
                for fut in live:
                    if str(getattr(fut, "_stratex_request_id", "")) \
                            == str(req):
                        return fut
                # Sirf ek waiter ho to ye usi ka ack hai, chahe
                # broker requestId doosri shakal me bheje
                # (Samran 2026-12-30: ack aa kar bhi timeout).
                if len(live) == 1:
                    return live[0]
                return None
            o_asset = str(order.get("asset")
                          or order.get("symbol") or "")
            o_amount = order.get("amount", order.get("sum"))
            o_action = self._norm_ack_action(
                order.get("action") or order.get("direction")
                or order.get("command"))
            if o_asset or o_amount is not None or o_action:
                for fut in live:
                    if time.monotonic() - float(getattr(
                            fut, "_stratex_created", 0) or 0) > 30:
                        continue
                    if o_asset and getattr(
                            fut, "_stratex_asset", "") \
                            and self._norm_ack_asset(o_asset) \
                            != self._norm_ack_asset(getattr(
                                fut, "_stratex_asset", "")):
                        continue
                    if o_amount is not None and getattr(
                            fut, "_stratex_amount", None) is not None:
                        try:
                            if abs(float(o_amount) - float(
                                    fut._stratex_amount)) > 0.001:  # type: ignore[attr-defined]
                                continue
                        except (TypeError, ValueError):
                            continue
                    if o_action and getattr(
                            fut, "_stratex_action", "") \
                            and o_action != fut._stratex_action:  # type: ignore[attr-defined]
                        continue
                    if strict_match:
                        _opened = None
                        for _k in ("openTimestamp", "openTime",
                                   "createdAt", "open_time",
                                   "time"):
                            if order.get(_k) is not None:
                                try:
                                    _opened = float(order[_k])
                                except (TypeError, ValueError):
                                    _opened = None
                                break
                        if _opened is not None:
                            if _opened > 1e11:
                                _opened /= 1000.0
                            _created_wall = float(getattr(
                                fut, "_stratex_created_wall", 0)
                                or 0)
                            if _created_wall and \
                                    _opened < _created_wall - 10:
                                continue  # purani trade, ack nahi
                    return fut
                if len(live) == 1 and not strict_match:
                    return live[0]
                return None
            elif strict_match:
                return None
        elif strict_match:
            return None
        return live[0]

    def _fire_buy_confirm(self, order: Any,
                          strict_match: bool = False) -> Any:
        order = self._unwrap_ack_order(order)
        order_id = self._order_id_of(order)
        if order_id is not None:
            confirmed = getattr(self, "_confirmed_order_ids", None)
            if confirmed is None:
                confirmed = self._confirmed_order_ids = OrderedDict()
            if str(order_id) in confirmed:
                # Duplicate ack for an already-confirmed order must
                # not confirm a second trade.
                return None
            chosen = self._choose_buy_waiter(order, strict_match)
            if chosen is None and getattr(self, "_buy_ack_waiters", None):
                # Waiters exist but this ack matches none of them
                # (mismatched requestId/metadata or strict list row):
                # leave buy_id/slot untouched.
                return None
            confirmed[str(order_id)] = time.monotonic()
            while len(confirmed) > 512:
                confirmed.popitem(last=False)
            self.buy_id = order_id
            self.buy_successful = True
            payload = {"id": order_id}
            if isinstance(order, dict):
                for key in ("requestId", "request_id"):
                    if order.get(key) is not None:
                        payload["request_id"] = order[key]
                        break
                for key in ("asset", "amount", "action",
                            "openPrice", "open_price", "price"):
                    if order.get(key) is not None:
                        payload[key] = order[key]
            self.slots.buy_confirm.set(payload)
            waiters = getattr(self, "_buy_ack_waiters", None)
            if chosen is not None and waiters is not None:
                try:
                    waiters.remove(chosen)
                except ValueError:
                    pass
                if not chosen.done():
                    chosen.set_result(payload)
        return order_id

    def _fire_buy_error(self, reason: Any,
                        order: Any = None) -> bool:
        """Broker rejection foran waiter ko: timeout ka intezar
        nahi, asal wajah screen par aayegi.

        Only the waiter this rejection identifies is failed. With no
        identifying info and several waiters pending, failing the
        oldest (previous behaviour) killed an unrelated trade; the
        ambiguous rejection is logged and waiters resolve via their
        own ack/timeout/reconcile instead. With exactly one waiter,
        it is unambiguously that order's rejection.
        """
        waiters = getattr(self, "_buy_ack_waiters", None)
        live = [f for f in list(waiters or []) if not f.done()]
        if not live:
            return False
        # An empty/absent order carries no identity: _choose_buy_waiter
        # would FIFO-pick the oldest, which is exactly the bug.
        _identified = isinstance(order, dict) and any(
            order.get(k) not in (None, "") for k in (
                "requestId", "request_id", "asset", "symbol",
                "amount", "sum", "action", "direction", "command"))
        chosen = self._choose_buy_waiter(order) if _identified else None
        if chosen is None:
            if _identified:
                return False
            if len(live) != 1:
                logger.warning(
                    "Ambiguous order rejection with %d waiters: %s",
                    len(live), _redact(reason))
                return False
            chosen = live[0]
        if waiters is not None:
            try:
                waiters.remove(chosen)
            except ValueError:
                pass
        if not chosen.done():
            chosen.set_result({"error": str(reason)})
        return True

    def _fire_all_buy_errors(self, reason: Any) -> int:
        """Fail every pending ack waiter (auth reject / socket close).

        Previously only the oldest waiter was failed and the rest
        hung until their individual timeouts.
        """
        waiters = getattr(self, "_buy_ack_waiters", None)
        live = [f for f in list(waiters or []) if not f.done()]
        if waiters is not None:
            waiters.clear()
        for fut in live:
            if not fut.done():
                fut.set_result({"error": str(reason)})
        return len(live)

    async def _h_candle_generated(self, data: Any) -> None:
        if not isinstance(data, dict):
            return
        asset = data.get("asset")
        period = data.get("period")
        if asset and period:
            self.candle_generated_check[str(asset)][int(period)] = data
            self.candle_generated_all_size_check[str(asset)] = data
            # Instant broker candle sync: positional [t,o,c,h,l] ya
            # dict high/max low/min, realtime_candles me merge.
            raw = data.get("candle") or data.get("data") or data
            candle = None
            if isinstance(raw, (list, tuple)) and len(raw) >= 5:
                try:
                    candle = {"time": int(float(raw[0])),
                              "open": float(raw[1]),
                              "close": float(raw[2]),
                              "high": float(raw[3]),
                              "low": float(raw[4])}
                except (TypeError, ValueError):
                    candle = None
            elif isinstance(raw, dict) and "time" in raw:
                try:
                    o = float(raw["open"]); cl = float(raw["close"])
                    candle = {"time": int(float(raw["time"])),
                              "open": o, "close": cl,
                              "high": float(raw.get("high", raw.get("max", max(o, cl)))),
                              "low": float(raw.get("low", raw.get("min", min(o, cl))))}
                except (KeyError, TypeError, ValueError):
                    candle = None
            if candle and candle["close"] > 0:
                key = f"{asset}:{int(period)}"
                cur = self.realtime_candles.get(key)
                if isinstance(cur, dict) and cur.get("time") == candle["time"]:
                    candle = {"time": candle["time"],
                              "open": cur.get("open", candle["open"]),
                              "high": max(cur.get("high", candle["high"]), candle["high"]),
                              "low": min(cur.get("low", candle["low"]), candle["low"]),
                              "close": candle["close"]}
                self.realtime_candles[key] = candle
                await self.event_registry.set_event(
                    f"candle_sync_{asset}", candle)

    async def _h_sentiment(self, data: Any) -> None:
        if not isinstance(data, dict):
            return
        asset = data.get("asset")
        if asset:
            self.traders_mood[asset] = data
            self.realtime_sentiment[asset] = data

    def add_tick_listener(self, callback: Callable[[str, float, float, Any], Any]) -> None:
        """Register a sync or async listener invoked immediately on every price tick."""
        if callback not in self._tick_listeners:
            self._tick_listeners.append(callback)

    def remove_tick_listener(self, callback: Callable[[str, float, float, Any], Any]) -> None:
        """Remove a previously registered tick listener."""
        try:
            self._tick_listeners.remove(callback)
        except ValueError:
            pass

    def add_signal_listener(self, callback: Callable[[Any], Any]) -> None:
        """Register a sync or async listener invoked on real-time signal events."""
        if callback not in self._signal_listeners:
            self._signal_listeners.append(callback)

    def remove_signal_listener(self, callback: Callable[[Any], Any]) -> None:
        """Remove a previously registered signal listener."""
        try:
            self._signal_listeners.remove(callback)
        except ValueError:
            pass

    def get_tick_event(self, asset: str) -> asyncio.Event:
        """Return an asyncio.Event that fires when a tick arrives for ``asset``."""
        ev = self._tick_events.get(asset)
        if ev is None:
            ev = asyncio.Event()
            self._tick_events[asset] = ev
        return ev

    async def _dispatch_listeners(self, listeners: list[Callable[..., Any]], *args: Any, wait: bool = True) -> None:
        for cb in list(listeners):
            try:
                res = cb(*args)
                if asyncio.iscoroutine(res):
                    if wait:
                        await res
                    else:
                        # Fast tick (Samran 2026-12-29): async
                        # listener WS recv loop ko na roke,
                        # warna agle tick queue me atak jate
                        # hain aur rate gir jata hai.
                        _task = asyncio.ensure_future(res)
                        _tasks = getattr(self, "_background_tasks", None)
                        if _tasks is None:
                            _tasks = self._background_tasks = set()
                        _tasks.add(_task)
                        _task.add_done_callback(_tasks.discard)
            except Exception as exc:
                logger.debug("Listener %r raised: %s", cb, _redact(exc))

    async def _emit_tick(self, asset: str, ts: float, price: float, raw_item: Any) -> None:
        """Record a tick in O(1) and push to listeners without polling lag."""
        # Phase 3: invalid/cross-asset tick chart tak kabhi nahi.
        if (not asset or isinstance(price, bool)
                or not math.isfinite(float(price)) or float(price) <= 0
                or not math.isfinite(float(ts)) or float(ts) <= 0):
            return
        last = getattr(self, "_last_valid_price", None)
        if last is None:
            last = self._last_valid_price = {}
        prev = last.get(asset)
        if prev and abs(float(price) - prev) / prev > 0.12:
            cand = getattr(self, "_tick_candidates", None)
            if cand is None:
                cand = self._tick_candidates = {}
            rows = (cand.get(asset, []) + [float(price)])[-3:]
            cand[asset] = rows
            if len(rows) < 3 or max(rows) / min(rows) > 1.02:
                return
        last[asset] = float(price)
        self.feed_latency_ms = max(
            0.0, (time.time() - float(ts)) * 1000.0)
        self.timesync.server_timestamp = ts
        # Broker clock offset (Samran 2026-12-29): expiry device
        # clock se nahi, broker waqt se bane taake galat bucket
        # par Quotex khamoshi se reject na kare.
        self._broker_time_offset = float(ts) - time.time()
        self._broker_offset_at = time.monotonic()
        self.last_tick_at[asset] = time.monotonic()
        self.realtime_price[asset].append({"time": ts, "price": price})
        self.realtime_candles[asset] = raw_item
        ev = self._tick_events.get(asset)
        if ev is not None and not ev.is_set():
            ev.set()
        if self._tick_listeners:
            direction = raw_item[3] if isinstance(raw_item, list) and len(raw_item) > 3 else None
            await self._dispatch_listeners(self._tick_listeners, asset, float(ts), float(price), direction, wait=False)

    async def _h_signals(self, data: Any) -> None:
        """Handle real-time Quotex trading signal updates."""
        if isinstance(data, dict) and data.get("_placeholder"):
            self._queue_placeholder(f'451-["signals",{json.dumps_str(data)}]')
            return
        self.signal_data = data
        await self.event_registry.set_event("signals_ready", data)
        if self._signal_listeners:
            await self._dispatch_listeners(self._signal_listeners, data)

    # ------------------------------------------------------------------
    # WebSocket lifecycle
    # ------------------------------------------------------------------
    # ------------------------------------------------------------------
    # Placeholder (binary attachment) FIFO
    # ------------------------------------------------------------------
    @staticmethod
    def _placeholder_event(frame: str) -> str:
        match = re.match(r'^\d+-\["([^"]+)"', frame or "")
        return match.group(1) if match else ""

    def _queue_placeholder(self, frame: str) -> None:
        queue = getattr(self, "_temp_queue", None)
        if queue is None:
            queue = self._temp_queue = []
        stamps = getattr(self, "_temp_queue_at", None)
        if stamps is None:
            stamps = self._temp_queue_at = []
        # Bound + expire: an attachment that never arrives must not
        # poison every later payload by sitting at the FIFO head.
        now = time.monotonic()
        while queue and stamps and now - stamps[0] > 30:
            queue.pop(0)
            stamps.pop(0)
        while len(queue) >= 64:
            queue.pop(0)
            if stamps:
                stamps.pop(0)
        queue.append(frame)
        stamps.append(now)

    def _placeholder_payload_matches(self, frame: str, payload: Any) -> bool:
        """Whether a non-control payload can be this placeholder's
        attachment. Previously *any* payload consumed the oldest
        placeholder, so an interleaved tick/balance frame stole an
        order ack's identity (and vice versa)."""
        event = self._placeholder_event(frame)
        if not event:
            return False
        # Tick frame: [[asset, ts, price], ...] is never an attachment.
        if isinstance(payload, list) and payload and all(
                isinstance(i, list) and len(i) in (3, 4)
                and isinstance(i[0], str)
                and isinstance(i[1], (int, float))
                for i in payload):
            return False
        is_balance = isinstance(payload, dict) and bool(
            payload.get("liveBalance") or payload.get("demoBalance"))
        if is_balance:
            return event in ("s_authorization", "balance",
                             "authorization", "profile")
        is_candle = isinstance(payload, dict) and bool(
            payload.get("candles") or payload.get("data")) and \
            self._order_id_of(payload) is None
        if event in ("history/load", "history/list/v2", "history/list"):
            return is_candle or isinstance(payload, (dict, list))
        if is_candle and "order" in event:
            return False
        if isinstance(payload, (int, float)) and not isinstance(payload, bool):
            return "order" in event or "deal" in event or \
                event in ("s_authorization", "pending/create")
        if event == "instruments/list":
            return isinstance(payload, (list, dict))
        return True

    def _pop_placeholder_for(self, payload: Any) -> str:
        queue = getattr(self, "_temp_queue", None) or []
        stamps = getattr(self, "_temp_queue_at", None)
        now = time.monotonic()
        while queue and stamps and now - stamps[0] > 30:
            queue.pop(0)
            stamps.pop(0)
        if not queue:
            return ""
        if not self._placeholder_payload_matches(queue[0], payload):
            return ""
        frame = queue.pop(0)
        if stamps:
            stamps.pop(0)
        return frame

    async def _on_open(self) -> None:
        """Called when WebSocket connection is established."""
        logger.info("Websocket client connected.")
        self._closed = False
        # Fresh socket, fresh rx clock + no stale placeholder
        # identities from the previous connection. Previously
        # last_rx_ts kept the old socket's timestamp, so heartbeat
        # immediately recycled the brand-new socket as "silent".
        self.last_message_at = time.monotonic()
        self.last_rx_ts = self.last_message_at
        self._temp_queue = []
        self._temp_queue_at = []
        self.state.status = WebsocketStatus.CONNECTED
        self.state.websocket_error_reason = None
        # Nayi socket = nayi authorization.
        self.state.auth_status = (
            AuthStatus.AUTHENTICATING if self.state.SSID
            else AuthStatus.NOT_AUTHENTICATED)
        await self.event_registry.set_event("status_changed", self.state.status)

        # 1. Send authorization packet FIRST before any other command
        if self.state.SSID:
            try:
                await self.reauthorize()
            except Exception:
                self.state.auth_status = AuthStatus.FAILED
                logger.warning("authorization frame send failed")

        # 2. Heartbeat bound to *this* socket; cancel any previous
        # socket's heartbeat instead of leaking a second one.
        if self.heartbeat_task and not self.heartbeat_task.done():
            self.heartbeat_task.cancel()
        _client = self.websocket
        _raw_ws = getattr(_client, "_ws", None)
        _opened_at = time.monotonic()

        async def heartbeat() -> None:
            while self.state.status == WebsocketStatus.CONNECTED \
                    and self.websocket is _client \
                    and getattr(_client, "_ws", None) is _raw_ws:
                _ack_waiting = bool(getattr(
                    self, "_buy_ack_waiters", None))
                if not _ack_waiting:
                    try:
                        await _client.send('42["tick"]')
                    except Exception:
                        break
                _last_rx = max(
                    float(getattr(self, "last_rx_ts", 0) or 0),
                    _opened_at)
                if time.monotonic() - _last_rx > 15:
                    logger.warning(
                        "Main WS silent >15s; recycling before "
                        "next trade tap")
                    try:
                        _raw = getattr(_client, "_ws", _client)
                        await _raw.close()
                    except Exception:
                        pass
                    break
                await asyncio.sleep(random.uniform(4.4, 6.1))

        self.heartbeat_task = asyncio.create_task(heartbeat())

        # Auxiliary requests: one failing must not tear down the
        # connection / masquerade as an auth failure.
        for _frame in ('42["indicator/list"]', '42["drawing/load"]',
                       '42["pending/list"]',
                       '42["chart_notification/get"]',
                       '42["instruments/get"]'):
            try:
                await self.websocket.send(_frame)
            except Exception as exc:
                logger.warning("post-open request failed: %s",
                               _redact(exc))
                break

    async def _on_message(self, msg: bytes | str) -> None:
        """Called for every WebSocket message received."""
        # Stale-detection watchdog reads this timestamp.
        self.last_message_at = time.monotonic()
        self.last_rx_ts = self.last_message_at
        self._rx_frame_count = int(
            getattr(self, "_rx_frame_count", 0) or 0) + 1
        try:
            message: Any = None
            msg_str = msg.decode("utf-8", errors="ignore") if isinstance(msg, bytes) else str(msg)

            if self.state.auth_status != AuthStatus.AUTHENTICATED:
                # Never log the raw frame: it may carry credentials.
                logger.debug("WS received while not authenticated (%d bytes)",
                             len(msg_str))

            # Placeholder PEHLE queue ho: 451-["s_authorization",
            # {"_placeholder":...}] par purana substring check
            # foran return kar deta tha, phir binary attachment
            # agli purani placeholder ko consume kar ke ack/
            # history ki pehchan bigaad deta tha.
            if re.match(r"^\d+-\[", msg_str) and "_placeholder" in msg_str:
                self._queue_placeholder(msg_str)
                return

            # Auth by exact Socket.IO event name only. Substring
            # matching authenticated on any frame merely *mentioning*
            # s_authorization (signal text, error payload, ...).
            _auth_event = None
            _auth_payload = None
            _m = re.match(r'^42\["([^"]+)"', msg_str)
            if _m and _m.group(1) in ("s_authorization",
                                      "authorization/reject",
                                      "authorization"):
                _auth_event = _m.group(1)
                try:
                    _parsed = json.loads(msg_str[msg_str.find("["):])
                    _auth_payload = _parsed[1] if isinstance(
                        _parsed, list) and len(_parsed) > 1 else None
                except Exception:
                    _auth_payload = None
            _auth_failed = _auth_event == "authorization/reject" or (
                _auth_event in ("s_authorization", "authorization")
                and isinstance(_auth_payload, dict)
                and bool(_auth_payload.get("error")
                         or _auth_payload.get("reject")
                         or _auth_payload.get("status") in (
                             "error", "rejected", "failed", False)))
            if _auth_failed:
                logger.debug("Websocket authorization rejected")
                self.state.websocket_error_reason = "Websocket authorization rejected."
                self.state.auth_status = AuthStatus.FAILED
                # Every pending trade gets the reason, not just oldest.
                self._fire_all_buy_errors(
                    "Quotex rejected: authorization rejected")
                await self.event_registry.set_event("auth_changed", self.state.auth_status)
                return
            if _auth_event == "s_authorization":
                logger.debug("Websocket authorization succeeded")
                self.state.auth_status = AuthStatus.AUTHENTICATED
                self.state.status = WebsocketStatus.CONNECTED
                self.state.websocket_error_reason = None
                await self.event_registry.set_event("auth_changed", self.state.auth_status)
                await self.event_registry.set_event("status_changed", self.state.status)
                # Auth payload may also carry balance data.
                if isinstance(_auth_payload, dict) and (
                        _auth_payload.get("liveBalance")
                        or _auth_payload.get("demoBalance")):
                    await self._h_balance(_auth_payload)
                return

            # Detect Socket.IO prefix
            is_control = msg_str and msg_str[0].isdigit()

            # Clean JSON extraction
            try:
                # Find start of JSON (C-level str.find avoids Python per-char loop)
                b_idx = msg_str.find("[")
                c_idx = msg_str.find("{")
                if b_idx == -1:
                    start_idx = c_idx
                elif c_idx == -1:
                    start_idx = b_idx
                else:
                    start_idx = b_idx if b_idx < c_idx else c_idx

                if start_idx != -1:
                    clean_json = msg_str[start_idx:]
                    data_json = json.loads(clean_json)
                    message = data_json
                    data = (
                        data_json[0]
                        if (isinstance(data_json, list) and len(data_json) == 1)
                        else data_json
                    )
                    pass
                elif self._temp_queue:
                    # Scalar placeholder attachment (sirf order
                    # id) digit se shuru hoti hai; use Socket.IO
                    # control frame samajh kar gira diya jata tha.
                    message = json.loads(msg_str)
                    data = message
            except Exception as e:
                logger.debug("Failed to parse raw data payload: %s", _redact(e))

            _is_placeholder_payload = bool(
                self._temp_queue and message is not None
                and not (isinstance(message, list)
                         and message
                         and isinstance(message[0], str))
                and self._placeholder_payload_matches(
                    self._temp_queue[0], message))
            # Once a frame is handled as control/placeholder, section
            # 3 must not reprocess it: that double-processed a
            # placeholder ack and confirmed a second trade.
            _handled = False
            # 1. Handle Control Messages (Placeholders)
            if is_control and not _is_placeholder_payload:
                # Standard Event Processing — dispatch via table for O(1) lookup.
                if isinstance(message, list) and len(message) > 1 and isinstance(message[0], str):
                    event = message[0]
                    self._last_rx_event = event
                    data = message[1]
                    # Multi-event ack listener (2026-12-29):
                    # Quotex confirmation jis naam se bhi aaye
                    # — order/opened, orders/opened,
                    # buy_complete, active_orders — pending
                    # order se match ho kar ack milega. Pehle
                    # ye events sunay hi nahi jate thay, trade
                    # khul kar bhi "did not confirm" aata tha.
                    # s_orders/open Quotex ka asal confirmation
                    # naam hai — purani list me ye tha hi nahi,
                    # 42["s_orders/open",{...}] ack aa kar bhi
                    # kisi handler ko nahi milta tha aur trade
                    # "did not confirm" ban jati thi.
                    _ack_events = (
                        "s_orders/open",
                        "order/opened", "orders/opened",
                        "buy_complete", "buy_successful",
                        "order/open",
                        "orders/open", "active_orders",
                        "orders/active", "order",
                        "deals/open", "deal/opened",
                        "trades/open", "order/created",
                        "orders/created", "successopenOrder")
                    _err_events = (
                        "s_orders/reject",
                        "order/rejected", "orders/rejected",
                        "order/error", "orders/error",
                        "buy_error", "orders/reject",
                        "orders/open/reject")
                    _ev = event.lower()
                    _cancel_events = (
                        "orders/cancel", "s_orders/cancel",
                        "order/cancelled", "orders/cancelled",
                        "order/canceled", "sell_option",
                        "option/sell", "orders/sell")
                    if event in _cancel_events or (
                            "cancel" in _ev and "order" in _ev):
                        # Producer for sell_option (previously no
                        # event populated sold_options_respond, so it
                        # always timed out).
                        _result = data if isinstance(data, dict) else {
                            "status": "confirmed", "confirmed": True,
                            "result": data}
                        if "confirmed" not in _result:
                            _result = {**_result, "confirmed": True}
                        self.sold_options_respond = _result
                        self.slots.sold_option_confirm.set(_result)
                        _handled = True
                    elif event in ("history/load", "history/list/v2",
                                   "history/list"):
                        # Producer for get_history_line.
                        self.historical_candles = data
                        if isinstance(data, dict) and data.get("asset"):
                            self.candle_v2_data[data["asset"]] = data
                            self.slots.candle_v2(data["asset"]).set(data)
                        await self.event_registry.set_event(
                            "history_ready", data)
                        _handled = True
                    elif event in ("demo/refill", "balance/refill",
                                   "training_balance/edit"):
                        _result = data if isinstance(data, dict) else {
                            "result": data}
                        self._training_balance_pending_at = 0.0
                        self.training_balance_edit_request = _result
                        self.slots.training_balance_edit.set(_result)
                        _handled = True
                    elif event in ("pending/create", "pending/opened",
                                   "s_pending/create"):
                        _order = self._unwrap_ack_order(data)
                        _req = _order.get("requestId", _order.get(
                            "request_id")) if isinstance(_order, dict) else None
                        if _req is None or getattr(
                                self, "_pending_request_id", None) is None \
                                or str(_req) == str(self._pending_request_id):
                            self.pending_id = self._order_id_of(_order)
                            self.pending_successful = \
                                self.pending_id is not None
                            if self.pending_id is not None:
                                self.slots.pending_confirm.set(
                                    {"id": self.pending_id})
                        _handled = True
                    _is_ack_event = event in _ack_events or (
                        any(k in _ev for k in (
                            "order", "deal", "trade", "pending"))
                        and any(k in _ev for k in (
                            "open", "created", "complete",
                            "success", "active", "list")))
                    _is_err_event = event in _err_events or (
                        any(k in _ev for k in (
                            "order", "deal", "trade", "buy"))
                        and any(k in _ev for k in (
                            "reject", "error", "failed")))
                    if _handled:
                        pass
                    elif _is_ack_event and not _is_err_event:
                        _handled = True
                        _strict = event in (
                            "active_orders", "orders/active",
                            "deals/open", "trades/open") or \
                            "list" in _ev or "active" in _ev
                        _orders = data if isinstance(data, list) \
                            else [data]
                        _any_confirmed = False
                        for _order in _orders:
                            if isinstance(_order, dict):
                                _nested_list = next((
                                    _order[k] for k in (
                                        "deals", "orders", "trades",
                                        "data", "result", "items")
                                    if isinstance(
                                        _order.get(k), list)), None)
                                if _nested_list is not None:
                                    for _o in _nested_list:
                                        if self._fire_buy_confirm(
                                                _o, strict_match=True) \
                                                is not None:
                                            _any_confirmed = True
                                    continue
                            if isinstance(_order, dict):
                                for _nk in ("order", "deal",
                                            "data", "result"):
                                    if isinstance(
                                            _order.get(_nk), dict):
                                        _order = _order[_nk]
                                        break
                            if isinstance(_order, dict) and (
                                    _order.get("error")
                                    or _order.get("reason")) and \
                                    self._order_id_of(_order) is None:
                                self._fire_buy_error(
                                    _order.get("error")
                                    or _order.get("reason"),
                                    _order)
                            else:
                                if self._fire_buy_confirm(
                                        _order, strict_match=_strict) \
                                        is not None:
                                    _any_confirmed = True
                        if _any_confirmed:
                            await self.event_registry.set_event(
                                "buy_confirmed", data)
                    elif _is_err_event:
                        _handled = True
                        _reason = data
                        if isinstance(data, dict):
                            _reason = (data.get("error")
                                       or data.get("reason")
                                       or data.get("message")
                                       or "Order rejected by broker")
                        logger.warning(
                            "Broker rejected orders/open: %s",
                            _redact(_reason))
                        self._fire_buy_error(_reason, data)
                    else:
                        handler = self._control_handlers.get(event)
                        if handler is not None:
                            _handled = True
                            await handler(data)

            # 2. Handle Data Payloads (Placeholder fulfillment)
            elif message is not None and (
                    not is_control or _is_placeholder_payload):
                data = message[0] if isinstance(message, list) and len(message) == 1 else message
                self._temp_status = self._pop_placeholder_for(message)
                _ph_event = self._placeholder_event(self._temp_status)
                _handled = bool(self._temp_status)

                if _ph_event == "s_authorization" and not (
                        isinstance(data, dict) and (
                            data.get("error") or data.get("reject"))):
                    self.state.auth_status = AuthStatus.AUTHENTICATED
                    self.state.status = WebsocketStatus.CONNECTED
                    await self.event_registry.set_event(
                        "auth_changed", self.state.auth_status)
                    await self.event_registry.set_event(
                        "status_changed", self.state.status)
                    if isinstance(data, dict) and (
                            data.get("liveBalance")
                            or data.get("demoBalance")):
                        await self._h_balance(data)
                elif _ph_event in ("authorization/reject",
                                   "s_authorization"):
                    self.state.auth_status = AuthStatus.FAILED
                    self.state.websocket_error_reason = (
                        "Websocket authorization rejected.")
                    self._fire_all_buy_errors(
                        "Quotex rejected: authorization rejected")
                    await self.event_registry.set_event(
                        "auth_changed", self.state.auth_status)
                elif _ph_event == "instruments/list":
                    if isinstance(data, list):
                        self.instruments = data
                    elif isinstance(data, dict) and "list" in data:
                        self.instruments = data["list"]

                    if self.instruments:
                        await self.event_registry.set_event("instruments_ready", self.instruments)

                elif _ph_event in ("history/list/v2", "history/load",
                                   "history/list") or (
                        isinstance(data, dict)
                        and (data.get("candles") or data.get("data"))
                        # Order ack {"data": {...order...}} shape
                        # me aaye to history branch use candle
                        # samajh kar na kha jaye; placeholder ka
                        # asal event naam faisla karega.
                        and _ph_event not in (
                            "s_orders/open", "orders/open",
                            "orders/opened", "deals/open",
                            "trades/open", "pending/create",
                            "pending/opened", "s_deals/open",
                            "s_trades/open", "deals/opened",
                            "trades/opened", "order/opened",
                            "deal/opened", "pending/list",
                            "orders/list", "deals/list",
                            "trades/list")
                ):
                    # Producer for get_history_line (previously
                    # historical_candles was never populated).
                    if _ph_event in ("history/list/v2", "history/load",
                                     "history/list"):
                        self.historical_candles = data
                    if isinstance(data, dict) and data.get("asset"):
                        asset = data["asset"]
                        self.candle_v2_data[asset] = data
                        if data is not None:
                            self.slots.candle_v2(asset).set(data)
                        await self.event_registry.set_event(f"candles_ready_{asset}", data)
                        if data.get("index") is not None:
                            await self.event_registry.set_event(
                                f"candles_ready_{asset}_{data['index']}", data
                            )
                    elif isinstance(data, list):
                        # Fallback for old history format if needed
                        await self.event_registry.set_event("history_ready", data)

                elif _ph_event in ("orders/cancel", "s_orders/cancel",
                                   "order/cancelled", "orders/cancelled",
                                   "option/sell", "orders/sell"):
                    _result = data if isinstance(data, dict) else {
                        "status": "confirmed", "confirmed": True,
                        "result": data}
                    if "confirmed" not in _result:
                        _result = {**_result, "confirmed": True}
                    self.sold_options_respond = _result
                    self.slots.sold_option_confirm.set(_result)
                elif _ph_event in ("demo/refill", "balance/refill"):
                    _result = data if isinstance(data, dict) else {
                        "result": data}
                    self._training_balance_pending_at = 0.0
                    self.training_balance_edit_request = _result
                    self.slots.training_balance_edit.set(_result)
                elif _ph_event in (
                            "s_orders/open",
                            "s_orders/close",
                            "orders/open",
                            "orders/close",
                            "orders/opened",
                            "deals/open",
                            "trades/open",
                            "pending/create",
                            "pending/opened",
                            "s_deals/open", "s_trades/open",
                            "deals/opened", "trades/opened",
                            "order/opened", "deal/opened",
                            "pending/list", "orders/list",
                            "deals/list", "trades/list",
                        ):
                    logger.debug("Order event via placeholder: %s", _ph_event)

                    # Handle both single dict and list of dicts
                    orders_to_process = []
                    if isinstance(data, list):
                        orders_to_process = data
                    elif isinstance(data, dict):
                        _nested = next((data[k] for k in (
                            "deals", "orders", "trades", "data",
                            "result", "items")
                            if isinstance(data.get(k), list)), None)
                        orders_to_process = _nested \
                            if _nested is not None else [data]
                    elif data is not None:
                        # Scalar ack: sirf order id aaya hai.
                        orders_to_process = [data]

                    for order in orders_to_process:
                        order = self._unwrap_ack_order(order)
                        order_id = self._order_id_of(order)
                        if order_id and isinstance(order, dict):
                            try:
                                profit = float(order.get("profit") or 0)
                            except (TypeError, ValueError):
                                profit = 0.0
                            win = "win" if profit > 0 else \
                                "draw" if profit == 0 else "loss"
                            is_closed = (
                                    _ph_event.endswith(("close", "closed"))
                                    or str(order.get("status") or "").lower()
                                    in ("closed", "close")
                            )
                            game_state = 1 if is_closed else 0

                            logger.debug(
                                "Processing order %s: win=%s, state=%s, profit=%s",
                                order_id,
                                win,
                                game_state,
                                profit,
                            )
                            # Single canonical key: storing int+str
                            # double-counted and leaked one entry.
                            self.listinfodata.set(
                                win, game_state, str(order_id), profit)
                            if game_state == 1:
                                # Only fire an existing slot; creating
                                # one per closed deal leaks. check_win
                                # reads the cache above otherwise.
                                _slot = self.slots.peek_win_result(
                                    str(order_id))
                                if _slot is not None:
                                    _slot.set({"win": win,
                                               "profit": profit})

                    # Always set buy_confirmed if it was an open request
                    if _ph_event in (
                            "s_orders/open", "orders/open",
                            "orders/opened", "deals/open", "trades/open",
                            "pending/create", "pending/opened",
                            "s_deals/open", "s_trades/open",
                            "deals/opened", "trades/opened",
                            "order/opened", "deal/opened",
                            "pending/list", "orders/list",
                            "deals/list", "trades/list"):
                        first = orders_to_process[0] if orders_to_process else data
                        if _ph_event in ("pending/create",
                                         "pending/opened"):
                            _first = self._unwrap_ack_order(first)
                            _req = _first.get(
                                "requestId", _first.get("request_id")) \
                                if isinstance(_first, dict) else None
                            # Stale/colliding pending ack for another
                            # request must not confirm this one.
                            if _req is None or getattr(
                                    self, "_pending_request_id", None) \
                                    is None or str(_req) == str(
                                        self._pending_request_id):
                                if isinstance(_first, dict) and \
                                        _first.get("error"):
                                    self.pending_successful = False
                                    self.slots.pending_confirm.set(
                                        {"error": str(_first["error"])})
                                else:
                                    self.pending_id = \
                                        self._order_id_of(_first)
                                    self.pending_successful = \
                                        self.pending_id is not None
                                    if self.pending_id is not None:
                                        self.slots.pending_confirm.set(
                                            {"id": self.pending_id})
                                        await self.event_registry.set_event(
                                            "pending_confirmed", data)
                        else:
                            # List jawab me pehli row purani
                            # trade ho sakti hai; har row
                            # strict metadata match se check ho.
                            _confirmed = None
                            for _o in orders_to_process:
                                _confirmed = self._fire_buy_confirm(
                                    _o, strict_match=(
                                        len(orders_to_process) > 1
                                        or _ph_event.endswith("/list")))
                                if _confirmed is not None:
                                    break
                            if _confirmed is not None:
                                await self.event_registry.set_event("buy_confirmed", data)

                elif _ph_event in ("signals", "signal/list",
                                   "signals/list", "signal/update",
                                   "signal/new"):
                    self.signal_data = data
                    await self.event_registry.set_event("signals_ready", data)
                    if self._signal_listeners:
                        await self._dispatch_listeners(self._signal_listeners, data)

                self._temp_status = ""  # Clear after consuming data

            # 3. Handle Real-time and Profile Dicts (only frames not
            # already handled above — reprocessing double-confirmed).
            if _handled:
                pass
            elif isinstance(message, dict):
                if message.get("liveBalance") or message.get("demoBalance"):
                    await self._h_balance(message)
                elif message.get("deals"):
                    # Deals update: khuli deal pending order ka
                    # ack hai (metadata match lazmi, purani
                    # trade naya ack nahi banegi); band deal
                    # result hai.
                    for order in message["deals"]:
                        order_id = self._order_id_of(order)
                        if order_id:
                            _status = str(order.get("status")
                                          or "").lower()
                            _is_open = _status in (
                                "open", "opened", "active") or (
                                order.get("game_state") == 0
                                and not order.get("closeTime")
                                and not order.get("close_time"))
                            if _is_open:
                                self._fire_buy_confirm(
                                    order, strict_match=True)
                                continue
                            try:
                                profit = float(order.get("profit") or 0)
                            except (TypeError, ValueError):
                                profit = 0.0
                            win = "win" if profit > 0 else \
                                "draw" if profit == 0 else "loss"
                            self.listinfodata.set(win, 1, str(order_id), profit)
                            _slot = self.slots.peek_win_result(str(order_id))
                            if _slot is not None:
                                _slot.set({"win": win, "profit": profit})
                    await self.event_registry.set_event("history_ready", message)
                elif self._order_id_of(message) is not None and (
                        "asset" in message or "amount" in message
                        or "ticket" in message):
                    # Potential order confirmation (real order id
                    # only; requestId alone never confirms).
                    if self._fire_buy_confirm(message) is not None:
                        await self.event_registry.set_event(
                            "buy_confirmed", message)

            elif isinstance(message, list) and len(message) > 1 and message[0] == "order":
                # Explicit order event
                data = message[1] if isinstance(message[1], dict) else {}
                order_id = self._fire_buy_confirm(data)

                if "profit" in data and "status" in data and order_id is not None:
                    try:
                        profit = float(data.get("profit") or 0)
                    except (TypeError, ValueError):
                        profit = 0.0
                    win = "win" if profit > 0 else \
                        "draw" if profit == 0 else "loss"
                    game_state = 1 if data.get("status") == "closed" else 0
                    self.listinfodata.set(win, game_state, str(order_id), profit)
                    if game_state == 1:
                        _slot = self.slots.peek_win_result(str(order_id))
                        if _slot is not None:
                            _slot.set({"win": win, "profit": profit})

                await self.event_registry.set_event("buy_confirmed", data)
                await self.event_registry.set_event(f"order_closed_{order_id}", data)

            elif isinstance(message, list) and len(message) > 0 and isinstance(message[0], list):
                for item in message:
                    if (
                        isinstance(item, list)
                        and len(item) in (3, 4)
                        and isinstance(item[0], str)
                        and isinstance(item[1], (int, float))
                        and not isinstance(item[1], bool)
                        and isinstance(item[2], (int, float))
                        and not isinstance(item[2], bool)
                    ):
                        await self._emit_tick(item[0], float(item[1]), float(item[2]), item)

        except Exception as e:
            logger.error("Error in _on_message: %s", _redact(e))

    def _on_error(self, error: Exception | str) -> None:
        """
        Handles WebSocket errors.

        Args:
            error (Exception): The error that occurred.
        """
        logger.error("WebSocket error: %s", _redact(error))
        self.state.websocket_error_reason = _redact(error)
        # Pending acks cannot arrive on a dead socket; fail them all
        # as outcome-unknown instead of hanging to timeout.
        self._fire_all_buy_errors(
            "Main WS error; order outcome unknown")
        self._temp_queue = []
        self._temp_queue_at = []
        self.state.status = WebsocketStatus.ERROR
        if self.state.auth_status != AuthStatus.FAILED:
            self.state.auth_status = AuthStatus.NOT_AUTHENTICATED
        try:
            loop = asyncio.get_running_loop()
            if loop.is_running():
                loop.create_task(self.event_registry.set_event("status_changed", self.state.status))
        except RuntimeError:
            pass

    def _on_close(self, code: int, msg: str) -> None:
        """
        Handles WebSocket connection closure.

        Args:
            code (int): The closure code.
            msg (str): The closure message.
        """
        logger.info("Websocket connection closed.")
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
            self.heartbeat_task = None
        self._fire_all_buy_errors(
            "Main WS closed; order outcome unknown")
        self._temp_queue = []
        self._temp_queue_at = []

        self.state.status = WebsocketStatus.DISCONNECTED
        # Band socket ki authorization agli socket par nahi
        # chalegi; reconnect par _on_open dobara authorize
        # karega aur trade tab tak dispatch nahi hogi.
        if self.state.auth_status != AuthStatus.FAILED:
            self.state.auth_status = AuthStatus.NOT_AUTHENTICATED
        try:
            loop = asyncio.get_running_loop()
            if loop.is_running():
                loop.create_task(self.event_registry.set_event("status_changed", self.state.status))
        except RuntimeError:
            pass

    @property
    def websocket(self) -> Any:
        """
        Returns the active WebSocket instance.

        Returns:
            websockets.WebSocketClientProtocol: The active WebSocket
                connection or None.
        """
        return self.websocket_client.wss if self.websocket_client else None

    async def get_instruments(self) -> None:
        """Sends a request to the WebSocket to retrieve the list of
        available instruments. Raises ConnectionError if disconnected
        instead of silently dropping the request."""
        await self.send_websocket_request('42["instruments/get"]')

    async def authenticate(self) -> tuple[bool, str]:
        """
        Authenticates the user using the provided credentials.

        Performs HTTP login, retrieves cookies and SSID token,
        and updates the browser session.

        Returns:
            tuple[bool, str]: (Success status, Error message or "Success").
        """
        login_obj = self.login
        status, msg = await login_obj(self.username, self.password, self.user_data_dir)
        if status:
            self.browser = login_obj  # Share the active SSL context & cookies
            self.state.SSID = self.session_data.get("token")
            self.is_logged = True
            # Sync session to browser client
            if "cookies" in self.session_data and self.session_data["cookies"]:
                cookie_str = self.session_data["cookies"]
                for item in cookie_str.split("; "):
                    if "=" in item:
                        k, v = item.split("=", 1)
                        self.browser._client.cookies.set(k, v, domain=self.host)

            self.browser.headers.update(
                {
                    "User-Agent": self.session_data.get("user_agent", ""),
                    "Referer": f"{self.https_url}/{self.lang}/trade",
                }
            )
        else:
            await login_obj.close()
        return status, msg

    async def send_http_request_v1(self, method: str, url: str, **kwargs: Any) -> Any:
        """Sends an HTTP request using the internal browser client (v1)."""
        # Browser.send_request uses self._client.request internally
        return await self.browser.send_request(method, url, **kwargs)

    async def send_http_request_v2(self, method: str, url: str, **kwargs: Any) -> Any:
        """Sends an HTTP request using the internal browser client (v2)."""
        return await self.browser.send_request(method, url, **kwargs)

    async def send_websocket_request(
            self, data: str, priority: bool = False) -> None:
        """
        Sends a raw string request to the WebSocket.
        Uses a lock to ensure thread-safe sending.

        Args:
            data (str): The raw Socket.IO string to send.
            priority: trade dispatch (orders/open). Chart/feed
                ka frame send-lock par atka ho to trade us ke
                peeche bilkul nahi khadi hogi — lock sirf 5ms
                tak try hota hai, phir seedha send (pehle 250ms
                hadd thi, OPENING/Sending hang ki ek jad).
                Socket band ho to ConnectionError foran aayega —
                frame khamoshi se gir kar trade "kabhi open
                nahi hui" nahi banegi (Samran 2026-12-29).
                Priority jumps the API queue, but the WS client
                serializes actual socket writes, so frames can
                never interleave on the wire.
        """
        if priority:
            _connected, _authorized, _rx = \
                self.trade_socket_state()
            if not self.websocket or (
                    getattr(self, "websocket_client", None)
                    is not None and not _connected):
                raise ConnectionError("Main WS not connected")
            _t0 = time.monotonic()
            _acquired = False
            if not self._ws_send_lock.locked():
                try:
                    await asyncio.wait_for(
                        self._ws_send_lock.acquire(), timeout=0.005)
                    _acquired = True
                except asyncio.TimeoutError:
                    _acquired = False
            _lock_ms = (time.monotonic() - _t0) * 1000.0
            try:
                # Strict send: band/mara socket frame khamoshi
                # se nahi niglega — ConnectionError foran,
                # caller saaf wajah dikhayega, ack timeout
                # wala jhoota intezar nahi hoga.
                _strict = getattr(self.websocket, "send_strict",
                                  None)
                if callable(_strict):
                    await _strict(data)
                else:
                    await self.websocket.send(data)
            finally:
                if _acquired:
                    self._ws_send_lock.release()
            self._last_trade_send_timing = {
                "lock_wait_ms": _lock_ms,
                "ws_send_ms": (time.monotonic() - _t0) * 1000.0,
            }
            return
        # Non-priority frames also fail loudly when disconnected:
        # silently dropping subscriptions/settings left local state
        # claiming streams that never existed on the broker.
        if not self.websocket:
            raise ConnectionError("Main WS not connected")
        _connected, _authorized, _rx = self.trade_socket_state()
        if getattr(self, "websocket_client", None) is not None \
                and not _connected:
            raise ConnectionError("Main WS not connected")
        async with self._ws_send_lock:
            await self.websocket.send(data)

    async def check_connect(self) -> bool:
        """Checks if the WebSocket is currently connected."""
        return self.state.status == WebsocketStatus.CONNECTED

    async def settings_apply(
            self,
            asset: str,
            period: int,
            is_fast_option: bool = False,
            end_time: int | None = None,
            deal=5,
            percent_mode=False,
            percent_deal=1,
    ) -> None:
        """Apply asset and time settings before placing an order."""
        payload = {
            "chartId": "graph",
            "settings": {
                "chartId": "graph",
                "chartType": 2,
                "currentExpirationTime": int(time.time()) if not is_fast_option else end_time,
                "isFastOption": is_fast_option,
                "isFastAmountOption": percent_mode,
                "isIndicatorsMinimized": False,
                "isIndicatorsShowing": True,
                "isShortBetElement": False,
                "chartPeriod": 4,
                "currentAsset": {"symbol": asset},
                "dealValue": deal,
                "dealPercentValue": percent_deal,
                "isVisible": True,
                "timePeriod": period,
                "gridOpacity": 8,
                "isAutoScrolling": 1,
                "isOneClickTrade": True,
                "upColor": "#0FAF59",
                "downColor": "#FF6251",
            },
        }
        if end_time:
            payload["endTime"] = end_time

        data = f'42["settings/apply", {json.dumps_str(payload)}]'
        await self.send_websocket_request(data)

    async def subscribe_realtime_candle(self, asset: str, period: int) -> None:
        """Subscribes to real-time price updates for a specific asset
        and period."""
        payload = {"asset": asset, "period": period}
        data = f'42["instruments/update", {json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
        self._track_subscription("candle", asset, period)

    async def chart_notification(self, asset: str) -> None:
        """Requests chart notifications for a specific asset."""
        payload = {"asset": asset, "version": "1.0.0"}
        payload_json = json.dumps_str(payload)
        data = f'42["chart_notification/get", {payload_json}]'
        await self.send_websocket_request(data)

    async def follow_candle(self, asset: str) -> None:
        """Starts following the depth of market for a specific asset."""
        data = f'42["depth/follow", {json.dumps_str(asset)}]'
        await self.send_websocket_request(data)

    async def unfollow_candle(self, asset: str) -> None:
        """Stops following the depth of the market for a specific asset."""
        data = f'42["depth/unfollow", {json.dumps_str(asset)}]'
        await self.send_websocket_request(data)

    async def signals_subscribe(self) -> None:
        """Subscribes to real-time trading signals from the platform."""
        await self.send_websocket_request('42["signal/subscribe"]')
        self._track_subscription("signals", "__global__")

    async def change_account(self, account_type: AccountType, tournament_id: int = 0) -> None:
        """
        Change active trading account.

        Args:
            account_type:
                REAL or DEMO account.

            tournament_id:
                Tournament/training id.
                Default 0 disables tournament mode.
        """

        payload = {"demo": int(account_type), "tournamentId": tournament_id}
        data = f'42["account/change",{json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
        # State only after the frame actually went out; previously a
        # failed send still flipped local account mode, so later
        # orders carried the wrong isDemo.
        self.account_type = account_type
        self.tournament_id = tournament_id

    async def edit_training_balance(self, amount: float | int) -> None:
        """Refills the demo account balance.

        Confirmation is produced by the demo/refill event or the
        next balance update (see _h_balance), populating
        training_balance_edit_request / slots.training_balance_edit.
        """
        data = f'42["demo/refill",{json.dumps_str(amount)}]'
        self._training_balance_pending_at = time.monotonic()
        try:
            await self.send_websocket_request(data)
        except Exception:
            self._training_balance_pending_at = 0.0
            raise

    async def change_time_offset(self, time_offset: int) -> dict[str, Any]:
        """Changes the account time offset."""
        return await self.settings.set_time_offset(time_offset)

    async def unsubscribe_realtime_candle(self, asset: str) -> None:
        """Unsubscribes from real-time price updates for a specific asset."""
        payload = {"asset": asset}
        data = f'42["instruments/unsubscribe", {json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
        for _key in [k for k in list(self._subscriptions)
                     if k.startswith(f"candle:{asset}:")
                     or k.startswith(f"realtime_price:{asset}:")]:
            self._subscriptions.pop(_key, None)

    async def subscribe_Traders_mood(self, asset: str, instrument: str) -> None:
        """Subscribes to traders' mood/sentiment for a specific asset."""
        payload = {"asset": asset, "instrument": instrument}
        data = f'42["sentiment/subscribe", {json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
        self._track_subscription("mood", asset, instrument=instrument)

    async def subscribe_all_size(self, asset: str) -> None:
        """Subscribes to all candle sizes for a specific asset."""
        payload = {"asset": asset}
        data = f'42["history/subscribe_all", {json.dumps_str(payload)}]'
        await self.send_websocket_request(data)
        self._track_subscription("candle_all_size", asset)

    async def get_history_line(self, asset: str, index: int, time_from: float, offset: int) -> None:
        """Requests historical price line data.

        The history/load response (control or placeholder) populates
        historical_candles in _on_message. The sentinel is cleared
        before sending so stale data cannot satisfy the wait, and
        restored if the send fails.
        """
        payload = {"asset": asset, "index": index, "time": time_from, "offset": offset}
        data = f'42["history/load", {json.dumps_str(payload)}]'
        _previous = self.historical_candles
        self.historical_candles = None
        try:
            await self.send_websocket_request(data)
        except Exception:
            self.historical_candles = _previous
            raise

    async def open_pending(
            self, amount: float | int, asset: str, direction: str, duration: int, open_time: int
    ) -> int:
        """Places a pending order; returns its unique requestId.

        requestId was whole seconds, so two pending orders in the
        same second collided and acks could not be told apart.
        """
        _now_ms = int(time.time() * 1000)
        _last = int(getattr(self, "_last_request_id", 0) or 0)
        request_id = max(_now_ms, _last + 1)
        self._last_request_id = request_id
        payload = {
            "asset": asset,
            "amount": amount,
            "action": direction,
            "time": duration,
            "openTime": open_time,
            "isDemo": int(self.account_type) if self.account_type is not None else AccountType.DEMO,
            "tournamentId": self.tournament_id,
            "requestId": request_id,
        }
        data = f'42["pending/create", {json.dumps_str(payload)}]'
        self._pending_request_id = request_id
        try:
            await self.send_websocket_request(data)
        except Exception:
            if self._pending_request_id == request_id:
                self._pending_request_id = None
            raise
        return request_id

    async def instruments_follow(
            self, amount: float | int, asset: str, direction: str, duration: int, open_time: int
    ) -> bool:
        """Legacy no-op.

        This used to alias open_pending, so the trading layer's
        post-confirmation call placed a *second* pending order.
        There is no known distinct follow frame, so do nothing
        rather than duplicate a trade.
        """
        logger.debug("instruments_follow is a no-op (was duplicate "
                     "pending/create)")
        return False

    async def start_websocket(self) -> tuple[bool, str]:
        """
        Initializes and starts the WebSocket connection.
        Attempts to authenticate if no SSID is present.

        Returns success only once the socket is *authenticated*;
        previously CONNECTED (set before authorization) was reported
        as success even when auth then failed, and the reconnecting
        client was left as a zombie. Concurrent calls are serialized
        and an already-authenticated connection is reused.
        """
        lock = getattr(self, "_connect_lock", None)
        if lock is None:
            lock = self._connect_lock = asyncio.Lock()
        async with lock:
            connected, authorized, _rx = self.trade_socket_state()
            if connected and authorized and self._websocket_task \
                    and not self._websocket_task.done():
                return True, "Connected"
            # Replace any previous client/task instead of leaking a
            # zombie socket fighting over shared state.
            if self.websocket_client is not None:
                try:
                    await self.websocket_client.close()
                except Exception:
                    pass
            if self._websocket_task and not self._websocket_task.done():
                self._websocket_task.cancel()
                try:
                    await self._websocket_task
                except (asyncio.CancelledError, Exception):
                    pass
            self._websocket_task = None
            self._closed = False
            self.state.status = WebsocketStatus.CONNECTING
            self.state.auth_status = AuthStatus.NOT_AUTHENTICATED
            self.state.websocket_error_reason = None
            await self.event_registry.set_event(
                "status_changed", self.state.status)
            if not self.state.SSID:
                auth_ok, auth_reason = await self.authenticate()
                if not auth_ok or not self.state.SSID:
                    self.state.status = WebsocketStatus.ERROR
                    self.state.auth_status = AuthStatus.FAILED
                    self.state.websocket_error_reason = auth_reason or "Authentication failed"
                    return False, auth_reason or "Authentication failed"

            self.websocket_client = WebsocketClient(
                self, reconnect_policy=self.reconnect_policy)
            raw_ua = (self.session_data.get("user_agent") or "").strip()
            ua = (
                raw_ua
                if (raw_ua and raw_ua != "Quotex/1.0" and "Chrome/150.0.0.0" not in raw_ua)
                else self.stealth_profile.user_agent
            )
            extra_headers = {
                "User-Agent": ua,
                "Origin": self.https_url,
                "Referer": f"{self.https_url}/{self.lang}/trade",
                "Cookie": self.session_data.get("cookies", ""),
                "Accept-Language": self.stealth_profile.accept_language,
                "Cache-Control": "no-cache",
                "Pragma": "no-cache",
            }
            ssl_ctx = self.browser._ssl_context \
                if self.wss_url.startswith("wss://") else None
            self._websocket_task = asyncio.create_task(
                self.websocket_client.run_forever(
                    url=self.wss_url,
                    extra_headers=extra_headers,
                    ssl=ssl_ctx,
                )
            )
            for _ in range(100):  # ~10 s
                if self.state.auth_status == AuthStatus.AUTHENTICATED:
                    return True, "Connected"
                if self.state.auth_status == AuthStatus.FAILED or \
                        self.state.status == WebsocketStatus.ERROR:
                    reason = self.state.websocket_error_reason or \
                        "Websocket connection rejected."
                    await self._stop_websocket_client()
                    return False, reason
                if self._websocket_task.done():
                    await self._stop_websocket_client()
                    return False, self.state.websocket_error_reason or \
                        "Websocket connection failed"
                await asyncio.sleep(0.1)
            await self._stop_websocket_client()
            return False, "Timeout waiting for websocket authorization"

    async def _stop_websocket_client(self) -> None:
        """Stop client + task so no zombie reconnect loop survives."""
        client, self.websocket_client = self.websocket_client, None
        if client is not None:
            try:
                await client.close()
            except Exception:
                pass
        task, self._websocket_task = self._websocket_task, None
        if task is not None and not task.done() and \
                task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def send_ssid(self) -> bool:
        """Sends the SSID token to the WebSocket to authorize the
        connection. Returns False (never logs the token) on failure."""
        if not self.state.SSID:
            return False
        try:
            await self.ssid(self.state.SSID)
        except Exception:
            logger.warning("send_ssid failed")
            return False
        return True

    async def connect(self, is_demo: bool) -> tuple[bool, str]:
        """
        Connects to the Quotex platform.

        Args:
            is_demo (bool): True to connect to a DEMO account, False for REAL.

        Returns:
            tuple[bool, str]: (Connection success, Status message).
        """
        self.account_type = AccountType.DEMO if is_demo else AccountType.REAL
        return await self.start_websocket()

    async def close(self) -> bool:
        """Closes the WebSocket connection and the HTTP client session.

        Stops auto-reconnect (including a backoff sleep in progress),
        cancels heartbeat/background tasks and fails pending ack
        waiters as outcome-unknown. Idempotent.
        """
        self._closed = True
        self._fire_all_buy_errors(
            "Main WS closed; order outcome unknown")
        for task in list(getattr(self, "_background_tasks", ()) or ()):
            if not task.done():
                task.cancel()
        if self.heartbeat_task and not self.heartbeat_task.done():
            self.heartbeat_task.cancel()
        self.heartbeat_task = None
        await self._stop_websocket_client()
        self._on_close(1000, "Graceful closure")
        if self.browser:
            try:
                await self.browser.close()
            except Exception:
                pass
        return True

    @property
    def logout(self) -> Logout:
        """Returns the Logout action handler."""
        return Logout(self)

    @property
    def login(self) -> Login:
        """Returns the Login action handler."""
        return Login(self)

    @property
    def ssid(self) -> Ssid:
        """Returns the SSID authorization handler."""
        return Ssid(self)

    @property
    def buy(self) -> Buy:
        """Returns the Buy order handler."""
        return Buy(self)

    @property
    def sell_option(self) -> SellOption:
        """Returns the Sell Option handler."""
        return SellOption(self)

    @property
    def get_candles(self) -> GetCandles:
        """Returns the Candles retrieval handler."""
        return GetCandles(self)

    @property
    def get_history(self) -> GetHistory:
        """Returns the Trade History retrieval handler."""
        return GetHistory(self)

    async def get_profile(self) -> Profile:
        """
        Retrieves and parses the user profile data.

        Updates the internal profile object with nickname, balances,
        country, and timezone.

        Returns:
            Profile: The updated profile object.
        """
        user_settings = await self.settings.get_settings()
        d = user_settings.get("data", {})
        self.profile.nick_name = d.get("nickname")
        self.profile.profile_id = d.get("id")
        self.profile.demo_balance = float(d.get("demoBalance", 0))
        self.profile.live_balance = float(d.get("liveBalance", 0))
        self.profile.currency_code = d.get("currencyCode")
        self.profile.currency_symbol = d.get("currencySymbol")
        self.profile.country_name = d.get("countryName")
        self.profile.offset = d.get("timeOffset")
        return self.profile

    async def get_trader_history(self, account_type: int, page: int) -> dict[str, Any]:
        """
        Retrieves the trade history for a specific account and page.

        Args:
            account_type (int): AccountType.REAL or AccountType.DEMO.
            page (int): Page number to retrieve.

        Returns:
            dict: The trade history data.
        """
        history = await self.get_history(account_type, page)
        return history.get("data", {})
