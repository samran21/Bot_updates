import asyncio
import logging
import time

from pyquotex.expiration import get_expiration_time_quotex
from pyquotex.utils import json_utils as json
from pyquotex.ws.channels.base import Base

logger = logging.getLogger(__name__)


class Buy(Base):
    """Class for Quotex buy websocket channel."""

    name = "buy"

    async def _sync_settings_after_entry(
            self, asset, expiration, is_fast_option, expiration_time
    ) -> None:
        """Chart settings sync entry ke BAAD (Samran 2026-12-29).

        Bot chart par candle start point par tap hota tha lekin
        Quotex par entry thora upar/neeche lagti thi — orders/open
        se pehle settings/apply (chart setting, bara payload) aur
        tick frame await ho kar send-lock ki bari me khade hote
        thay, entry broker tak der se pohanchti thi aur price
        tab tak hil chuki hoti thi. Main account ka kaam sirf
        trade open hai, chart feed accounts se chalta hai, is
        liye ye sync ab entry ke baad peeche chalta hai: broker
        session ki settings waisi hi sync rehti hain, lekin
        orders/open pehla frame hai aur entry point tap wale
        lamhe ke sab se qareeb rehta hai. Sync fail ho to trade
        par asar nahi (order ja chuka hai), sirf log.
        Ack window (4.0s + reconcile) ke doran bhi sync frame
        nahi jayega: settings/tick jawab placeholder queue me
        orders/open ack se takra sakta tha. Koi ack waiter
        baqi ho to sync us ke khatam honay tak rukega.
        """
        try:
            await asyncio.sleep(6.0)
            for _ in range(30):
                if not getattr(self.api, "_buy_ack_waiters", None):
                    break
                await asyncio.sleep(1.0)
            if getattr(self.api, "_buy_ack_waiters", None):
                return
            await self.api.settings_apply(
                asset,
                expiration,
                is_fast_option=is_fast_option,
                end_time=expiration_time,
            )
            await self.send_websocket_request('42["tick"]')
        except Exception:
            logger.debug("settings sync after entry failed",
                         exc_info=True)

    async def __call__(
            self,
            price: float | int,
            asset: str,
            direction: str,
            duration: int,
            request_id: int,
            is_fast_option: bool,
            time_mode: str,
    ) -> None:
        direction = str(direction or "").strip().lower()
        if not asset or direction not in ("call", "put"):
            raise ValueError("asset and direction ('call'/'put') are required")
        try:
            if float(price) <= 0 or int(duration) <= 0:
                raise ValueError("amount and duration must be positive")
        except (TypeError, ValueError) as exc:
            raise ValueError("amount and duration must be positive") from exc
        option_type = 3 if is_fast_option else 1

        # Expiry broker clock se (Samran 2026-12-29): device
        # clock aage/peeche ho to expiry galat bucket me ja kar
        # Quotex khamoshi se reject kar sakta tha. Tick par
        # record hua broker offset taaza ho to wahi lagega,
        # warna device clock (purana offset galat expiry dega).
        _now = time.time()
        _offset = getattr(self.api, "_broker_time_offset", None)
        _offset_at = getattr(self.api, "_broker_offset_at", 0) or 0
        if _offset is not None and time.monotonic() - _offset_at < 600:
            _broker_now = _now + float(_offset)
        else:
            _broker_now = _now
        expiration_time = get_expiration_time_quotex(int(_broker_now), duration)
        # Expiry kabhi past/na-qabil-e-qubool na ho: broker now
        # se aage ki agli minute boundary tak barha do.
        while expiration_time <= _broker_now + 5:
            expiration_time += 60
        # Compiled manual handler candle-boundary expiry
        # api._stratex_expiry_ts par set karta hai. Overlay
        # Buy use parhta hi nahi tha, to payload ki expiry
        # handler ki expected expiry se alag ja sakti thi
        # (khaas kar candle ke aakhri hisse me) aur broker
        # ack diye baghair order gira sakta tha. Taaza,
        # maqool override exact wahi lagega; ek dafa istemal
        # ke baad saaf, purana override agli trade par nahi.
        _override = getattr(self.api, "_stratex_expiry_ts", None)
        try:
            self.api._stratex_expiry_ts = None
        except Exception:
            pass
        try:
            _override_i = int(float(_override)) \
                if _override is not None else 0
        except (TypeError, ValueError):
            _override_i = 0
        if _broker_now + 5 < _override_i <= \
                _broker_now + max(180, int(duration or 60) + 120):
            expiration_time = _override_i
        expiration = expiration_time

        """if asset.endswith("_otc") and not is_fast_option:
            option_type = 100
            expiration = duration"""

        # Modo TIMER: funciona para OTC e não-OTC
        if time_mode == "TIMER" and not is_fast_option:
            option_type = 100
            expiration = duration

        if option_type == 1 and duration < 60:
            print(
                f"{duration}s duration is not allowed for this type of "
                "operation, except for OTC assets. 60 seconds will be added "
                "to meet Quotex requirements."
            )

        payload = {
            "asset": asset,
            "amount": price,
            "time": expiration,
            "action": direction,
            "isDemo": int(self.api.account_type)
            if self.api.account_type is not None else 1,
            "tournamentId": self.api.tournament_id,
            "requestId": request_id,
            "optionType": option_type,
        }

        # orders/open PEHLA frame hai: is se pehle koi settings/
        # tick/check frame nahi, taake tap wala entry point
        # Quotex par usi lamhe lage, price hilne ke baad nahi.
        data = f'42["orders/open",{json.dumps_str(payload)}]'
        # Asal payload log (credential nahi hai): broker
        # reject kare to asset/isDemo/time ki asal qeemat
        # log se sabit ho, andaza na lagana pade.
        logger.info("orders/open payload asset=%s amount=%s "
                    "action=%s isDemo=%s time=%s requestId=%s "
                    "optionType=%s", payload["asset"],
                    payload["amount"], payload["action"],
                    payload["isDemo"], payload["time"],
                    payload["requestId"], payload["optionType"])
        # Priority send: chart/feed ka koi frame send-lock par
        # atka ho to trade us ke peeche khadi nahi hogi, aur
        # socket band ho to frame khamoshi se nahi girega.
        # NEVER resend on TypeError: the first attempt may already
        # have transmitted orders/open before raising, and a fallback
        # resend would open a duplicate trade. Base decides whether
        # priority is supported *before* the single send.
        await self.send_websocket_request(data, priority=True)

        # Settings sync peeche, entry/ack ko roke baghair. Keep a
        # strong reference so the task cannot be GC'd / leak silently.
        task = asyncio.ensure_future(self._sync_settings_after_entry(
            asset, expiration, is_fast_option, expiration_time))
        tasks = getattr(self.api, "_background_tasks", None)
        if tasks is None:
            try:
                tasks = self.api._background_tasks = set()
            except Exception:
                tasks = None
        if tasks is not None:
            tasks.add(task)
            task.add_done_callback(tasks.discard)
