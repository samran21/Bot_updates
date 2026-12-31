"""Account-related methods extracted from Quotex.

This mixin is composed into Quotex via multiple inheritance. It uses
self.api, self.session_data, self.account_is_demo, etc. — all set up in
Quotex.__init__ inside pyquotex/stable_api.py.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import time
from datetime import datetime
from typing import Any

from pyquotex import expiration
from pyquotex._api._constants import DEFAULT_TIMEOUT
from pyquotex.api import QuotexAPI
from pyquotex.config import update_session
from pyquotex.exceptions import QuotexTimeoutError
from pyquotex.utils.account_type import AccountType
from pyquotex.utils.services import truncate

logger = logging.getLogger(__name__)


class AccountMixin:
    """Methods related to account state, profile, balance, and session."""

    async def connect(self) -> tuple[bool, str]:
        """Establishes a connection to the Quotex API."""
        if self.api and await self.check_connect():
            return True, "Already connected"
        self.api = QuotexAPI(
            self.host,
            self.email,
            self.password,
            self.lang,
            resource_path=self.resource_path,
            user_data_dir=self.user_data_dir,
            proxies=self.proxies,
            on_otp_callback=self.on_otp_callback,
            reconnect_policy=getattr(self, "reconnect_policy", None),
            wss_url_override=getattr(self, "wss_url_override", None),
            profile_rotation=getattr(self, "profile_rotation", 0),
        )

        self.api.trace_ws = self.debug_ws_enable
        self.api.session_data = self.session_data
        self.api.current_asset = self.asset_default
        self.api.current_period = self.period_default
        self.api.state.SSID = self.session_data.get("token")

        session_only = os.environ.get("PYQUOTEX_SESSION_ONLY", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }

        if not self.session_data.get("token"):
            if session_only:
                return (
                    False,
                    "Session-only mode enabled and no SSID token found. Seed session first.",
                )
            check, reason = await self.api.authenticate()
            if not check:
                return check, reason

        check, reason = await self.api.connect(self.account_is_demo == AccountType.DEMO)
        if not check:
            from pyquotex.global_value import AuthStatus
            from pyquotex.network import login_guard

            state_reason = str(getattr(self.api.state, "websocket_error_reason", "") or "").strip()
            full_reason = str(reason or state_reason or "Websocket connection failed.").strip()
            if state_reason and state_reason.lower() not in full_reason.lower():
                full_reason = f"{full_reason} ({state_reason})"

            had_cached_token = bool(self.session_data.get("token"))
            rate_limited = login_guard.is_rate_limit_or_block(full_reason)
            auth_rejected = (
                self.api.state.auth_status == AuthStatus.FAILED
                and not rate_limited
            ) or login_guard.is_dead_session(full_reason)

            # Only clear the saved token when the broker actually rejected
            # authorization — NEVER on timeout, network drop, or 429/block.
            if auth_rejected and not rate_limited and had_cached_token:
                if "authorization rejected" not in full_reason.lower():
                    full_reason = f"{full_reason} authorization rejected".strip()
                self.session_data["token"] = None
                try:
                    update_session(self.email, self.session_data)
                except Exception:
                    pass
                logger.warning("Websocket authorization rejected cached session; token cleared.")
            else:
                logger.warning("Websocket connect failed (token preserved): %s", full_reason)

            try:
                await self.api.close()
            except Exception:
                pass

            if rate_limited:
                login_guard.record_rate_limit(full_reason, host=self.host)
                return False, full_reason

            if (
                auth_rejected
                and had_cached_token
                and not session_only
                and not getattr(self, "no_inline_reauth", False)
            ):
                # Check shared cooldown before hitting /sign-in/.
                wait = login_guard.remaining_cooldown()
                if wait > 0:
                    when = login_guard.format_wait(wait)
                    return (
                        False,
                        f"rate_limited: Session expired and sign-in is paused — retry in {when} "
                        f"(retry after {int(math.ceil(wait))}s).",
                    )
                # Cached SSID genuinely rejected — retry once with fresh login
                auth_ok, auth_reason = await self.api.authenticate()
                if not auth_ok:
                    return False, auth_reason
                check, reason = await self.api.connect(self.account_is_demo == AccountType.DEMO)
                if check:
                    return check, reason
                return False, reason or "Websocket connection failed."

            return False, full_reason

        return check, reason

    async def reconnect(self) -> None:
        """Attempts to re-authenticate and refresh the session."""
        if self.api:
            await self.api.authenticate()

    def set_account_mode(self, balance_mode: str = "PRACTICE") -> None:
        """Set active account `real` or `practice` (fail-closed)."""
        self.account_is_demo = AccountType.from_mode(balance_mode)

    async def change_account(self, balance_mode: str, tournament_id: int = 0) -> None:
        """Change active account `real`/`practice`/tournament.

        Invalid modes raise before any state changes (previously any
        non-"REAL" string silently became DEMO). If the broker call
        fails, the previous mode is restored so local state cannot
        desync from the account the broker still has active.
        """
        new_mode = AccountType.from_mode(balance_mode)
        if not isinstance(tournament_id, int) or isinstance(tournament_id, bool) \
                or tournament_id < 0:
            raise ValueError("tournament_id must be an int >= 0")
        previous = self.account_is_demo
        self.account_is_demo = new_mode
        if self.api:
            try:
                await self.api.change_account(new_mode,
                                              tournament_id=tournament_id)
            except Exception:
                self.account_is_demo = previous
                raise

    async def change_time_offset(self, time_offset: int) -> Any:
        """Updates the timezone/time offset on the server."""
        if self.api:
            return await self.api.change_time_offset(time_offset)
        return None

    async def edit_practice_balance(
            self, amount: float | int | None = None, timeout: int = DEFAULT_TIMEOUT
    ) -> dict[str, Any]:
        """Refills the demo account balance.

        Confirmation producer: the broker balance update
        (``slots.balance``, fired on demoBalance/liveBalance frames).
        The slot is cleared before sending so a stale balance cannot
        confirm the refill. If no balance frame arrives within
        ``timeout``, returns ``{"confirmed": False, ...}`` -- the
        refill may still have applied, so this is reported honestly
        instead of the previous behaviour (always timing out after
        the full wait, implying failure). Amount must be finite >= 0.
        """
        if self.api is None:
            raise RuntimeError("API not initialized")
        value = 0 if amount is None else amount
        if isinstance(value, bool) or not math.isfinite(float(value)) or value < 0:
            raise ValueError("amount must be finite and >= 0")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.api.training_balance_edit_request = None
        try:
            self.api.slots.balance.clear()
        except Exception:
            pass
        await self.api.edit_training_balance(value)
        try:
            balance = await self.api.slots.balance.wait(timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Demo refill unconfirmed after %ds", timeout)
            return {"confirmed": False, "amount": value,
                    "error": "no balance update received; refill unconfirmed"}
        result: dict[str, Any] = {"confirmed": True, "amount": value}
        if isinstance(balance, dict):
            result.update(balance)
            demo = balance.get("demoBalance")
            if demo is not None:
                result["demoBalance"] = demo
        self.api.training_balance_edit_request = result
        return result

    def _balance_from(self, data: Any) -> float | None:
        """Broker balance for the active mode, or None if unusable.

        A missing/null/non-finite field is *unknown*, not zero.
        ``profit_in_operation`` is deliberately not added: it goes
        stale after a trade closes and double-counts once the broker
        balance frame lands (documented behaviour change).
        """
        if not isinstance(data, dict):
            return None
        mode = getattr(self, "account_is_demo", None)
        if mode is None and self.api is not None:
            mode = getattr(self.api, "account_type", None)
        try:
            is_demo = AccountType.from_mode(mode) is AccountType.DEMO
        except (ValueError, TypeError):
            is_demo = True
        raw = data.get("demoBalance" if is_demo else "liveBalance")
        if raw is None or isinstance(raw, bool):
            return None
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return None
        return truncate(value, 2) if math.isfinite(value) else None

    async def get_balance(self, timeout: int = DEFAULT_TIMEOUT) -> float:
        """Broker balance for the active account mode.

        Raises QuotexTimeoutError instead of returning a fabricated
        0.0 when no usable balance frame arrives.
        """
        if not self.api or not await self.check_connect():
            raise RuntimeError("Not connected to Quotex")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        cached = self._balance_from(self.api.account_balance)
        if cached is not None:
            return cached
        try:
            self.api.slots.balance.clear()
        except Exception:
            pass
        try:
            data = await self.api.slots.balance.wait(timeout=timeout)
        except asyncio.TimeoutError:
            raise QuotexTimeoutError(
                f"get_balance timed out after {timeout}s") from None
        value = self._balance_from(data)
        if value is None:
            value = self._balance_from(self.api.account_balance)
        if value is None:
            raise QuotexTimeoutError(
                "balance frame carried no usable value for active mode")
        return value

    async def get_profile(self) -> Any:
        """Retrieves and parses the user profile data."""
        if self.api:
            return await self.api.get_profile()
        return None

    async def get_server_time(self) -> int:
        """Retrieves and syncs the server time."""
        if self.api is None:
            return int(time.time())

        user_settings = await self.get_profile()
        offset_zone = getattr(user_settings, "offset", None) or 0
        self.api.timesync.server_timestamp = expiration.get_server_timer(offset_zone)
        return self.api.timesync.server_timestamp

    async def start_remaing_time(self) -> None:
        """Debug helper to log the remaining time until the next server
        expiration."""
        if self.api is None:
            return

        now_stamp = datetime.fromtimestamp(expiration.get_timestamp())
        expiration_stamp = datetime.fromtimestamp(self.api.timesync.server_timestamp)
        remaing_time = int((expiration_stamp - now_stamp).total_seconds())
        while remaing_time >= 0:
            remaing_time -= 1
            logger.debug("Remaining %d seconds...", max(remaing_time, 0))
            await asyncio.sleep(1)

    async def store_settings_apply(
            self,
            asset: str = "EURUSD",
            period: int = 0,
            time_mode: str = "TIMER",
            deal: int = 5,
            percent_mode: bool = False,
            percent_deal: int = 1,
            timeout: int = DEFAULT_TIMEOUT,
    ) -> dict[str, Any]:
        """Applies trading settings and retrieves updated settings."""
        if self.api is None:
            raise RuntimeError("API not initialized")

        mode = str(time_mode).strip().upper()
        if mode not in ("TIMER", "TIME", "FAST"):
            raise ValueError(f"Invalid time_mode {time_mode!r}; use TIMER or TIME")
        is_fast_option = mode in ("TIME", "FAST")
        self.api.current_asset = asset
        # Clear stale settings so a previous response cannot satisfy
        # this call before the broker replies.
        self.api.settings_list = {}
        await self.api.settings_apply(
            asset,
            period,
            is_fast_option=is_fast_option,
            deal=deal,
            percent_mode=percent_mode,
            percent_deal=percent_deal,
        )
        await asyncio.sleep(0.2)
        start = time.time()
        while True:
            if self.api.settings_list:
                investments_settings = self.api.settings_list
                break
            if time.time() - start > timeout:
                raise TimeoutError("Timeout waiting for settings response.")
            await asyncio.sleep(0.2)

        return investments_settings
