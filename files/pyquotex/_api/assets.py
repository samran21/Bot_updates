"""Asset metadata, instruments, and payout methods extracted from Quotex.

This mixin is composed into Quotex via multiple inheritance. It uses
self.api, self.codes_asset, etc. — all set up in Quotex.__init__ inside
pyquotex/stable_api.py.

Instrument rows are broker positional arrays; every accessor guards
row shape/length so one malformed row cannot crash the whole listing
(previously ``i[14]``/``i[18]``/``i[-9]`` indexing raised on short
rows, and negative payout indices silently read wrong columns on
rows shorter than the full layout).
"""

from __future__ import annotations

import asyncio
import logging
import math
from typing import Any

from pyquotex._api._constants import DEFAULT_TIMEOUT
from pyquotex._api._waits import wait_until

logger = logging.getLogger(__name__)

# Full broker row layout needs index 18 (turbo payment) and the
# trailing profit columns at -10/-9/-8 without overlap.
_MIN_PAYOUT_ROW = 19
_MIN_OPEN_ROW = 15


def _row(row: Any, min_len: int) -> list[Any] | None:
    if isinstance(row, (list, tuple)) and len(row) >= min_len:
        return list(row)
    return None


def _name(value: Any) -> str:
    return "" if value is None else str(value).replace("\n", "")


def _payout(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


class AssetsMixin:
    """Methods related to instruments, assets metadata, and payouts."""

    async def get_instruments(self, timeout: int = DEFAULT_TIMEOUT) -> list[Any]:
        """Get instruments using a true event-driven approach."""
        if not self.api or not await self.check_connect():
            return []
        if isinstance(self.api.instruments, list) and self.api.instruments:
            return list(self.api.instruments)
        try:
            # Clear first so a stale instruments_ready payload from an
            # earlier request cannot satisfy this wait.
            await self.api.event_registry.clear_event("instruments_ready")
            await self.api.get_instruments()
            await self.api.event_registry.wait_event(
                "instruments_ready", timeout=timeout)
            if not self.api.instruments:
                try:
                    await wait_until(
                        lambda: bool(self.api and self.api.instruments),
                        timeout=2, poll_interval=0.1)
                except asyncio.TimeoutError:
                    pass
            instruments = self.api.instruments
            return list(instruments) if isinstance(instruments, list) else []
        except TimeoutError:
            logger.error("Timeout waiting for instruments after %ds", timeout)
            return []

    def get_all_asset_name(self) -> list[list[str]] | None:
        """Names of all available assets as [symbol, display name]."""
        if self.api and self.api.instruments:
            out = []
            for raw in self.api.instruments:
                row = _row(raw, 3)
                if row is not None and row[1] is not None:
                    out.append([row[1], _name(row[2])])
            return out
        return None

    async def get_available_asset(
            self, asset_name: str, force_open: bool = False
    ) -> tuple[str, Any]:
        """Detailed info for an asset if open; OTC fallback if forced."""
        _, asset_open = await self.check_asset_open(asset_name)
        if force_open and (not asset_open or not asset_open[2]):
            if asset_name.lower().endswith("_otc"):
                variant = asset_name[:-4]
            else:
                variant = f"{asset_name}_otc"
            _, variant_open = await self.check_asset_open(variant)
            # Only adopt the variant if it is actually open; otherwise
            # report the original (closed) asset honestly.
            if variant_open and variant_open[2]:
                return variant, variant_open
            if not asset_open or asset_open[0] is None:
                return variant, variant_open
        return asset_name, asset_open

    async def check_asset_open(
            self, asset_name: str
    ) -> tuple[list[Any] | None, tuple[Any, Any, Any]]:
        """(raw instrument row, (id, display name, open flag))."""
        instruments = await self.get_instruments()
        for raw in instruments:
            row = _row(raw, _MIN_OPEN_ROW)
            if row is not None and asset_name == row[1]:
                if self.api:
                    self.api.current_asset = asset_name
                return row, (row[0], _name(row[2]), row[14])
        return None, (None, None, None)

    async def get_all_assets(self) -> dict[str, str]:
        """Mapping of asset names to internal codes (rebuilt fresh)."""
        instruments = await self.get_instruments()
        codes: dict[str, str] = {}
        for raw in instruments:
            row = _row(raw, 2)
            if row is not None and row[0] not in ("", None) and row[1]:
                codes[row[1]] = row[0]
        # Replace contents in place: stale codes from a previous
        # instruments list must not survive, but other holders of
        # self.codes_asset keep a live reference.
        self.codes_asset.clear()
        self.codes_asset.update(codes)
        return dict(self.codes_asset)

    def get_payment(self) -> dict[str, Any]:
        """Payout/payment percentages for all instruments."""
        if self.api is None or not isinstance(self.api.instruments, list):
            return {}
        assets_data: dict[str, Any] = {}
        for raw in self.api.instruments:
            row = _row(raw, _MIN_PAYOUT_ROW)
            if row is None:
                continue
            assets_data[_name(row[2])] = {
                "turbo_payment": _payout(row[18]),
                "payment": _payout(row[5]),
                "profit": {"1M": _payout(row[-9]), "5M": _payout(row[-8])},
                "open": row[14],
            }
        return assets_data

    def get_payout_by_asset(
            self, asset_name: str, timeframe: str = "1"
    ) -> float | dict[str, Any] | None:
        """Payout percentage for one asset/timeframe.

        ``timeframe`` accepts "1"/"1M", "5"/"5M", "24"/"24H" and
        "all" (previously "24" looked up a non-existent "24M" key).
        """
        if self.api is None or not isinstance(self.api.instruments, list):
            return None
        data = None
        for raw in self.api.instruments:
            row = _row(raw, _MIN_PAYOUT_ROW)
            if row is not None and asset_name == row[1]:
                data = {
                    "turbo_payment": _payout(row[18]),
                    "payment": _payout(row[5]),
                    "profit": {"24H": _payout(row[-10]),
                               "1M": _payout(row[-9]),
                               "5M": _payout(row[-8])},
                    "open": row[14],
                }
                break
        if data is None:
            return None
        tf = str(timeframe).strip().upper()
        if tf == "ALL":
            return dict(data["profit"])
        key = {"1": "1M", "1M": "1M", "5": "5M", "5M": "5M",
               "24": "24H", "24H": "24H"}.get(tf)
        return data["profit"].get(key) if key else None
