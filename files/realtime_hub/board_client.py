"""Drop-in client helpers to connect an existing trading bot/board to realtime_hub.

- Subscribes to live Feed Pool ticks, candles, and signals over WebSocket.
- Routes trade orders strictly to POST /api/trade (the isolated Main Account).
- Works without opening duplicate Quotex logins from the bot.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

logger = logging.getLogger("realtime_hub.board_client")


class AsyncQuotexHubClient:
    """Async WebSocket + REST client for PyQuotex Realtime Hub."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8000",
        api_key: str = "",
        assets: list[str] | None = None,
        period: int = 60,
        on_tick: Callable[[dict[str, Any]], Any] | None = None,
        on_signal: Callable[[dict[str, Any]], Any] | None = None,
        on_trade_update: Callable[[dict[str, Any]], Any] | None = None,
        on_balance: Callable[[dict[str, Any]], Any] | None = None,
        on_health: Callable[[dict[str, Any]], Any] | None = None,
        on_snapshot: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        ws_base = (
            self.base_url.replace("https://", "wss://", 1)
            .replace("http://", "ws://", 1)
        )
        query = ("?api_key=" + urllib.parse.quote(api_key, safe="")) if api_key else ""
        self.ws_url = f"{ws_base}/ws/chart{query}"
        self.api_key = api_key
        self.assets = assets or ["EURUSD_otc"]
        self.period = period
        self.on_tick = on_tick
        self.on_signal = on_signal
        self.on_trade_update = on_trade_update
        self.on_balance = on_balance
        self.on_health = on_health
        self.on_snapshot = on_snapshot
        self._stop = False
        self._ws: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @staticmethod
    def _trade_payload(asset: str, direction: str, amount: float,
                       duration: int, time_mode: str | None,
                       client_order_id: str | None = None) -> dict[str, Any]:
        if isinstance(amount, bool) or not math.isfinite(float(amount)) \
                or float(amount) <= 0:
            raise ValueError("amount must be a finite positive number")
        direction = str(direction).lower()
        if direction not in {"call", "put"}:
            raise ValueError("direction must be call or put")
        payload: dict[str, Any] = {
            "asset": asset,
            "direction": direction,
            "amount": round(float(amount), 2),
            "duration": int(duration),
        }
        if time_mode:
            payload["time_mode"] = time_mode.upper()
        if client_order_id:
            payload["client_order_id"] = str(client_order_id)[:64]
        return payload

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def _request_sync(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=self._headers(), method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Hub HTTP {exc.code}: {body}") from exc

    async def get_health(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, "GET", "/api/health")

    async def get_assets(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, "GET", "/api/assets")

    async def get_signals(self, asset: str | None = None, limit: int = 50) -> dict[str, Any]:
        qs = f"?limit={limit}" + (f"&asset={urllib.parse.quote(asset)}" if asset else "")
        return await asyncio.to_thread(self._request_sync, "GET", f"/api/signals{qs}")

    async def get_history(self, asset: str, period: int = 60, offset: int = 3600, limit: int = 200) -> dict[str, Any]:
        path = (
            f"/api/history/{urllib.parse.quote(asset)}"
            f"?period={period}&offset={offset}&limit={limit}"
        )
        return await asyncio.to_thread(self._request_sync, "GET", path)

    async def get_balance(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, "GET", "/api/balance")

    async def get_trades(self, limit: int = 50) -> dict[str, Any]:
        return await asyncio.to_thread(self._request_sync, "GET", f"/api/trades?limit={limit}")

    async def place_trade(
        self,
        asset: str,
        direction: str,
        amount: float,
        duration: int = 60,
        time_mode: str | None = None,
        client_order_id: str | None = None,
    ) -> dict[str, Any]:
        payload = self._trade_payload(asset, direction, amount, duration,
                                      time_mode, client_order_id)
        return await asyncio.to_thread(self._request_sync, "POST", "/api/trade", payload)

    async def switch_account_mode(self, mode: str) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._request_sync, "POST", "/api/account/mode", {"mode": mode.upper()}
        )

    async def _invoke(self, cb: Callable[[dict[str, Any]], Any] | None, payload: dict[str, Any]) -> None:
        if cb is None:
            return
        try:
            res = cb(payload)
            if asyncio.iscoroutine(res):
                await res
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("hub client callback failed")

    async def subscribe(self, assets: list[str], period: int | None = None) -> None:
        self.assets = [str(a) for a in list(assets)[:20]]
        if period is not None:
            self.period = int(period)
        if self._ws is not None:
            await self._ws.send(
                json.dumps({"action": "subscribe", "assets": self.assets, "period": self.period})
            )

    async def listen_forever(self) -> None:
        import websockets

        delay = 1.0
        self._stop = False
        self._loop = asyncio.get_running_loop()
        while not self._stop:
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, ping_timeout=15) as ws:
                    self._ws = ws
                    delay = 1.0
                    await ws.send(
                        json.dumps({"action": "subscribe", "assets": self.assets, "period": self.period})
                    )
                    async for raw in ws:
                        if self._stop:
                            break
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue  # poison message, keep socket
                        if not isinstance(msg, dict):
                            continue
                        mtype = msg.get("type")
                        if mtype == "tick":
                            await self._invoke(self.on_tick, msg)
                        elif mtype == "signal":
                            await self._invoke(self.on_signal, msg.get("data", {}))
                        elif mtype == "trade_update":
                            await self._invoke(self.on_trade_update, msg.get("data", {}))
                        elif mtype == "balance":
                            await self._invoke(self.on_balance, msg.get("data", {}))
                        elif mtype == "health":
                            await self._invoke(self.on_health, msg.get("data", {}))
                        elif mtype == "snapshot":
                            await self._invoke(self.on_snapshot, msg)
            except asyncio.CancelledError:
                self._stop = True
                raise  # cancellation must propagate to the caller
            except Exception as exc:
                if self._stop:
                    break
                logger.warning("Hub WS disconnected (%s); retrying in %.1fs", exc, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2.0, 20.0)
            finally:
                self._ws = None

    def stop(self) -> None:
        self._stop = True
        ws, loop = self._ws, self._loop
        if ws is not None and loop is not None and loop.is_running():
            # Actually close the socket; setting a flag alone left
            # listen_forever blocked on recv indefinitely.
            asyncio.run_coroutine_threadsafe(ws.close(), loop)


class SyncQuotexHubClient:
    """Thread-backed synchronous wrapper for existing non-async trading bots/boards."""

    def __init__(self, **kwargs: Any) -> None:
        self._async = AsyncQuotexHubClient(**kwargs)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._task: asyncio.Task[Any] | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return

        def _runner() -> None:
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)
            self._task = self._loop.create_task(self._async.listen_forever())
            try:
                self._loop.run_until_complete(self._task)
            except asyncio.CancelledError:
                pass
            finally:
                self._loop.close()

        self._thread = threading.Thread(target=_runner, daemon=True, name="qx-hub-client")
        self._thread.start()

    def stop(self) -> None:
        self._async.stop()
        if self._loop and self._loop.is_running() and self._task is not None:
            self._loop.call_soon_threadsafe(self._task.cancel)
        if self._thread:
            self._thread.join(timeout=2.0)

    def place_trade(self, asset: str, direction: str, amount: float, duration: int = 60, time_mode: str | None = None, client_order_id: str | None = None) -> dict[str, Any]:
        payload = AsyncQuotexHubClient._trade_payload(
            asset, direction, amount, duration, time_mode, client_order_id)
        return self._async._request_sync("POST", "/api/trade", payload)

    def get_history(self, asset: str, period: int = 60, offset: int = 3600, limit: int = 200) -> dict[str, Any]:
        path = f"/api/history/{urllib.parse.quote(asset)}?period={period}&offset={offset}&limit={limit}"
        return self._async._request_sync("GET", path)

    def get_balance(self) -> dict[str, Any]:
        return self._async._request_sync("GET", "/api/balance")

    def get_signals(self, asset: str | None = None, limit: int = 50) -> dict[str, Any]:
        qs = f"?limit={limit}" + (f"&asset={urllib.parse.quote(asset)}" if asset else "")
        return self._async._request_sync("GET", f"/api/signals{qs}")

    def switch_account_mode(self, mode: str) -> dict[str, Any]:
        return self._async._request_sync("POST", "/api/account/mode", {"mode": mode.upper()})
