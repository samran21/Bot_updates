"""High-performance FastAPI + WebSocket Hub for multi-account PyQuotex.

- Parallel Feed Pool workers feed ticks, history RPC, and signals into the hub.
- Main Account worker executes CALL/PUT orders only (never touches chart streams).
- Coalesced ~16ms broadcasts + per-client send timeouts ensure smooth lag-free rendering.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import multiprocessing as mp
import secrets
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from pyquotex.utils import json_utils

from .candle_engine import (
    BrokerSignalTracker,
    FeedHealthTracker,
    MultiTimeframeCandleEngine,
    StreamingSignalEngine,
    TickDeduplicator,
)
from .config import HubConfig, load_hub_config
from .workers import feed_worker, main_trade_worker, mock_feed_worker, mock_main_trade_worker

logger = logging.getLogger("realtime_hub.server")
STATIC_INDEX = Path(__file__).parent / "static" / "index.html"


_ASSET_RE = re.compile(r"^[A-Za-z0-9_./-]{2,32}$")


class TradeRequest(BaseModel):
    asset: str = Field(..., min_length=2, max_length=32,
                       pattern=r"^[A-Za-z0-9_./-]{2,32}$")
    direction: Literal["call", "put"]
    amount: float = Field(..., gt=0, allow_inf_nan=False)
    duration: int = Field(60, ge=5, le=86400)
    time_mode: Literal["TIME", "TIMER"] | None = None
    # Client-supplied idempotency key: resubmitting the same key
    # returns the original order instead of placing a second one.
    client_order_id: str | None = Field(
        None, pattern=r"^[A-Za-z0-9_-]{1,64}$")


class AccountModeRequest(BaseModel):
    mode: Literal["PRACTICE", "REAL"]


@dataclass
class ClientSubscription:
    ws: WebSocket
    assets: set[str] = field(default_factory=set)
    period: int = 60
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class HubRuntime:
    """Owns queues, spawned worker processes, ring buffers, and broadcast tasks."""

    def __init__(self, cfg: HubConfig) -> None:
        self.cfg = cfg
        self.ctx = mp.get_context("spawn")
        self.stop_event = self.ctx.Event()
        self.tick_queue = self.ctx.Queue(maxsize=10000)
        self.event_queue = self.ctx.Queue(maxsize=5000)
        self.rpc_response_queue = self.ctx.Queue(maxsize=1000)
        self.trade_queue = self.ctx.Queue(maxsize=1000)
        self.feed_cmd_queues: dict[str, Any] = {}
        self.processes: list[Any] = []

        self.dedup = TickDeduplicator(cache_size=256)
        self.candles = MultiTimeframeCandleEngine(
            timeframes=cfg.timeframes,
            max_candles=cfg.max_candles_per_tf,
        )
        self.signal_tracker = BrokerSignalTracker(max_signals=120)
        self.strategy_engine = (
            StreamingSignalEngine(cfg.strategy) if cfg.enable_strategy_signals else None
        )
        self.health = FeedHealthTracker(
            feed_ids=[acc.id for acc in cfg.feed_accounts],
            asset_feed_map=cfg.asset_feed_map(),
            stale_seconds=cfg.stale_feed_seconds,
        )

        self.clients: dict[WebSocket, ClientSubscription] = {}
        self.pending_rpc: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self.pending_updates: dict[tuple[str, int], dict[str, Any]] = {}
        self.trades_by_id: dict[str, dict[str, Any]] = {}
        self.trade_order: deque[str] = deque(maxlen=200)

        self.balance_state: dict[str, Any] = {
            "connected": False,
            "status": "disabled" if not cfg.main_account.enabled else "starting",
            "mode": cfg.main_account.mode,
            "balance": None,
            "currency": "$",
            "error": "",
            "mock": cfg.mock_mode,
            "updated_at": time.time(),
        }
        self._tasks: list[asyncio.Task[Any]] = []
        self._started = False
        self._stopped_once = False

    def start(self) -> None:
        if self._started:
            return
        if self._stopped_once:
            # A set stop_event / drained queues from the previous
            # run would make every new worker exit immediately.
            self.stop_event = self.ctx.Event()
            self.tick_queue = self.ctx.Queue(maxsize=10000)
            self.event_queue = self.ctx.Queue(maxsize=5000)
            self.rpc_response_queue = self.ctx.Queue(maxsize=1000)
            self.trade_queue = self.ctx.Queue(maxsize=1000)
            self.feed_cmd_queues = {}
            self.pending_rpc = {}
            self.pending_updates = {}
            self._stopped_once = False
        self._started = True

        feed_target = mock_feed_worker if self.cfg.mock_mode else feed_worker
        main_target = mock_main_trade_worker if self.cfg.mock_mode else main_trade_worker

        ordered_hosts = self.cfg.ordered_hosts()
        for idx, acc in enumerate(self.cfg.feed_accounts):
            cmd_q = self.ctx.Queue(maxsize=200)
            self.feed_cmd_queues[acc.id] = cmd_q
            runtime_opts = {
                "startup_delay_s": idx * self.cfg.stagger_startup_seconds,
                "soft_pause_seconds": self.cfg.soft_pause_seconds,
                "hard_pause_seconds": self.cfg.hard_pause_seconds,
            }
            p = self.ctx.Process(
                target=feed_target,
                args=(
                    acc.to_dict(),
                    ordered_hosts,
                    self.cfg.lang,
                    runtime_opts,
                    self.tick_queue,
                    self.event_queue,
                    cmd_q,
                    self.rpc_response_queue,
                    self.stop_event,
                ),
                name=f"qx-feed-{acc.id}",
                daemon=True,
            )
            p.start()
            self.processes.append(p)
            logger.info(
                "Started feed worker %s (pid=%s, profile=%s, proxy=%s, mock=%s)",
                acc.id,
                p.pid,
                acc.browser_profile,
                bool(acc.proxies),
                self.cfg.mock_mode,
            )

        if self.cfg.main_account.enabled:
            p_main = self.ctx.Process(
                target=main_target,
                args=(
                    self.cfg.main_account.to_dict(),
                    ordered_hosts,
                    self.cfg.lang,
                    self.trade_queue,
                    self.event_queue,
                    self.stop_event,
                ),
                name="qx-main-trader",
                daemon=True,
            )
            p_main.start()
            self.processes.append(p_main)
            logger.info("Started main trade worker (pid=%s, mock=%s)", p_main.pid, self.cfg.mock_mode)

        self._tasks = [
            asyncio.create_task(self._supervised(self._tick_ingestor_loop), name="tick_ingestor"),
            asyncio.create_task(self._supervised(self._event_ingestor_loop), name="event_ingestor"),
            asyncio.create_task(self._supervised(self._broadcast_loop), name="ws_broadcaster"),
            asyncio.create_task(self._supervised(self._health_loop), name="health_watchdog"),
        ]

    async def _supervised(self, loop_fn: Any) -> None:
        """Restart an ingest/broadcast loop if it ever crashes."""
        while True:
            try:
                await loop_fn()
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("hub loop %s crashed; restarting",
                                 getattr(loop_fn, "__name__", loop_fn))
                await asyncio.sleep(0.25)

    async def stop(self) -> None:
        self.stop_event.set()
        for cmd_q in self.feed_cmd_queues.values():
            try:
                cmd_q.put_nowait({"cmd": "shutdown"})
            except Exception:
                pass
        try:
            self.trade_queue.put_nowait({"cmd": "shutdown"})
        except Exception:
            pass

        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

        for fut in self.pending_rpc.values():
            if not fut.done():
                fut.cancel()
        self.pending_rpc.clear()

        processes = list(self.processes)
        self.processes.clear()
        self.clients.clear()

        def _join_all() -> None:
            for proc in processes:
                proc.join(timeout=2.0)
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=1.0)
                if proc.is_alive() and hasattr(proc, "kill"):
                    proc.kill()
                    proc.join(timeout=1.0)

        # join() blocks: keep it off the event loop.
        await asyncio.to_thread(_join_all)
        self._started = False
        self._stopped_once = True

    def _serialize(self, obj: dict[str, Any]) -> str:
        return json_utils.dumps_str(obj)

    async def _send_text_safe(self, ws: WebSocket, text: str) -> bool:
        # Per-client lock: concurrent broadcasts (tick batch +
        # signal + health) must not interleave frames on one socket.
        sub = self.clients.get(ws)
        lock = sub.send_lock if sub is not None else None
        acquired = False
        try:
            if lock is not None:
                await asyncio.wait_for(
                    lock.acquire(),
                    timeout=self.cfg.server.client_send_timeout_s)
                acquired = True
            await asyncio.wait_for(
                ws.send_text(text),
                timeout=self.cfg.server.client_send_timeout_s,
            )
            return True
        except Exception:
            return False
        finally:
            if acquired and lock is not None and lock.locked():
                lock.release()

    async def _broadcast_all(self, obj: dict[str, Any]) -> None:
        if not self.clients:
            return
        text = self._serialize(obj)
        # Parallel fan-out: one slow client (dropped on timeout)
        # cannot stall delivery to everyone else.
        sockets = list(self.clients.keys())
        results = await asyncio.gather(
            *(self._send_text_safe(ws, text) for ws in sockets),
            return_exceptions=True)
        for ws, ok in zip(sockets, results):
            if ok is not True:
                self.clients.pop(ws, None)

    def _record_trade(self, data: dict[str, Any]) -> None:
        tid = str(data.get("id", ""))
        if not tid:
            return
        if tid not in self.trades_by_id:
            if len(self.trade_order) == self.trade_order.maxlen:
                oldest = self.trade_order.pop()
                self.trades_by_id.pop(oldest, None)
            self.trade_order.appendleft(tid)
        self.trades_by_id[tid] = data

    def list_trades(self, limit: int = 50) -> list[dict[str, Any]]:
        try:
            limit = max(0, min(int(limit), 200))
        except (TypeError, ValueError):
            limit = 50
        out = []
        for tid in self.trade_order:
            t = self.trades_by_id.get(tid)
            if t is not None:
                out.append(t)
            if len(out) >= limit:
                break
        return out

    async def _tick_ingestor_loop(self) -> None:
        while True:
            drained = 0
            while drained < 250:
                try:
                    tick = self.tick_queue.get_nowait()
                except Exception:
                    break
                drained += 1
                # Malformed payloads are dropped, never fatal.
                if not isinstance(tick, dict):
                    continue
                asset = tick.get("asset")
                if not isinstance(asset, str) or not _ASSET_RE.match(asset):
                    continue
                try:
                    price = float(tick["price"])
                    ts = float(tick["time"])
                except (KeyError, TypeError, ValueError):
                    continue
                if isinstance(tick.get("price"), bool) or \
                        not math.isfinite(price) or price <= 0 or \
                        not math.isfinite(ts) or ts <= 0:
                    continue
                while ts > 4e9:  # ms/us/ns -> seconds
                    ts /= 1000.0
                if ts > time.time() + 300:
                    continue
                feed_id = str(tick.get("feed_id", ""))[:64]

                self.health.record_tick(feed_id, asset, ts)
                if not self.dedup.accept(asset, ts, price):
                    continue

                updates = self.candles.process_tick(asset, price, ts, source=feed_id)
                for period, (cur, closed) in updates.items():
                    self.pending_updates[(asset, period)] = {
                        "type": "tick",
                        "asset": asset,
                        "period": period,
                        "price": price,
                        "feed_id": feed_id,
                        "candle": cur,
                    }
                    if closed is not None and self.strategy_engine is not None:
                        sig = self.strategy_engine.on_closed_candle(closed)
                        if sig is not None and self.signal_tracker.add_strategy_signal(sig):
                            await self._broadcast_all({"type": "signal", "data": sig})

            if drained == 0:
                await asyncio.sleep(0.005)
            else:
                await asyncio.sleep(0)

    async def _event_ingestor_loop(self) -> None:
        while True:
            did_work = False

            for _ in range(64):
                try:
                    evt = self.event_queue.get_nowait()
                except Exception:
                    break
                did_work = True
                if not isinstance(evt, dict):
                    continue
                etype = evt.get("type")
                if etype == "feed_status":
                    if isinstance(evt.get("data"), dict):
                        self.health.register_worker_status(evt["data"])
                elif etype == "broker_signal":
                    accepted = self.signal_tracker.ingest(
                        evt.get("payload"), feed_id=str(evt.get("feed_id", "feed_pool"))
                    )
                    for sig in accepted:
                        await self._broadcast_all({"type": "signal", "data": sig})
                elif etype == "balance":
                    if isinstance(evt.get("data"), dict):
                        self.balance_state = dict(evt["data"])
                        await self._broadcast_all({"type": "balance", "data": self.balance_state})
                elif etype == "trade_update":
                    if isinstance(evt.get("data"), dict):
                        data = dict(evt["data"])
                        self._record_trade(data)
                        await self._broadcast_all({"type": "trade_update", "data": data})

            for _ in range(32):
                try:
                    resp = self.rpc_response_queue.get_nowait()
                except Exception:
                    break
                did_work = True
                if not isinstance(resp, dict):
                    continue
                req_id = str(resp.get("request_id", ""))
                fut = self.pending_rpc.pop(req_id, None)
                if fut is not None and not fut.done():
                    fut.set_result(resp)

            if not did_work:
                await asyncio.sleep(0.01)

    async def _broadcast_loop(self) -> None:
        interval_s = self.cfg.server.broadcast_interval_ms / 1000.0
        while True:
            await asyncio.sleep(interval_s)
            if not self.pending_updates or not self.clients:
                self.pending_updates.clear()
                continue

            batch = self.pending_updates
            self.pending_updates = {}
            encoded_cache: dict[tuple[str, int], str] = {}
            dead: list[WebSocket] = []

            async def _send_client(ws: WebSocket,
                                   sub: ClientSubscription) -> bool:
                for asset in list(sub.assets):
                    key = (asset, sub.period)
                    msg = batch.get(key)
                    if msg is None:
                        continue
                    text = encoded_cache.get(key)
                    if text is None:
                        text = self._serialize(msg)
                        encoded_cache[key] = text
                    if not await self._send_text_safe(ws, text):
                        return False
                return True

            sockets = list(self.clients.items())
            results = await asyncio.gather(
                *(_send_client(ws, sub) for ws, sub in sockets),
                return_exceptions=True)
            for (ws, _sub), ok in zip(sockets, results):
                if ok is not True:
                    dead.append(ws)
            for ws in dead:
                self.clients.pop(ws, None)

    async def _health_loop(self) -> None:
        while True:
            await asyncio.sleep(2.0)
            failovers = self.health.evaluate_failover()
            snap = self.full_health_snapshot()
            if failovers:
                snap["failovers_recent"] = failovers
            await self._broadcast_all({"type": "health", "data": snap})

    def full_health_snapshot(self) -> dict[str, Any]:
        snap = self.health.snapshot()
        snap["mock_mode"] = self.cfg.mock_mode
        snap["has_orjson"] = json_utils.HAS_ORJSON
        snap["dedup"] = {
            "duplicates_dropped": self.dedup.duplicates_dropped,
            "out_of_order_dropped": self.dedup.out_of_order_dropped,
        }
        snap["main_account"] = {
            "enabled": self.cfg.main_account.enabled,
            "connected": self.balance_state.get("connected", False),
            "status": self.balance_state.get("status", "unknown"),
            "mode": self.balance_state.get("mode", self.cfg.main_account.mode),
        }
        snap["ws_clients"] = len(self.clients)
        snap["timeframes"] = self.cfg.timeframes
        return snap

    async def fetch_history_from_feed(
        self,
        asset: str,
        period: int,
        offset: int,
        limit: int = 200,
        timeout: float = 8.0,
    ) -> tuple[str, list[dict[str, Any]]]:
        """Request historical candles strictly from a healthy Feed Pool worker."""
        candidates = self.health.healthy_workers_for_asset(asset)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.1, float(timeout))

        for fid in candidates:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            cmd_q = self.feed_cmd_queues.get(fid)
            if cmd_q is None:
                continue
            req_id = uuid.uuid4().hex
            fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            self.pending_rpc[req_id] = fut
            try:
                cmd_q.put_nowait(
                    {
                        "cmd": "get_history",
                        "request_id": req_id,
                        "asset": asset,
                        "period": period,
                        "offset": offset,
                        "end_time": time.time(),
                    }
                )
                # Per-candidate slice of the total budget, so N
                # dead feeds cannot serialise into N x timeout.
                resp = await asyncio.wait_for(
                    fut, timeout=min(remaining,
                                     max(0.1, float(timeout))
                                     / max(1, len(candidates))))
                if isinstance(resp, dict) and resp.get("ok") \
                        and isinstance(resp.get("candles"), list) \
                        and resp["candles"]:
                    self.candles.seed_history(asset, period, resp["candles"])
                    return f"feed:{resp.get('feed_id', fid)}", self.candles.get_candles(
                        asset, period, limit
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                self.pending_rpc.pop(req_id, None)
                if not fut.done():
                    fut.cancel()

        return "ring_buffer", self.candles.get_candles(asset, period, limit)

    async def send_snapshot(self, sub: ClientSubscription) -> None:
        asset = next(iter(sub.assets), None)
        candles = self.candles.get_candles(asset, sub.period, 200) if asset else []
        payload = {
            "type": "snapshot",
            "asset": asset,
            "period": sub.period,
            "candles": candles,
            "assets": self.cfg.all_assets(),
            "timeframes": self.cfg.timeframes,
            "balance": self.balance_state,
            "health": self.full_health_snapshot(),
            "signals": self.signal_tracker.list_signals(limit=25),
            "trades": self.list_trades(limit=25),
        }
        await self._send_text_safe(sub.ws, self._serialize(payload))


def create_app(cfg: HubConfig | None = None) -> FastAPI:
    active_cfg = cfg or load_hub_config()
    runtime = HubRuntime(active_cfg)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime.start()
        try:
            yield
        finally:
            await runtime.stop()

    app = FastAPI(title="PyQuotex Multi-Account Realtime Hub", version="1.0.0", lifespan=lifespan)
    app.state.hub = runtime

    # Explicit CORS only: no origins by default; "*" never gets
    # credentials, and methods/headers are the minimum the UI uses.
    _origins = [o for o in active_cfg.server.cors_origins if o]
    if _origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=_origins,
            allow_credentials="*" not in _origins,
            allow_methods=["GET", "POST"],
            allow_headers=["Content-Type", "X-API-Key"],
        )

    def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
        expected = active_cfg.server.api_key
        if not expected:
            return
        if not x_api_key or not secrets.compare_digest(
                x_api_key.encode("utf-8", "ignore"),
                expected.encode("utf-8")):
            raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

    @app.get("/")
    async def index() -> FileResponse:
        if not STATIC_INDEX.exists():
            raise HTTPException(status_code=404, detail="Chart UI missing")
        return FileResponse(STATIC_INDEX)

    @app.get("/api/health")
    async def api_health() -> dict[str, Any]:
        return runtime.full_health_snapshot()

    @app.get("/api/assets")
    async def api_assets() -> dict[str, Any]:
        health = runtime.health.snapshot()
        owners = health.get("active_owners", {})
        items = []
        for symbol in active_cfg.all_assets():
            last = runtime.candles.get_last_price(symbol)
            feed_list = active_cfg.asset_feed_map().get(symbol, [])
            active_feed = owners.get(symbol)
            items.append(
                {
                    "symbol": symbol,
                    "price": last[0] if last else None,
                    "tick_time": last[1] if last else None,
                    "active_feed": active_feed,
                    "backup_feeds": [f for f in feed_list if f != active_feed],
                    "healthy": bool(active_feed and runtime.health.is_worker_healthy(active_feed)),
                }
            )
        return {"assets": items, "timeframes": active_cfg.timeframes, "mock_mode": active_cfg.mock_mode}

    @app.get("/api/signals")
    async def api_signals(
        asset: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict[str, Any]:
        return {"signals": runtime.signal_tracker.list_signals(asset=asset, limit=limit)}

    @app.get("/api/history/{asset}")
    async def api_history(
        asset: str,
        period: int = Query(default=60, ge=5, le=3600),
        offset: int = Query(default=7200, ge=30, le=86400),
        limit: int = Query(default=200, ge=10, le=500),
    ) -> dict[str, Any]:
        if not _ASSET_RE.match(asset):
            raise HTTPException(status_code=400, detail="Invalid asset")
        if period not in runtime.candles.timeframes:
            period = active_cfg.default_period
        source, candles = await runtime.fetch_history_from_feed(asset, period, offset, limit)
        return {"asset": asset, "period": period, "source": source, "candles": candles}

    @app.get("/api/balance", dependencies=[Depends(require_api_key)])
    async def api_balance() -> dict[str, Any]:
        return runtime.balance_state

    @app.get("/api/trades", dependencies=[Depends(require_api_key)])
    async def api_trades(limit: int = Query(default=50, ge=1, le=200)) -> dict[str, Any]:
        return {"trades": runtime.list_trades(limit=limit)}

    @app.post("/api/trade", dependencies=[Depends(require_api_key)])
    async def api_place_trade(req: TradeRequest) -> dict[str, Any]:
        if not active_cfg.main_account.enabled:
            raise HTTPException(status_code=503, detail="Main Account worker is disabled")
        if not _ASSET_RE.match(req.asset or ""):
            raise HTTPException(status_code=400, detail="Invalid asset")
        if req.direction not in {"call", "put"}:
            raise HTTPException(status_code=400, detail="Invalid direction")
        # NaN/inf slip past gt=0 style checks in some stacks.
        if isinstance(req.amount, bool) or not math.isfinite(req.amount):
            raise HTTPException(status_code=400, detail="Amount must be finite")
        amount = round(float(req.amount), 2)
        if amount < active_cfg.main_account.min_amount or amount > active_cfg.main_account.max_amount:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Amount must be between {active_cfg.main_account.min_amount} "
                    f"and {active_cfg.main_account.max_amount}"
                ),
            )
        # Idempotency: same client key -> original order, no resend.
        if req.client_order_id:
            existing = runtime.trades_by_id.get(req.client_order_id)
            if existing is not None:
                return {
                    "status": existing.get("status", "queued"),
                    "client_order_id": req.client_order_id,
                    "message": "Duplicate submission ignored (idempotency key)",
                    "trade": existing,
                    "duplicate": True,
                }
        client_order_id = req.client_order_id or uuid.uuid4().hex[:10]
        time_mode = (req.time_mode or active_cfg.main_account.time_mode).upper()
        pending_record = {
            "id": client_order_id,
            "broker_order_id": None,
            "asset": req.asset,
            "direction": req.direction,
            "amount": amount,
            "duration": req.duration,
            "mode": runtime.balance_state.get("mode", active_cfg.main_account.mode),
            "time_mode": time_mode,
            "status": "queued",
            "profit": 0.0,
            "error": "",
            "opened_at": time.time(),
            "closed_at": None,
        }
        runtime._record_trade(pending_record)
        try:
            runtime.trade_queue.put_nowait(
                {
                    "cmd": "trade",
                    "client_order_id": client_order_id,
                    "asset": req.asset,
                    "direction": req.direction,
                    "amount": amount,
                    "duration": req.duration,
                    "time_mode": time_mode,
                }
            )
        except Exception as exc:
            # No phantom "queued" trade when the queue rejected it.
            runtime.trades_by_id.pop(client_order_id, None)
            try:
                runtime.trade_order.remove(client_order_id)
            except ValueError:
                pass
            raise HTTPException(status_code=503, detail=f"Trade queue full: {exc}")
        await runtime._broadcast_all({"type": "trade_update", "data": pending_record})
        return {
            "status": "queued",
            "client_order_id": client_order_id,
            "message": f"Order routed to Main Account: {req.asset} {req.direction.upper()}",
            "trade": pending_record,
        }

    @app.post("/api/account/mode", dependencies=[Depends(require_api_key)])
    async def api_account_mode(req: AccountModeRequest) -> dict[str, Any]:
        if not active_cfg.main_account.enabled:
            raise HTTPException(status_code=503, detail="Main Account worker is disabled")
        try:
            runtime.trade_queue.put_nowait({"cmd": "set_mode", "mode": req.mode})
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Trade queue full: {exc}")
        return {"status": "queued", "mode": req.mode}

    @app.websocket("/ws/chart")
    async def ws_chart(ws: WebSocket, api_key: str | None = Query(default=None)) -> None:
        expected = active_cfg.server.api_key
        if expected and (not api_key or not secrets.compare_digest(
                api_key.encode("utf-8", "ignore"), expected.encode("utf-8"))):
            await ws.close(code=4401)
            return

        if len(runtime.clients) >= 100:
            await ws.close(code=4429)
            return
        await ws.accept()
        all_assets = active_cfg.all_assets()
        default_asset = all_assets[0] if all_assets else "EURUSD_otc"
        sub = ClientSubscription(ws=ws, assets={default_asset}, period=active_cfg.default_period)
        runtime.clients[ws] = sub
        await runtime.send_snapshot(sub)

        try:
            while True:
                raw = await ws.receive_text()
                if len(raw) > 65536:
                    continue
                try:
                    msg = json_utils.loads(raw)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                action = str(msg.get("action", "")).lower()
                if action == "ping":
                    await runtime._send_text_safe(
                        ws, runtime._serialize({"type": "pong", "ts": time.time()})
                    )
                elif action == "subscribe":
                    assets = msg.get("assets")
                    if isinstance(assets, str):
                        assets = [assets]
                    if isinstance(assets, list) and assets:
                        known = set(active_cfg.all_assets())
                        clean = {a for a in assets[:20]
                                 if isinstance(a, str)
                                 and _ASSET_RE.match(a)
                                 and (not known or a in known)}
                        if clean:
                            sub.assets = clean
                    period = msg.get("period")
                    if period is not None:
                        try:
                            p_int = int(period)
                        except (TypeError, ValueError):
                            p_int = -1
                        if p_int in runtime.candles.timeframes:
                            sub.period = p_int
                    await runtime.send_snapshot(sub)
                elif action == "unsubscribe":
                    assets = msg.get("assets")
                    if isinstance(assets, list):
                        for a in assets[:20]:
                            if isinstance(a, str):
                                sub.assets.discard(a)
        except WebSocketDisconnect:
            pass
        finally:
            runtime.clients.pop(ws, None)

    return app


try:
    app = create_app()
except FileNotFoundError:
    # No hub_config.json yet: importing must not crash (and the
    # example config is never auto-loaded). run_hub.py reports
    # the missing config clearly and builds the app explicitly.
    logger.warning("No hub config found; app not created. "
                   "Copy hub_config.example.json to hub_config.json "
                   "or run with --mock.")
    app = None  # type: ignore[assignment]
