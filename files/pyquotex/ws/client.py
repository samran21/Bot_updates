"""Async WebSocket client for the Quotex API using curl_cffi.

Resilience layer
----------------
The client supports automatic reconnect with exponential backoff and a
stale-connection watchdog. Both are governed by
:class:`pyquotex.types.ReconnectPolicy`; pass ``ReconnectPolicy(enabled=False)``
to restore the original single-connection behavior.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any

from curl_cffi.requests import CurlWsFlag

from pyquotex.global_value import AuthStatus, WebsocketStatus
from pyquotex.qxtypes import ReconnectPolicy

logger = logging.getLogger(__name__)

_SECRET_RE = re.compile(
    r"(?i)((?:session|ssid|token|password|cookie|authorization)"
    r"[\"']?\s*[:=]\s*[\"']?)[^\"',\s}\]]+"
)


def redact_frame(data: Any) -> str:
    """Log-safe rendering of a frame: credentials never reach logs.

    Authorization frames carry the session SSID; the old send path
    debug-logged every frame verbatim.
    """
    text = data.decode("utf-8", "ignore") if isinstance(data, bytes) else str(data)
    if "authorization" in text:
        return '42["authorization",<redacted>]'
    return _SECRET_RE.sub(r"\1<redacted>", text)[:300]


class WebsocketClient:
    """Pure-async WebSocket client with optional auto-reconnect."""

    def __init__(
        self,
        api: Any,
        reconnect_policy: ReconnectPolicy | None = None,
    ) -> None:
        """Initialize the WebSocket client.

        Args:
            api: The :class:`QuotexAPI` instance this client belongs to.
            reconnect_policy: Resilience configuration. Defaults to
                :class:`ReconnectPolicy` with auto-reconnect enabled.
        """
        self.api = api
        self.state = api.state
        self.policy = reconnect_policy or ReconnectPolicy()
        self._ws: Any = None
        self._closing = False
        self._watchdog_task: asyncio.Task[None] | None = None
        self._replay_task: asyncio.Task[None] | None = None
        self._run_task: asyncio.Task[None] | None = None
        # Serializes actual frame writes. Priority sends may jump the
        # API-level queue, but two frames must never be written to the
        # socket concurrently (interleaving/corruption).
        self._send_lock = asyncio.Lock()
        self._close_event = asyncio.Event()
        # Counter of successful opens; the very first open does NOT
        # replay subscriptions (there are none yet).
        self._open_count = 0
        self._generation = 0
        self._connected_at = 0.0

    @property
    def wss(self) -> "WebsocketClient":
        """Returns the low-level WebSocket wrapper (self)."""
        return self

    async def _send_locked(self, data: str | bytes) -> None:
        ws = self._ws
        if not ws or getattr(ws, "closed", False):
            raise ConnectionError("websocket not connected")
        async with self._send_lock:
            # Socket may have been recycled while waiting for the lock;
            # never write an old generation's frame to a new socket
            # silently — the caller decides whether to resend.
            if self._ws is not ws or getattr(ws, "closed", False):
                raise ConnectionError("websocket changed while sending")
            if isinstance(data, str):
                await ws.send(data.encode("utf-8"), flags=CurlWsFlag.TEXT)
            else:
                await ws.send(data, flags=CurlWsFlag.BINARY)
        logger.debug("Sent: %s", redact_frame(data))

    async def send(self, data: str | bytes) -> None:
        """Send a frame, raising ConnectionError if it cannot go out.

        Previously a closed socket silently swallowed frames, so
        subscriptions/orders vanished while callers believed they had
        been sent.
        """
        try:
            await self._send_locked(data)
        except ConnectionError:
            raise
        except Exception as e:
            raise ConnectionError(str(e) or "websocket send failed") from e

    async def send_strict(self, data: str | bytes) -> None:
        """Trade frame send: fail ho to ConnectionError foran."""
        await self.send(data)

    async def run_forever(
            self,
            url: str,
            extra_headers: dict[str, str] | None = None,
            ssl: Any = None,
            **kwargs: Any,
    ) -> None:
        """Connect to the WebSocket and stay connected."""
        if self._run_task is not None and not self._run_task.done() \
                and self._run_task is not asyncio.current_task():
            # Connect race: a second run_forever would open a zombie
            # socket fighting the first over shared api state.
            logger.warning("WebSocket run_forever already running; ignoring")
            await asyncio.shield(self._run_task)
            return
        self._run_task = asyncio.current_task()  # type: ignore[assignment]
        self._closing = False
        self._close_event.clear()
        attempt = 0
        try:
            while not self._closing:
                connected_at = time.monotonic()
                try:
                    await self._connect_once(url, extra_headers, ssl)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error("WebSocket error: %s", redact_frame(e))
                    self.api._on_error(e)
                if self._closing or not self.policy.enabled:
                    return
                # Only a connection that actually lived (and got a
                # chance to authenticate) resets backoff. A clean but
                # immediate server close previously reset attempt=0
                # and reconnected every base_delay forever (storm),
                # also defeating max_attempts.
                lived = time.monotonic() - connected_at
                if lived >= 30.0:
                    attempt = 0
                if self.policy.max_attempts and \
                        attempt >= self.policy.max_attempts:
                    logger.error(
                        "WebSocket auto-reconnect giving up after %d attempts",
                        attempt,
                    )
                    return
                delay = min(
                    self.policy.max_delay,
                    self.policy.base_delay * (2 ** min(attempt, 30)),
                )
                logger.info("WebSocket reconnecting (attempt #%d)", attempt + 1)
                attempt += 1
                # Interruptible backoff: close() during the sleep must
                # stop the reconnect, not merely delay it.
                try:
                    await asyncio.wait_for(
                        self._close_event.wait(), timeout=max(0.0, delay))
                    return  # close() requested
                except asyncio.TimeoutError:
                    pass
        finally:
            if self._run_task is asyncio.current_task():
                self._run_task = None

    async def _connect_once(
            self,
            url: str,
            extra_headers: dict[str, str] | None,
            ssl: Any,
    ) -> None:
        """One ``connect()`` cycle. Returns when the connection ends."""
        headers = extra_headers or {}
        session = getattr(self.api.browser, "_client", None)
        if session is None or getattr(session, "_closed", False) is True:
            session = await self.api.browser.ensure_client()

        ws = await session.ws_connect(url, headers=headers)
        self._ws = ws
        self._generation += 1
        generation = self._generation
        self._connected_at = time.monotonic()
        # Fresh socket, fresh rx clock: heartbeat/watchdog must not
        # judge the new socket by the previous socket's last frame.
        self.api.last_message_at = self._connected_at
        self.api.last_rx_ts = self._connected_at
        close_notified = False
        try:
            await self.api._on_open()
            self._open_count += 1
            if self._open_count > 1:
                if self._replay_task and not self._replay_task.done():
                    self._replay_task.cancel()
                self._replay_task = asyncio.create_task(
                    self._replay_subscriptions(generation))
            self._start_watchdog(generation)
            while not self._closing and self._generation == generation:
                msg, flags = await ws.recv()
                if not msg and getattr(ws, "closed", False):
                    break
                if msg:
                    await self.api._on_message(msg)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if not self._closing:
                close_notified = True
                self._handle_close_exception(e)
        finally:
            self._stop_watchdog()
            if self._replay_task and not self._replay_task.done() \
                    and self._generation == generation:
                self._replay_task.cancel()
                self._replay_task = None
            if self._ws is ws:
                self._ws = None
            if not getattr(ws, "closed", False):
                try:
                    await ws.close()
                except Exception:
                    pass
            if not self._closing and not close_notified:
                # Clean close also needs state cleanup (auth/heartbeat/
                # pending waiters); previously only exceptions did.
                try:
                    self.api._on_close(1000, "connection closed")
                except Exception:
                    pass

    def _handle_close_exception(self, exc: Exception) -> None:
        logger.info("WebSocket closed: reason=%s", redact_frame(exc))
        self.api._on_close(1006, str(exc))

    # ------------------------------------------------------------------
    # Stale-connection watchdog
    # ------------------------------------------------------------------
    def _start_watchdog(self, generation: int | None = None) -> None:
        if self.policy.stale_timeout <= 0:
            return
        self._stop_watchdog()
        self._watchdog_task = asyncio.create_task(
            self._watchdog_loop(generation))

    def _stop_watchdog(self) -> None:
        if self._watchdog_task and not self._watchdog_task.done():
            self._watchdog_task.cancel()
        self._watchdog_task = None

    async def _watchdog_loop(self, generation: int | None = None) -> None:
        timeout = self.policy.stale_timeout
        ws = self._ws
        try:
            while ws is not None and self._ws is ws \
                    and not getattr(ws, "closed", False):
                await asyncio.sleep(min(timeout / 3.0, 10.0))
                if self._ws is not ws:
                    return
                # last_message_at is reset on connect, so a fresh
                # socket is never recycled for the old one's silence.
                silent_for = time.monotonic() - float(
                    getattr(self.api, "last_message_at", 0) or 0)
                if silent_for > timeout:
                    logger.warning(
                        "WebSocket idle for %.1fs (>%ds); recycling.",
                        silent_for,
                        timeout,
                    )
                    try:
                        await ws.close()
                    except Exception:
                        pass
                    return
        except asyncio.CancelledError:
            pass

    # ------------------------------------------------------------------
    # Subscription replay after reconnect
    # ------------------------------------------------------------------
    async def _replay_subscriptions(
            self, generation: int | None = None) -> None:
        """Re-issue tracked subscriptions after reconnect, once authorized.

        If authorization never arrives, nothing is replayed on the
        unauthenticated socket (frames would be dropped by the broker
        while local state claimed the streams were live).
        """
        for _ in range(200):  # ~10 s
            if self._closing or (generation is not None
                                 and generation != self._generation):
                return
            if (self.state.status == WebsocketStatus.CONNECTED
                    and self.state.auth_status
                    == AuthStatus.AUTHENTICATED):
                break
            if self.state.auth_status == AuthStatus.FAILED:
                logger.warning(
                    "Subscription replay skipped: authorization failed")
                return
            await asyncio.sleep(0.05)
        else:
            logger.warning(
                "Subscription replay skipped: not authenticated")
            return

        subs = list(getattr(self.api, "_subscriptions", {}).values())
        for sub in subs:
            if self._closing or (generation is not None
                                 and generation != self._generation):
                return
            try:
                await self._replay_one(sub)
            except Exception as e:
                logger.warning(
                    "Failed to replay subscription kind=%s asset=%s: %s",
                    sub.kind,
                    sub.asset,
                    redact_frame(e),
                )

    async def _replay_one(self, sub: Any) -> None:
        api = self.api
        if sub.kind == "candle":
            await api.subscribe_realtime_candle(sub.asset, sub.period or 0)
            await api.chart_notification(sub.asset)
            await api.follow_candle(sub.asset)
        elif sub.kind == "candle_all_size":
            await api.subscribe_all_size(sub.asset)
        elif sub.kind == "mood":
            instrument = sub.extra.get("instrument", "turbo-option")
            await api.subscribe_Traders_mood(sub.asset, instrument)
        elif sub.kind == "realtime_price":
            await api.subscribe_realtime_candle(sub.asset, sub.period or 0)
        elif sub.kind == "signals":
            await api.signals_subscribe()

    async def close(self) -> None:
        """Close the websocket gracefully and stop auto-reconnect."""
        self._closing = True
        self._close_event.set()
        self.policy = ReconnectPolicy(enabled=False)
        self._stop_watchdog()
        if self._replay_task and not self._replay_task.done():
            self._replay_task.cancel()
        self._replay_task = None
        ws, self._ws = self._ws, None
        if ws and not getattr(ws, "closed", False):
            try:
                await ws.close()
            except Exception:
                pass

    def is_alive(self) -> bool:
        """Return True iff the underlying socket is currently OPEN."""
        return self._ws is not None and not getattr(self._ws, "closed", False)
