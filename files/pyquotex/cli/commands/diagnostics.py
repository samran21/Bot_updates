"""Diagnostics CLI command handlers."""

import argparse
import asyncio
import sys
import time
from typing import Any, Awaitable, Callable

from rich.console import Console
from rich.markup import escape as _escape_markup

from pyquotex.cli.runtime import connect_with_retry
from pyquotex.stable_api import Quotex

console = Console()


async def cmd_test_all(client: Quotex, args: argparse.Namespace) -> None:
    """Run a quick smoke-test of every major API method.

    Exits 1 if any check fails. Each coroutine is created lazily
    inside its test so a failure cannot leave un-awaited coroutines,
    and server-supplied text is markup-escaped.
    """
    console.rule("[bold cyan]PyQuotex — test-all[/]")
    passed = 0
    failed = 0

    async def _test(name: str, make_coro: Callable[[], Awaitable[Any]]) -> None:
        nonlocal passed, failed
        try:
            result = await make_coro()
            console.print(
                f"  [green]✓[/] {name}: {_escape_markup(str(result)[:80])}")
            passed += 1
        except Exception as e:
            console.print(f"  [red]✗[/] {name}: {_escape_markup(str(e))}")
            failed += 1

    async def _sync(fn: Callable[[], Any]) -> Any:
        return fn()

    if not await connect_with_retry(client, True):
        sys.exit(1)

    try:
        await client.get_all_assets()
    except Exception as e:
        console.print(f"  [red]✗[/] get_all_assets: {_escape_markup(str(e))}")
        failed += 1

    await _test("get_profile", lambda: client.get_profile())
    await _test("get_balance", lambda: client.get_balance())
    await _test("get_server_time", lambda: client.get_server_time())
    await _test("get_all_asset_name", lambda: _sync(client.get_all_asset_name))
    await _test("get_payment (sync)", lambda: _sync(client.get_payment))
    await _test("get_payout_by_asset EURUSD",
                lambda: _sync(lambda: client.get_payout_by_asset("EURUSD")))
    await _test("get_candles EURUSD 60s",
                lambda: client.get_candles("EURUSD", time.time(), 3600, 60))
    await _test("get_candle_v2 EURUSD", lambda: client.get_candle_v2("EURUSD", 60))
    await _test(
        "get_historical_candles EURUSD 1h",
        lambda: client.get_historical_candles(
            "EURUSD", amount_of_seconds=3600, period=60, max_workers=2),
    )
    await _test("get_realtime_price EURUSD",
                lambda: client.start_realtime_price("EURUSD", 60))
    await _test("get_realtime_sentiment EURUSD",
                lambda: client.start_realtime_sentiment("EURUSD", 60))
    await _test("get_trader_history demo p1", lambda: client.get_trader_history(1, 1))
    await _test(
        "calculate_indicator RSI",
        lambda: client.calculate_indicator(
            "EURUSD", "RSI", {"period": 14}, timeframe=60),
    )
    # Stop streams the diagnostics started so nothing leaks past exit.
    try:
        await client.stop_candles_stream("EURUSD")
    except Exception:
        pass

    console.rule()
    color = "green" if failed == 0 else "yellow"
    console.print(f"[bold {color}]Results: {passed} passed, {failed} failed[/]")
    if failed:
        sys.exit(1)
