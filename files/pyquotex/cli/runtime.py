"""CLI runtime helpers: connection retry, OTP prompt, demo detection."""

import argparse
import asyncio
import getpass
import sys

from rich.markup import escape as _escape_markup

from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn

from pyquotex.stable_api import Quotex

console = Console()

# Global to track current progress for OTP handling
current_progress: Progress | None = None


async def on_otp(message: str) -> str:
    """OTP prompt: getpass (no echo), off the event loop, markup-escaped."""
    prompt = f"🔐 {message}"
    if current_progress:
        current_progress.stop()
        try:
            return (await asyncio.to_thread(getpass.getpass, prompt)).strip()
        finally:
            current_progress.start()
    return (await asyncio.to_thread(getpass.getpass, prompt)).strip()


# Login failures retrying cannot fix (and may lock the account).
_NON_RETRYABLE_PREFIXES = (
    "auth_failed", "captcha_required", "otp_required",
    "rate_limited", "blocked",
)


def confirm_live(args: argparse.Namespace, action: str) -> None:
    """Require explicit confirmation before a LIVE-money action.

    Skipped on demo or with --yes. Exits 2 when not confirmed, so a
    stray --live can never silently place a real trade.
    """
    if _is_demo(args) or getattr(args, "yes", False):
        return
    console.print(
        f"[bold red]⚠ LIVE account:[/] about to {action} with real money.")
    answer = input("Type LIVE to confirm: ").strip()
    if answer != "LIVE":
        console.print("[yellow]Aborted — not confirmed.[/]")
        sys.exit(2)


async def connect_with_retry(
        client: Quotex,
        is_demo: bool,
        max_attempts: int = 5,
) -> bool:
    """Connect with backoff; non-retryable login failures stop at once.

    Raises SystemExit(1) after exhausting attempts so CLI commands
    exit non-zero instead of reporting success. An already-connected
    client in the wrong account mode is switched, never silently
    kept in the previous (possibly live) mode.
    """
    if await client.check_connect():
        want_demo = 1 if is_demo else 0
        if int(getattr(client, "account_is_demo", want_demo)) != want_demo:
            await client.change_account("PRACTICE" if is_demo else "REAL")
            if int(getattr(client, "account_is_demo", want_demo)) != want_demo:
                console.print("[bold red]✗ Account mode switch failed.[/]")
                sys.exit(1)
        return True

    delay = 1.0
    for attempt in range(1, max_attempts + 1):
        with Progress(
                SpinnerColumn(),
                TextColumn(f"[cyan]Connecting (attempt {attempt}/{max_attempts})…"),
                transient=True,
                console=console,
        ) as prog:
            global current_progress
            current_progress = prog
            prog.add_task("connect")
            client.account_is_demo = 1 if is_demo else 0
            try:
                check, reason = await client.connect()
            finally:
                current_progress = None

        if check:
            console.print(f"[bold green]✓[/] Connected — {_escape_markup(str(reason))}")
            return True

        if str(reason).startswith(_NON_RETRYABLE_PREFIXES):
            console.print(
                f"[bold red]✗ Connection failed (not retrying):[/] "
                f"{_escape_markup(str(reason))}")
            sys.exit(1)
        if attempt < max_attempts:
            console.print(
                f"[yellow]⚠ Connection failed:[/] "
                f"{_escape_markup(str(reason))}. Retrying in {delay:.0f}s…")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)

    console.print("[bold red]✗ Could not connect after maximum attempts.[/]")
    sys.exit(1)


def _is_demo(args: argparse.Namespace) -> bool:
    if hasattr(args, "live") and args.live:
        return False
    return True
