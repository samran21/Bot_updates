"""One-command launcher for the PyQuotex Multi-Account Realtime Hub.

Supports foreground mode AND silent detached background daemon mode
(Linux / macOS / Termux / Windows without popup window).

Examples:
    python run_hub.py --mock
    python run_hub.py --config hub_config.json --background
    python run_hub.py --status
    python run_hub.py --stop
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

LOG_DIR = Path("logs")
PID_FILE = LOG_DIR / "hub.pid"
LOG_FILE = LOG_DIR / "hub.log"


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _proc_start_time(pid: int) -> str | None:
    """Process start identity (guards against PID reuse)."""
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as fh:
            # field 22 (starttime); comm may contain spaces/parens
            return fh.read().rsplit(")", 1)[1].split()[19]
    except Exception:
        pass
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            handle = kernel32.OpenProcess(0x1000, False, pid)
            if not handle:
                return None
            try:
                creation = wintypes.FILETIME()
                exit_t, kernel_t, user_t = (wintypes.FILETIME(),
                                            wintypes.FILETIME(),
                                            wintypes.FILETIME())
                if kernel32.GetProcessTimes(
                        handle, ctypes.byref(creation),
                        ctypes.byref(exit_t), ctypes.byref(kernel_t),
                        ctypes.byref(user_t)):
                    return str((creation.dwHighDateTime << 32)
                               | creation.dwLowDateTime)
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return None
    return None


def _proc_cmdline(pid: int) -> str | None:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            return fh.read().replace(b"\x00", b" ").decode(
                "utf-8", "replace")
    except Exception:
        return None


def _read_pid_record() -> dict | None:
    if not PID_FILE.exists():
        return None
    try:
        raw = PID_FILE.read_text(encoding="utf-8").strip()
    except Exception:
        return None
    try:
        data = json.loads(raw)
        if isinstance(data, dict) and int(data.get("pid", 0)) > 0:
            return data
    except Exception:
        pass
    try:  # legacy plain-pid file
        return {"pid": int(raw)}
    except Exception:
        return None


def _read_pid() -> int | None:
    rec = _read_pid_record()
    return int(rec["pid"]) if rec else None


def _verified_hub_pid() -> int | None:
    """PID only if it is still *our* hub, not a recycled PID."""
    rec = _read_pid_record()
    if not rec:
        return None
    pid = int(rec["pid"])
    if not _pid_is_alive(pid):
        return None
    recorded_start = rec.get("start_time")
    if recorded_start is not None:
        current_start = _proc_start_time(pid)
        if current_start is None or str(current_start) != str(recorded_start):
            return None
        return pid
    # Legacy record without start identity: require the command
    # line to look like this launcher before signalling anything.
    cmdline = _proc_cmdline(pid)
    if cmdline and "run_hub" in cmdline:
        return pid
    return None


def _write_pid_record(pid: int) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    start_time = None
    for _ in range(20):
        start_time = _proc_start_time(pid)
        if start_time is not None or not _pid_is_alive(pid):
            break
        time.sleep(0.05)
    PID_FILE.write_text(json.dumps(
        {"pid": pid, "start_time": start_time,
         "created_at": time.time()}), encoding="utf-8")


def _handle_status() -> int:
    pid = _verified_hub_pid()
    if pid:
        print(f"Hub is RUNNING in background (PID={pid}) | log={LOG_FILE}")
        return 0
    print("Hub is NOT running.")
    return 1


def _handle_stop() -> int:
    rec = _read_pid_record()
    if not rec or not _pid_is_alive(int(rec["pid"])):
        print("Hub is not running.")
        PID_FILE.unlink(missing_ok=True)
        return 0
    pid = _verified_hub_pid()
    if pid is None:
        print(f"Refusing to signal PID {rec['pid']}: cannot verify it "
              "is the hub (possible PID reuse). Remove logs/hub.pid "
              "manually if it is stale.")
        return 1
    try:
        os.kill(pid, signal.SIGTERM)
    except Exception as exc:
        print(f"Failed to stop PID {pid}: {exc}")
        return 1
    deadline = time.time() + 10.0
    while time.time() < deadline and _verified_hub_pid() == pid:
        time.sleep(0.1)
    if _verified_hub_pid() == pid:
        try:
            os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))
        except Exception:
            pass
        deadline = time.time() + 5.0
        while time.time() < deadline and _pid_is_alive(pid):
            time.sleep(0.1)
    if _pid_is_alive(pid) and _verified_hub_pid() == pid:
        print(f"Hub (PID={pid}) did not stop.")
        return 1
    PID_FILE.unlink(missing_ok=True)
    print(f"Hub stopped (PID={pid}).")
    return 0


def _resolve_bind(args: argparse.Namespace) -> tuple[str, int]:
    host, port = "127.0.0.1", 8000
    cfg_path = args.config or ("hub_config.json"
                               if Path("hub_config.json").exists() else "")
    if cfg_path:
        try:
            server = json.loads(Path(cfg_path).read_text(
                encoding="utf-8")).get("server") or {}
            host = str(server.get("host") or host)
            port = int(server.get("port") or port)
        except Exception:
            pass
    if args.host:
        host = args.host
    if args.port:
        port = int(args.port)
    connect_host = "127.0.0.1" if host in {"0.0.0.0", "::", ""} else host
    return connect_host, port


def _wait_ready(proc: subprocess.Popen, host: str, port: int,
                timeout: float = 30.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return proc.poll() is None
        except OSError:
            time.sleep(0.25)
    return False


def _launch_background(args: argparse.Namespace) -> int:
    existing = _verified_hub_pid()
    if existing:
        print(f"Hub is already running in background (PID={existing}). Use --stop first.")
        return 0
    PID_FILE.unlink(missing_ok=True)

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, str(Path(__file__).resolve())]
    if args.config:
        cmd += ["--config", args.config]
    if args.host:
        cmd += ["--host", args.host]
    if args.port:
        cmd += ["--port", str(args.port)]
    if args.mock:
        cmd += ["--mock"]
    # The API key travels via the environment, never argv (argv is
    # visible to every local user via ps / /proc/<pid>/cmdline).
    cmd += ["--log-level", args.log_level, "--_daemon-child"]
    env = dict(os.environ)
    if args.api_key:
        env["HUB_API_KEY"] = args.api_key

    popen_kwargs: dict[str, object] = {
        "stdin": subprocess.DEVNULL,
        "close_fds": True,
        "env": env,
    }
    if os.name == "nt":
        creationflags = getattr(subprocess, "DETACHED_PROCESS", 0) | getattr(
            subprocess, "CREATE_NO_WINDOW", 0
        )
        popen_kwargs["creationflags"] = creationflags
    else:
        popen_kwargs["start_new_session"] = True

    with open(LOG_FILE, "a", encoding="utf-8") as log_fh:
        proc = subprocess.Popen(cmd, stdout=log_fh, stderr=log_fh, **popen_kwargs)

    _write_pid_record(proc.pid)
    host, port = _resolve_bind(args)
    if not _wait_ready(proc, host, port):
        alive = proc.poll() is None
        if alive:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
        PID_FILE.unlink(missing_ok=True)
        print(f"Hub failed to become ready on {host}:{port} "
              f"(exit={proc.poll()}); see {LOG_FILE}")
        return 1
    print(f"Hub started in background (PID={proc.pid}, "
          f"http://{host}:{port}) | logs: {LOG_FILE}")
    return 0

def main() -> None:
    parser = argparse.ArgumentParser(description="Run PyQuotex Multi-Account Realtime Hub")
    parser.add_argument("--config", default="", help="Path to hub_config.json")
    parser.add_argument("--host", default="", help="Bind host override (default: from config / 127.0.0.1)")
    parser.add_argument("--port", type=int, default=0, help="Bind port override (default: from config / 8000)")
    parser.add_argument("--mock", action="store_true", help="Run with simulated multi-account feeds & main trader")
    parser.add_argument("--api-key", default=os.environ.get("HUB_API_KEY", ""), help="Optional X-API-Key (prefer HUB_API_KEY env; passed to daemon via env, not argv)")
    parser.add_argument("--log-level", default="info", help="uvicorn log level")
    parser.add_argument("--background", action="store_true", help="Run detached silently in the background")
    parser.add_argument("--status", action="store_true", help="Check background hub status")
    parser.add_argument("--stop", action="store_true", help="Stop background hub process")
    parser.add_argument("--_daemon-child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.status:
        sys.exit(_handle_status())
    if args.stop:
        sys.exit(_handle_stop())
    if args.background and not args._daemon_child:
        sys.exit(_launch_background(args))

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    if args.mock:
        os.environ["MOCK_MODE"] = "1"
    if args.config:
        os.environ["HUB_CONFIG"] = args.config
    if args.host:
        os.environ["HUB_HOST"] = args.host
    if args.port:
        os.environ["HUB_PORT"] = str(args.port)
    if args.api_key:
        os.environ["HUB_API_KEY"] = args.api_key

    import uvicorn
    from realtime_hub.config import load_hub_config
    from realtime_hub.server import create_app

    cfg = load_hub_config(path=args.config or None, mock=True if args.mock else None)
    if cfg.server.host in {"0.0.0.0", "::"} and not cfg.server.api_key \
            and not cfg.mock_mode:
        print("WARNING: binding all interfaces without an API key; "
              "anyone on the network can place trades. Set "
              "server.api_key or HUB_API_KEY.")
    try:
        uvicorn.run(
            create_app(cfg),
            host=cfg.server.host,
            port=cfg.server.port,
            log_level=args.log_level.lower(),
            ws="websockets",
        )
    finally:
        if args._daemon_child and _read_pid() == os.getpid():
            PID_FILE.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
