import configparser
import getpass
import time
import json
import os
import sys
import tempfile
import re
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from fake_useragent import UserAgent

USER_AGENT = "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/119.0"

base_dir = Path.cwd()


def _resolve_config_path() -> Path:
    """Config path resolved at call time (cwd may change after import).

    Honors ``PYQUOTEX_CONFIG``; otherwise ``<cwd>/settings/config.ini``.
    """
    env_override = os.environ.get("PYQUOTEX_CONFIG", "").strip()
    if env_override:
        return Path(env_override)
    return Path.cwd() / "settings" / "config.ini"


# Back-compat snapshot for any external reader; functions below always
# re-resolve so a changed cwd / env override is honoured.
config_path = _resolve_config_path()
config = configparser.ConfigParser(interpolation=None)

session_lock = threading.Lock()


def _resolve_session_file() -> Path:
    """Resolve session file path.

    Honors ``PYQUOTEX_SESSION_FILE`` so parallel multi-account worker
    processes can isolate their session files cleanly.
    """
    env_override = os.environ.get("PYQUOTEX_SESSION_FILE", "").strip()
    if env_override:
        return Path(env_override)
    return Path(resource_path("session.json"))


@contextmanager
def _cross_process_lock(target_file: Path) -> Iterator[None]:
    """Acquire a best-effort cross-process advisory file lock."""
    target_file.parent.mkdir(exist_ok=True, parents=True)
    lock_path = target_file.with_suffix(target_file.suffix + ".lock")
    fh = open(lock_path, "a+", encoding="utf-8")
    try:
        try:
            import fcntl  # POSIX

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        except ImportError:
            try:
                import msvcrt  # Windows

                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_LOCK, 1)
            except Exception:
                pass
        except Exception:
            pass
        yield
    finally:
        try:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except ImportError:
            try:
                import msvcrt

                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            except Exception:
                pass
        except Exception:
            pass
        fh.close()


def _atomic_write_json(target_file: Path, payload: dict[str, Any]) -> None:
    """Atomically write JSON so concurrent readers never observe partial data."""
    target_file.parent.mkdir(exist_ok=True, parents=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target_file.parent),
        prefix=target_file.stem + "_",
        suffix=".tmp",
    )
    try:
        os.fchmod(fd, 0o600)  # session holds cookies/tokens
        with os.fdopen(fd, "w", encoding="utf-8") as tmp_fh:
            json.dump(payload, tmp_fh, indent=4)
            tmp_fh.flush()
            os.fsync(tmp_fh.fileno())
        os.replace(tmp_name, target_file)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _read_config(path: Path) -> configparser.ConfigParser:
    """Fresh parser each call: never serve stale cached values."""
    parser = configparser.ConfigParser(interpolation=None)
    if path.exists():
        try:
            os.chmod(path, 0o600)  # contains a plaintext password
        except OSError:
            pass
        parser.read(path, encoding="utf-8")
    return parser


def credentials() -> tuple[str, str]:
    """Get or prompt for user credentials from config file.

    The password prompt uses getpass (no echo) and the file is
    created mode 0600. It is still plaintext on disk by design of
    this config format; keep the file private.
    """
    path = _resolve_config_path()
    if not path.exists():
        path.parent.mkdir(exist_ok=True, parents=True)
        email_in = input("Enter your account email: ").strip()
        password_in = getpass.getpass("Enter your account password: ")
        text_settings = f"[settings]\nemail={email_in}\npassword={password_in}\n"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text_settings)

    parser = _read_config(path)
    email = parser.get("settings", "email", fallback="").strip()
    password = parser.get("settings", "password", fallback="")

    if not email or not password:
        print("Email and password cannot be left blank...")
        sys.exit(2)

    return email, password


def host() -> str:
    """Get the broker host configured in settings/config.ini."""
    path = _resolve_config_path()
    if not path.exists():
        return "qxbroker.com"
    parser = _read_config(path)
    host_value = parser.get("settings", "host", fallback="qxbroker.com").strip()
    # Hostname only: reject scheme/path/port injection from config.
    if not re.fullmatch(r"[A-Za-z0-9.-]+", host_value or ""):
        return "qxbroker.com"
    return host_value


def resource_path(relative_path: str | Path) -> Path:
    """Get absolute path to resource, works for dev and for PyInstaller"""
    global base_dir
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        base_dir = Path(sys._MEIPASS)
    return base_dir / relative_path



def _load_all_sessions(output_file: Path) -> dict[str, Any]:
    """Load session map; a corrupt file is backed up, never wiped.

    Previously a JSON error silently became ``{}`` and the next write
    destroyed every other account's saved session.
    """
    if not output_file.exists():
        output_file.parent.mkdir(exist_ok=True, parents=True)
        return {}
    try:
        data = json.loads(output_file.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("session file is not an object")
        return data
    except (json.JSONDecodeError, OSError, ValueError):
        backup = output_file.with_name(
            f"{output_file.name}.corrupt-{int(time.time())}")
        try:
            os.replace(output_file, backup)
        except OSError:
            pass
        return {}


def load_session(email: str, user_agent: str | None = None) -> dict[str, Any]:
    """Load session data for a specific email (thread- and process-safe)."""
    if user_agent is None:
        user_agent = UserAgent().random

    output_file = _resolve_session_file()
    with session_lock, _cross_process_lock(output_file):
        all_sessions = _load_all_sessions(output_file)

        if email not in all_sessions or not isinstance(all_sessions.get(email), dict):
            all_sessions[email] = {"cookies": None, "token": None, "user_agent": user_agent}
            _atomic_write_json(output_file, all_sessions)

        return dict(all_sessions[email])


def update_session(email: str, d: dict[str, Any]) -> dict[str, Any]:
    """Update and persist session data for a specific email (atomic & locked)."""
    output_file = _resolve_session_file()
    with session_lock, _cross_process_lock(output_file):
        current_sessions = _load_all_sessions(output_file)

        current_sessions[email] = d
        _atomic_write_json(output_file, current_sessions)
        return dict(current_sessions[email])
