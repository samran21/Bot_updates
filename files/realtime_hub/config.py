"""Configuration models and loader for the PyQuotex Realtime Hub."""

from __future__ import annotations

import json
import math
import os
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from pyquotex.network.stealth import DEFAULT_HOST_FALLBACKS, normalize_proxies


@dataclass(slots=True)
class ServerConfig:
    host: str = "127.0.0.1"
    port: int = 8000
    api_key: str = ""
    cors_origins: list[str] = field(default_factory=list)
    broadcast_interval_ms: int = 16
    client_send_timeout_s: float = 0.25


@dataclass(slots=True)
class StrategyConfig:
    ema_fast: int = 5
    ema_slow: int = 13
    rsi_period: int = 7
    rsi_call_max: float = 68.0
    rsi_put_min: float = 32.0
    cooldown_seconds: float = 25.0
    periods: list[int] = field(default_factory=lambda: [15, 60])


@dataclass(slots=True)
class FeedAccountConfig:
    id: str
    email: str = ""
    password: str = ""
    mode: str = "PRACTICE"
    assets: list[str] = field(default_factory=list)
    subscribe_signals: bool = True
    session_file: str = ""
    session_only: bool = False
    browser_profile: str = "auto"
    ssid: str = ""
    cookies: str = ""
    user_agent: str = ""
    proxies: dict[str, str] | str | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        if not data["session_file"]:
            data["session_file"] = f"sessions/feed_{self.id}.json"
        data["proxies"] = normalize_proxies(self.proxies)
        return data


@dataclass(slots=True)
class MainAccountConfig:
    enabled: bool = True
    email: str = ""
    password: str = ""
    mode: str = "PRACTICE"
    time_mode: str = "TIME"
    min_amount: float = 1.0
    max_amount: float = 500.0
    session_file: str = "sessions/main_account.json"
    session_only: bool = False
    browser_profile: str = "auto"
    ssid: str = ""
    cookies: str = ""
    user_agent: str = ""
    proxies: dict[str, str] | str | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["proxies"] = normalize_proxies(self.proxies)
        return data


@dataclass(slots=True)
class HubConfig:
    host: str = "qxbroker.com"
    host_fallbacks: list[str] = field(default_factory=lambda: list(DEFAULT_HOST_FALLBACKS))
    lang: str = "en"
    server: ServerConfig = field(default_factory=ServerConfig)
    timeframes: list[int] = field(default_factory=lambda: [5, 10, 15, 30, 60, 120, 300])
    default_period: int = 60
    max_candles_per_tf: int = 300
    stale_feed_seconds: float = 8.0
    soft_pause_seconds: float = 12.0
    hard_pause_seconds: float = 28.0
    stagger_startup_seconds: float = 2.5
    enable_strategy_signals: bool = True
    strategy: StrategyConfig = field(default_factory=StrategyConfig)
    feed_accounts: list[FeedAccountConfig] = field(default_factory=list)
    main_account: MainAccountConfig = field(default_factory=MainAccountConfig)
    mock_mode: bool = False

    def ordered_hosts(self) -> list[str]:
        ordered: list[str] = []
        for h in [self.host, *self.host_fallbacks, *DEFAULT_HOST_FALLBACKS]:
            clean = str(h or "").strip()
            if clean and clean not in ordered:
                ordered.append(clean)
        return ordered

    def all_assets(self) -> list[str]:
        seen: dict[str, None] = {}
        for acc in self.feed_accounts:
            for asset in acc.assets:
                seen[asset] = None
        return list(seen.keys())

    def asset_feed_map(self) -> dict[str, list[str]]:
        mapping: dict[str, list[str]] = {}
        for acc in self.feed_accounts:
            for asset in acc.assets:
                mapping.setdefault(asset, []).append(acc.id)
        return mapping


_ASSET_RE = re.compile(r"^[A-Za-z0-9_./-]{2,32}$")
_FEED_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_HOST_RE = re.compile(
    r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$")


def _bad(field_name: str, want: str) -> ValueError:
    return ValueError(f"hub config: {field_name} must be {want}")


def _as_dict(value: Any, field_name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise _bad(field_name, "an object")
    return value


def _as_str(value: Any, field_name: str, default: str = "") -> str:
    if value is None:
        return default
    if not isinstance(value, str):
        raise _bad(field_name, "a string")
    return value


def _as_bool(value: Any, field_name: str, default: bool = False) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):  # "false" must not become True
        raise _bad(field_name, "true or false")
    return value


def _as_int(value: Any, field_name: str, default: int,
            lo: int | None = None, hi: int | None = None) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise _bad(field_name, "an integer")
    if lo is not None and value < lo:
        raise _bad(field_name, f">= {lo}")
    if hi is not None and value > hi:
        raise _bad(field_name, f"<= {hi}")
    return value


def _as_float(value: Any, field_name: str, default: float,
              lo: float | None = None, hi: float | None = None) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _bad(field_name, "a number")
    out = float(value)
    if not math.isfinite(out):
        raise _bad(field_name, "finite")
    if lo is not None and out < lo:
        raise _bad(field_name, f">= {lo}")
    if hi is not None and out > hi:
        raise _bad(field_name, f"<= {hi}")
    return out


def _as_str_list(value: Any, field_name: str,
                 default: list[str] | None = None) -> list[str]:
    if value is None:
        return list(default or [])
    if not isinstance(value, list) or not all(
            isinstance(v, str) for v in value):
        raise _bad(field_name, "a list of strings")
    return list(value)


def _as_int_list(value: Any, field_name: str,
                 default: list[int]) -> list[int]:
    if value is None:
        return list(default)
    if not isinstance(value, list):
        raise _bad(field_name, "a list of integers")
    return [_as_int(v, field_name, 0, lo=1, hi=86400) for v in value]


def _as_assets(value: Any, field_name: str) -> list[str]:
    out: list[str] = []
    for asset in _as_str_list(value, field_name):
        asset = asset.strip()
        if not _ASSET_RE.match(asset):
            raise _bad(field_name, "valid asset symbols")
        if asset not in out:
            out.append(asset)
    return out


def _as_proxies(value: Any, field_name: str) -> Any:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, dict) and all(
            isinstance(k, str) and isinstance(v, str)
            for k, v in value.items()):
        return dict(value)
    raise _bad(field_name, "a string, an object of strings, or null")


def _safe_session_file(value: Any, field_name: str, default: str) -> str:
    path = _as_str(value, field_name, default).strip() or default
    parts = re.split(r"[/\\]", path)
    if ".." in parts or "\x00" in path:
        raise _bad(field_name, "a path without '..' traversal")
    return path


def _as_mode(value: Any, field_name: str, default: str = "PRACTICE") -> str:
    mode = _as_str(value, field_name, default).strip().upper()
    if mode not in {"PRACTICE", "REAL"}:
        raise _bad(field_name, "PRACTICE or REAL")
    return mode


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def build_mock_config(
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
    api_key: str = "",
) -> HubConfig:
    """Return a ready-to-run simulation config with overlapping parallel feeds."""
    return HubConfig(
        host="qxbroker.com",
        host_fallbacks=list(DEFAULT_HOST_FALLBACKS),
        lang="en",
        server=ServerConfig(
            host=host,
            port=port,
            api_key=api_key,
            cors_origins=[],
            broadcast_interval_ms=16,
            client_send_timeout_s=0.25,
        ),
        timeframes=[5, 10, 15, 30, 60, 120, 300],
        default_period=60,
        max_candles_per_tf=300,
        stale_feed_seconds=6.0,
        soft_pause_seconds=12.0,
        hard_pause_seconds=28.0,
        stagger_startup_seconds=0.2,
        enable_strategy_signals=True,
        strategy=StrategyConfig(
            ema_fast=5,
            ema_slow=13,
            rsi_period=7,
            rsi_call_max=72.0,
            rsi_put_min=28.0,
            cooldown_seconds=18.0,
            periods=[5, 15, 60],
        ),
        feed_accounts=[
            FeedAccountConfig(
                id="feed_1",
                email="mock_feed_1@local",
                password="mock",
                assets=["EURUSD_otc", "GBPUSD_otc", "USDJPY_otc"],
                subscribe_signals=True,
                session_file="sessions/mock_feed_1.json",
                browser_profile="chrome124_win",
            ),
            FeedAccountConfig(
                id="feed_2",
                email="mock_feed_2@local",
                password="mock",
                assets=["EURUSD_otc", "USDJPY_otc", "EURJPY_otc", "AUDCAD_otc"],
                subscribe_signals=True,
                session_file="sessions/mock_feed_2.json",
                browser_profile="firefox133_win",
            ),
        ],
        main_account=MainAccountConfig(
            enabled=True,
            email="mock_main@local",
            password="mock",
            mode="PRACTICE",
            time_mode="TIME",
            min_amount=1.0,
            max_amount=1000.0,
            session_file="sessions/mock_main.json",
            browser_profile="safari17_mac",
        ),
        mock_mode=True,
    )


def _apply_env_overrides(cfg: HubConfig) -> HubConfig:
    if os.environ.get("QUOTEX_HOST"):
        cfg.host = os.environ["QUOTEX_HOST"].strip()
    if os.environ.get("HUB_HOST"):
        cfg.server.host = os.environ["HUB_HOST"].strip()
    if os.environ.get("HUB_PORT"):
        cfg.server.port = _as_int(
            int(os.environ["HUB_PORT"]), "HUB_PORT", 8000, 1, 65535)
    if "HUB_API_KEY" in os.environ:
        cfg.server.api_key = os.environ["HUB_API_KEY"].strip()
    if os.environ.get("MAIN_EMAIL"):
        cfg.main_account.email = os.environ["MAIN_EMAIL"].strip()
    if os.environ.get("MAIN_PASSWORD"):
        cfg.main_account.password = os.environ["MAIN_PASSWORD"]
    if os.environ.get("MAIN_MODE"):
        cfg.main_account.mode = _as_mode(os.environ["MAIN_MODE"], "MAIN_MODE")
    if os.environ.get("MAIN_SSID"):
        cfg.main_account.ssid = os.environ["MAIN_SSID"].strip()
    if os.environ.get("MAIN_COOKIES"):
        cfg.main_account.cookies = os.environ["MAIN_COOKIES"]
    if os.environ.get("MAIN_USER_AGENT"):
        cfg.main_account.user_agent = os.environ["MAIN_USER_AGENT"]
    if os.environ.get("MAIN_PROXY"):
        cfg.main_account.proxies = os.environ["MAIN_PROXY"].strip()
    if _env_bool("MOCK_MODE", False):
        cfg.mock_mode = True
    return cfg


def load_hub_config(path: str | Path | None = None, *, mock: bool | None = None) -> HubConfig:
    """Load hub configuration from JSON file and environment variables.

    Secure defaults: binds 127.0.0.1 with no CORS origins unless the
    config explicitly says otherwise, and the shipped example config
    is never auto-loaded for a live run (it contains placeholder
    credentials). Pass it explicitly only if you really mean it.
    """
    use_mock = _env_bool("MOCK_MODE", False) if mock is None else mock
    cfg_path_raw = str(path) if path else os.environ.get("HUB_CONFIG", "").strip()

    if use_mock and not cfg_path_raw:
        return _apply_env_overrides(build_mock_config())

    if cfg_path_raw:
        selected = Path(cfg_path_raw)
        if not selected.exists():
            raise FileNotFoundError(f"Hub config not found: {selected}")
    else:
        selected = Path("hub_config.json")
        if not selected.exists():
            if use_mock:
                return _apply_env_overrides(build_mock_config())
            raise FileNotFoundError(
                "No hub config file found. Copy hub_config.example.json to "
                "hub_config.json, edit it, or run with --mock."
            )

    raw = json.loads(selected.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise _bad("config root", "an object")
    srv_raw = _as_dict(raw.get("server"), "server")
    strat_raw = _as_dict(raw.get("strategy"), "strategy")
    main_raw = _as_dict(raw.get("main_account"), "main_account")
    feeds_raw = raw.get("feed_accounts") or []
    if not isinstance(feeds_raw, list):
        raise _bad("feed_accounts", "a list")

    server_cfg = ServerConfig(
        host=_as_str(srv_raw.get("host"), "server.host", "127.0.0.1").strip()
        or "127.0.0.1",
        port=_as_int(srv_raw.get("port"), "server.port", 8000, 1, 65535),
        api_key=_as_str(srv_raw.get("api_key"), "server.api_key"),
        cors_origins=_as_str_list(
            srv_raw.get("cors_origins"), "server.cors_origins"),
        broadcast_interval_ms=_as_int(
            srv_raw.get("broadcast_interval_ms"),
            "server.broadcast_interval_ms", 16, 8, 1000),
        client_send_timeout_s=_as_float(
            srv_raw.get("client_send_timeout_s"),
            "server.client_send_timeout_s", 0.25, 0.01, 30.0),
    )

    strategy_cfg = StrategyConfig(
        ema_fast=_as_int(strat_raw.get("ema_fast"), "strategy.ema_fast", 5, 1, 500),
        ema_slow=_as_int(strat_raw.get("ema_slow"), "strategy.ema_slow", 13, 1, 500),
        rsi_period=_as_int(strat_raw.get("rsi_period"), "strategy.rsi_period", 7, 1, 500),
        rsi_call_max=_as_float(strat_raw.get("rsi_call_max"), "strategy.rsi_call_max", 68.0, 0.0, 100.0),
        rsi_put_min=_as_float(strat_raw.get("rsi_put_min"), "strategy.rsi_put_min", 32.0, 0.0, 100.0),
        cooldown_seconds=_as_float(strat_raw.get("cooldown_seconds"), "strategy.cooldown_seconds", 25.0, 0.0),
        periods=_as_int_list(strat_raw.get("periods"), "strategy.periods", [15, 60]),
    )

    feed_accounts: list[FeedAccountConfig] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(feeds_raw):
        item = _as_dict(item, f"feed_accounts[{idx}]")
        fid = _as_str(item.get("id"), f"feed_accounts[{idx}].id",
                      f"feed_{idx + 1}").strip()
        if not _FEED_ID_RE.match(fid) or ".." in fid:
            raise _bad(f"feed_accounts[{idx}].id",
                       "letters/digits/._- (no path traversal)")
        if fid in seen_ids:
            raise _bad("feed_accounts", f"unique ids (duplicate {fid!r})")
        seen_ids.add(fid)
        feed_accounts.append(FeedAccountConfig(
            id=fid,
            email=_as_str(item.get("email"), f"feed_accounts[{idx}].email"),
            password=_as_str(item.get("password"), f"feed_accounts[{idx}].password"),
            mode=_as_mode(item.get("mode"), f"feed_accounts[{idx}].mode"),
            assets=_as_assets(item.get("assets"), f"feed_accounts[{idx}].assets"),
            subscribe_signals=_as_bool(
                item.get("subscribe_signals"),
                f"feed_accounts[{idx}].subscribe_signals", True),
            session_file=_safe_session_file(
                item.get("session_file"),
                f"feed_accounts[{idx}].session_file",
                f"sessions/feed_{fid}.json"),
            session_only=_as_bool(
                item.get("session_only"),
                f"feed_accounts[{idx}].session_only", False),
            browser_profile=_as_str(
                item.get("browser_profile"),
                f"feed_accounts[{idx}].browser_profile", "auto"),
            ssid=_as_str(item.get("ssid"), f"feed_accounts[{idx}].ssid"),
            cookies=_as_str(item.get("cookies"), f"feed_accounts[{idx}].cookies"),
            user_agent=_as_str(
                item.get("user_agent"), f"feed_accounts[{idx}].user_agent"),
            proxies=_as_proxies(
                item.get("proxies"), f"feed_accounts[{idx}].proxies"),
        ))

    min_amount = _as_float(main_raw.get("min_amount"), "main_account.min_amount", 1.0, 0.0)
    max_amount = _as_float(main_raw.get("max_amount"), "main_account.max_amount", 500.0, 0.0)
    if max_amount < min_amount:
        raise _bad("main_account.max_amount", ">= min_amount")
    time_mode = _as_str(main_raw.get("time_mode"), "main_account.time_mode", "TIME").strip().upper()
    if time_mode not in {"TIME", "TIMER"}:
        raise _bad("main_account.time_mode", "TIME or TIMER")
    main_account = MainAccountConfig(
        enabled=_as_bool(main_raw.get("enabled"), "main_account.enabled", True),
        email=_as_str(main_raw.get("email"), "main_account.email"),
        password=_as_str(main_raw.get("password"), "main_account.password"),
        mode=_as_mode(main_raw.get("mode"), "main_account.mode"),
        time_mode=time_mode,
        min_amount=min_amount,
        max_amount=max_amount,
        session_file=_safe_session_file(
            main_raw.get("session_file"), "main_account.session_file",
            "sessions/main_account.json"),
        session_only=_as_bool(main_raw.get("session_only"), "main_account.session_only", False),
        browser_profile=_as_str(main_raw.get("browser_profile"), "main_account.browser_profile", "auto"),
        ssid=_as_str(main_raw.get("ssid"), "main_account.ssid"),
        cookies=_as_str(main_raw.get("cookies"), "main_account.cookies"),
        user_agent=_as_str(main_raw.get("user_agent"), "main_account.user_agent"),
        proxies=_as_proxies(main_raw.get("proxies"), "main_account.proxies"),
    )

    timeframes = sorted(set(_as_int_list(
        raw.get("timeframes"), "timeframes", [5, 10, 15, 30, 60, 120, 300])))
    default_period = _as_int(raw.get("default_period"), "default_period", 60, 1, 86400)
    if default_period not in timeframes:
        timeframes.append(default_period)
        timeframes.sort()

    host = _as_str(raw.get("host"), "host", "qxbroker.com").strip()
    if not _HOST_RE.match(host):
        raise _bad("host", "a valid hostname")
    host_fallbacks = []
    for h in _as_str_list(raw.get("host_fallbacks"), "host_fallbacks",
                          list(DEFAULT_HOST_FALLBACKS)):
        h = h.strip()
        if h and _HOST_RE.match(h) and h not in host_fallbacks:
            host_fallbacks.append(h)

    cfg = HubConfig(
        host=host,
        host_fallbacks=host_fallbacks,
        lang=_as_str(raw.get("lang"), "lang", "en") or "en",
        server=server_cfg,
        timeframes=timeframes,
        default_period=default_period,
        max_candles_per_tf=max(50, _as_int(
            raw.get("max_candles_per_tf"), "max_candles_per_tf", 300, 1, 100000)),
        stale_feed_seconds=_as_float(raw.get("stale_feed_seconds"), "stale_feed_seconds", 8.0, 0.0),
        soft_pause_seconds=_as_float(raw.get("soft_pause_seconds"), "soft_pause_seconds", 12.0, 0.0),
        hard_pause_seconds=_as_float(raw.get("hard_pause_seconds"), "hard_pause_seconds", 28.0, 0.0),
        stagger_startup_seconds=_as_float(raw.get("stagger_startup_seconds"), "stagger_startup_seconds", 2.5, 0.0),
        enable_strategy_signals=_as_bool(raw.get("enable_strategy_signals"), "enable_strategy_signals", True),
        strategy=strategy_cfg,
        feed_accounts=feed_accounts,
        main_account=main_account,
        # A config file may itself declare mock_mode; honour it
        # instead of silently going live with placeholder accounts.
        mock_mode=use_mock or _as_bool(raw.get("mock_mode"), "mock_mode", False),
    )
    return _apply_env_overrides(cfg)
