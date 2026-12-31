"""In-app OTA update engine (Samran 2026-12-29).

Mechanic: yahan jo changing ho, sirf badli hui files ka chhota
bundle (~1-3 MB zip) banta hai. App ke andar "Update Available"
popup aata hai, user Update dabata hai, bundle app ke andar hi
download hota hai, SHA-256 verify hota hai, files atomically
apply ho jati hain aur page reload ho jata hai. Poori APK
dobara download/install nahi karni padti.

Safety:
- Bundle pehle DATA_DIR/ota/<version>/ me extract hota hai
  (Zip-Slip protection), index.html + SHA-256 verify ke baad hi
  apply hota hai. Corrupt download kabhi activate nahi hota.
- Apply se pehle maujooda files ka backup DATA_DIR/ota/backup/
  me banta hai. Nayi version pending_confirm rehti hai; app
  saaf boot ho kar confirm na kare aur 2 boot fail ho jayen to
  purani files khud wapas aa jati hain (rollback).
- Sirf active bundle + 1 backup rakha jata hai, purane saaf.
- min_native_version se purani APK par OTA zip nahi lagta,
  "Full App Update Required" + apk_url dikhta hai.
- Login hifazat (Samran 2026-12-29): update download/apply/
  rollback/cleanup main account aur feed accounts ke login
  ko kabhi band/reset nahi karta. Bundle sirf code/html
  files la sakta hai; session.json, accounts.json,
  feed_accounts/ folder, .env, api_token aur history/data
  files bundle me aayen to poora bundle reject, apply se
  pehle har target check hota hai, aur rollback/cleanup bhi
  in files ko delete/overwrite nahi kar sakte. Version
  string bhi sakht format me check hoti hai taake path
  traversal se koi folder delete na ho.

Multi-device (Samran 2026-12-29): har phone ka OTA state
sirf usi phone ke SAMRAN_DATA_DIR/ota/ ke andar rehta hai
(ota_state.json, ota_config.json, slots/, backup/, snooze);
devices ke darmiyan kuch share/sync nahi hota. Har phone
permanent GitHub manifest khud check karke apna popup
dikhata hai. Accounts/session/trades/feeds OTA kabhi
chhoota nahi.

Manifest server backend me hardcode hai
(DEFAULT_MANIFEST_URL); app me link show nahi hota, bas
Check for updates button hai (Samran 2026-12-29).
Manifest JSON shape build_ota_bundle.py banata hai.
Screen text short professional English hai.
"""

import hashlib
import json
import os
import re
import shutil
import threading
import time
import urllib.parse
import urllib.request
import uuid
import zipfile

BUNDLE_VERSION = "1.0.0"      # fresh app bundle; OTA se aage badhta hai
NATIVE_VERSION = "1.0.0"      # APK native shell version
# Update server backend me hardcode hai (Samran 2026-12-29):
# app me link show nahi hota, bas Check for updates button
# hai. Popup jad yahi thi: link sirf Settings paste par tha,
# paste na hua to "Update server not set yet" aata tha.
# PERMANENT GitHub Releases URL (Samran 2026-12-29):
# samran21/Bot_updates ka latest release hamesha yahi
# manifest deta hai; har push par asset replace hota hai,
# link kabhi nahi badalta. Muse files links band.
# Env STRATEX_OTA_MANIFEST_URL ya DATA_DIR/ota_config.json
# {"manifest_url": "..."} is par jeet sakta hai.
DEFAULT_MANIFEST_URL = (
    "https://raw.githubusercontent.com/samran21/Bot_updates/"
    "main/update-manifest.json")
FALLBACK_MANIFEST_URL = ""
_LOCK = threading.RLock()
_STATE_LOCK = threading.RLock()
# Size caps (bundle aam tor par 1-3 MB; caps generous hain
# lekin unbounded download/zip-bomb kabhi nahi).
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_BUNDLE_BYTES = 64 * 1024 * 1024
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_ZIP_ENTRIES = 512
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SLOT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_BUILD_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_PROGRESS = {"state": "idle", "percent": 0, "version": "",
             "error": "", "message": ""}
_BOOT_COUNTED = [False]
# Bundle me sirf ye files apply ho sakti hain (changed files only).
# .py bhi allowed (2026-12-29): pure .py bundle Chaquopy
# Python 3.13 khud compile karta hai, magic-number crash
# nahi. .pyc purani APK compat ke liye barkarar.
_ALLOWED = re.compile(
    r"^(index\.html|static/[\w./-]+|[\w./-]+\.(?:py|pyc)|"
    r"pyquotex/[\w./-]+\.(?:py|pyc)|"
    r"realtime_hub/[\w./-]+\.(?:py|pyc)|"
    r"ota_server/[\w./-]+\.(?:py|pyc)|"
    r"realtime_hub/static/index\.html)$")
_BLOCKED = ("..", ".env", "session", "accounts", "api_token",
            "trade_history", "trade_results")
# Login/data hifazat (Samran 2026-12-29): ye files/folder
# OTA kabhi overwrite/delete nahi karega, chahe bundle,
# backup.json ya manifest kuch bhi kahe. Main saved login
# session.json/.env me aur feed accounts accounts.json +
# feed_accounts/<id>/ me rehte hain; update ke baad dono
# login waisay hi rehne chahiye, band/reset nahi.
_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
_PROTECTED_BASENAMES = {
    "session.json", "accounts.json", "api_token",
    "trade_history.json", "trade_results.json",
    "ota_state.json", "ota_config.json", "rate_limit.json",
    ".stratex_data_marker",
    # Candle DB (2026-12-29): OTA update/rollback/cleanup
    # stored market data kabhi delete/overwrite nahi karega.
    "candles.db", "candles.db-wal", "candles.db-shm",
}
_PROTECTED_DIRS = {"session", "accounts", "feed_accounts"}
_DATA_SUFFIXES = (".json", ".env", ".db", ".sqlite",
                  ".sqlite3")


def _is_protected_name(name):
    parts = [p.lower() for p in
             str(name or "").replace("\\", "/").split("/")
             if p not in ("", ".")]
    if not parts or ".." in parts:
        return True
    base = parts[-1]
    if base in _PROTECTED_BASENAMES or base.startswith(".env"):
        return True
    if any(p in _PROTECTED_DIRS for p in parts[:-1]):
        return True
    # Bundle sirf code/html hai; data file kabhi nahi.
    if base.endswith(_DATA_SUFFIXES):
        return True
    return False


def _validate_version(version):
    version = str(version or "").strip()
    if not _VERSION_RE.match(version):
        raise ValueError("Bad update version.")
    return version


def _valid_sha256(value):
    return bool(_SHA256_RE.match(str(value or "").strip().lower()))


def _require_sha256(value, what="Update"):
    digest = str(value or "").strip().lower()
    if not _SHA256_RE.match(digest):
        raise ValueError(what + " checksum missing or invalid. "
                         "Nothing was changed.")
    return digest


def _is_local_host(host):
    return (host or "").lower() in (
        "localhost", "127.0.0.1", "::1", "[::1]")


def _validate_url(url, what="Update URL", allow_file=False):
    """HTTPS lazmi; HTTP sirf localhost ya explicit dev flag
    (STRATEX_OTA_ALLOW_HTTP=1) par. Credentials wale URL reject."""
    url = str(url or "").strip()
    if not url or any(c in url for c in " \t\r\n"):
        raise ValueError("Bad " + what + ".")
    parsed = urllib.parse.urlparse(url)
    if parsed.username or parsed.password:
        raise ValueError("Bad " + what + ".")
    if parsed.scheme == "https" and parsed.hostname:
        return url
    if parsed.scheme == "http" and parsed.hostname and (
            _is_local_host(parsed.hostname)
            or os.environ.get("STRATEX_OTA_ALLOW_HTTP") == "1"):
        return url
    if allow_file and parsed.scheme == "file":
        return url
    raise ValueError("Insecure " + what + " rejected.")


def _url_ok(url, allow_file=False):
    try:
        _validate_url(url, allow_file=allow_file)
        return True
    except Exception:
        return False


def _check_final_url(resp, allow_file=False):
    """Redirect ke baad bhi HTTPS/localhost hi qabool."""
    geturl = getattr(resp, "geturl", None)
    if callable(geturl):
        final = geturl()
        if final:
            _validate_url(final, "update redirect",
                          allow_file=allow_file)


def _read_capped(resp, cap, what="Update"):
    chunks, total = [], 0
    while True:
        chunk = resp.read(min(65536, cap + 1 - total))
        if not chunk:
            break
        total += len(chunk)
        if total > cap:
            raise ValueError(what + " too large. Nothing was changed.")
        chunks.append(chunk)
    return b"".join(chunks)


def _as_bool(value, what="mandatory"):
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in (
            "true", "false", "1", "0", "yes", "no"):
        return value.strip().lower() in ("true", "1", "yes")
    raise ValueError("Bad update manifest: " + what)


def _as_int(value, what, lo=0, hi=None):
    if isinstance(value, bool):
        raise ValueError("Bad update manifest: " + what)
    try:
        number = int(value)
    except Exception:
        raise ValueError("Bad update manifest: " + what)
    if str(value).strip() not in (str(number), "+" + str(number)) \
            and not isinstance(value, int):
        raise ValueError("Bad update manifest: " + what)
    if number < lo or (hi is not None and number > hi):
        raise ValueError("Bad update manifest: " + what)
    return number


def _build_number(build_id):
    head = str(build_id or "").split("-", 1)[0]
    return int(head) if head.isdigit() else 0


def _data_dir():
    return os.environ.get("SAMRAN_DATA_DIR") or os.path.expanduser(
        "~/.stratex")


def _app_dir():
    return os.path.dirname(os.path.abspath(__file__))


def _ota_dir():
    path = os.path.join(_data_dir(), "ota")
    os.makedirs(path, exist_ok=True)
    return path


def _ota_file(name):
    """Har phone ka apna OTA state sirf usi ke
    SAMRAN_DATA_DIR/ota/ me (multi-device: share/sync kabhi
    nahi). Purani jagah (data root) par file ho to ek dafa
    copy kar ke migrate karo; purani file delete nahi hoti,
    login/data files ko haath nahi lagta."""
    path = os.path.join(_ota_dir(), name)
    if not os.path.exists(path):
        legacy = os.path.join(_data_dir(), name)
        if os.path.isfile(legacy) and not os.path.islink(legacy):
            try:
                shutil.copyfile(legacy, path)
            except Exception:
                pass
    return path


def _state_path():
    return _ota_file("ota_state.json")


def _config_path():
    return _ota_file("ota_config.json")


def _safe_name(name):
    """Bundle ka har naam pehle yahan se guzre: sirf
    allowlisted code/html, login/data kabhi nahi."""
    name = str(name or "").replace("\\", "/").lstrip("/")
    if _is_protected_name(name) or not _ALLOWED.match(name):
        raise ValueError("Blocked file in update: " + name)
    return name


def _safe_app_target(name):
    """Purana naam barkarar: validated naam ka app-dir path.
    Sirf HTML mirror (pre-overlay APK compat) ke liye; Python
    files kabhi app/Chaquopy asset folder me nahi jaati."""
    name = _safe_name(name)
    app = os.path.realpath(_app_dir())
    target = os.path.realpath(os.path.join(app, name))
    if target == app or not target.startswith(app + os.sep):
        raise ValueError("Unsafe path in update: " + name)
    feed_root = os.path.realpath(
        os.path.join(_data_dir(), "feed_accounts"))
    if target == feed_root or target.startswith(feed_root + os.sep):
        raise ValueError("Blocked file in update: " + name)
    return target


def _slots_dir():
    path = os.path.join(_ota_dir(), "slots")
    os.makedirs(path, exist_ok=True)
    return path


def _slot_id(build_id, version):
    raw = str(build_id or "").strip() or (
        version + "-" + str(int(time.time() * 1000)))
    slot = re.sub(r"[^A-Za-z0-9._-]", "-", raw)
    if slot in ("", ".", "..") or ".." in slot:
        raise ValueError("Bad update build.")
    return slot


def _slot_dir(slot):
    slot = str(slot or "")
    if (not _SLOT_RE.match(slot) or ".." in slot
            or slot in (".", "..")):
        return ""
    return os.path.join(_slots_dir(), slot)


def get_active_overlay_dir():
    """Confirmed ya boot-budget ke andar pending slot ka
    writable overlay; warna None (APK assets chalein)."""
    try:
        st = _state()
        slot = str(st.get("active_slot") or "")
        path = _slot_dir(slot)
        if not path or not os.path.isdir(path):
            return None
        if st.get("pending_confirm") and int(
                st.get("boot_attempts") or 0) > 2:
            return None
        return path
    except Exception:
        return None


def resolve_asset_path(rel_path, fallback_dir):
    """Overlay file pehle, warna APK bundled file.
    mobile_app index/static isi se serve kare."""
    rel = str(rel_path or "").replace("\\", "/").lstrip("/")
    parts = [p for p in rel.split("/") if p not in ("", ".")]
    fallback_root = os.path.realpath(str(fallback_dir or ""))
    if not parts or ".." in parts:
        return os.path.join(fallback_root, "index.html")
    rel = "/".join(parts)
    overlay = get_active_overlay_dir()
    if overlay:
        cand = os.path.realpath(os.path.join(overlay, rel))
        root = os.path.realpath(overlay)
        if cand.startswith(root + os.sep) and os.path.isfile(cand):
            return cand
    target = os.path.realpath(os.path.join(fallback_root, rel))
    if target != fallback_root and not target.startswith(
            fallback_root + os.sep):
        return os.path.join(fallback_root, "index.html")
    return target


def _load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else default
    except Exception:
        return dict(default)


def _save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.tmp-%d-%s" % (path, os.getpid(), uuid.uuid4().hex)
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _state():
    st = _load_json(_state_path(), {})
    def _ver(key, default=""):
        value = str(st.get(key) or "").strip()
        return value if _VERSION_RE.match(value) else default
    def _slot(key):
        value = str(st.get(key) or "").strip()
        return value if _slot_dir(value) else ""
    def _build(key):
        value = str(st.get(key) or "").strip()
        return value if _BUILD_RE.match(value) else ""
    st["active_version"] = _ver("active_version", BUNDLE_VERSION)
    if parse_version(st["active_version"]) < parse_version(
            BUNDLE_VERSION):
        st["active_version"] = BUNDLE_VERSION
    st["previous_version"] = _ver("previous_version")
    st["active_slot"] = _slot("active_slot")
    st["previous_slot"] = _slot("previous_slot")
    st["active_build_id"] = _build("active_build_id")
    st["previous_build_id"] = _build("previous_build_id")
    st["snoozed_build_id"] = _build("snoozed_build_id")
    try:
        st["snoozed_until"] = max(0, int(float(
            st.get("snoozed_until") or 0)))
    except Exception:
        st["snoozed_until"] = 0
    try:
        st["pending_confirm"] = _as_bool(
            st.get("pending_confirm", False), "pending_confirm")
    except Exception:
        st["pending_confirm"] = False
    try:
        st["boot_attempts"] = max(0, min(99, int(
            st.get("boot_attempts") or 0)))
    except Exception:
        st["boot_attempts"] = 0
    if not _url_ok(st.get("manifest_url")):
        st["manifest_url"] = ""
    return st


def _configured_manifest_url():
    env = os.environ.get("STRATEX_OTA_MANIFEST_URL", "").strip()
    if env:
        return env
    cfg = _load_json(_config_path(), {})
    url = str(cfg.get("manifest_url") or "").strip()
    return url or DEFAULT_MANIFEST_URL.strip()


def _manifest_url():
    return _configured_manifest_url() or FALLBACK_MANIFEST_URL


def _manifest_candidates():
    """Jad fix (2026-12-29): har build me manifest link badal
    jata tha, phone purane link par atka rehta tha aur
    "latest version" keh kar popup nahi aata tha. Ab jo
    manifest asal me mila, us ka link state me save hota hai
    aur manifest apna agla link (next_manifest_url) bhi de
    sakta hai; check pehle saved link, phir hardcode default
    try karta hai."""
    urls = []
    # Permanent configured URL pehle (env/config/constant),
    # phir saved pointer, aakhir temporary fallback. Saved
    # purana pointer permanent ko shadow nahi karega.
    for cand in (_configured_manifest_url(),
                 str(_state().get("manifest_url") or "").strip(),
                 FALLBACK_MANIFEST_URL):
        # Purana muse files pointer kabhi istemal nahi
        # (Samran 2026-12-29: permanent GitHub URL hi chalega).
        if "muse.ai/files" in cand:
            continue
        if cand and _url_ok(cand) and cand not in urls:
            urls.append(cand)
    return urls


def _save_manifest_pointer(url):
    if not _url_ok(url):
        return
    try:
        st = _state()
        if st.get("manifest_url") != url:
            st["manifest_url"] = url
            _save_json(_state_path(), st)
    except Exception:
        pass


def parse_version(text):
    parts = []
    for piece in str(text or "0").strip().lstrip("v").split("."):
        digits = "".join(ch for ch in piece if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts[:3])


def is_newer(remote, local):
    return parse_version(remote) > parse_version(local)


_LAST_API_VERIFY = [0.0]


def _github_repo_from_url(url):
    m = re.match(r"https://github\.com/([^/]+/[^/]+)/"
                 r"releases/latest/download/", str(url or ""))
    return m.group(1) if m else ""


def _fetch_manifest_via_github_api(repo, timeout=6):
    """GitHub latest/download redirect CDN par cache ho kar
    purana manifest de sakta hai (Samran 2026-12-29: server
    1.3.40, phone 1.3.39 par 'latest version'). API se
    asal latest release ke asset id lo; asset-id wala
    download hamesha taaza hota hai. Bundle bhi wahi se
    milega taake cached purana bundle sha fail na kare."""
    api = "https://api.github.com/repos/" + repo
    req = urllib.request.Request(
        api + "/releases/latest",
        headers={"User-Agent": "STRATEX-OTA/1.0",
                 "Accept": "application/vnd.github+json",
                 "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        _check_final_url(resp)
        rel = json.loads(_read_capped(
            resp, 2 * 1024 * 1024, "Update manifest").decode("utf-8"))
    assets = {str(a.get("name") or ""): a
              for a in (rel.get("assets") or [])
              if isinstance(a, dict)}
    man = assets.get("update-manifest.json") or {}
    if not man.get("url"):
        raise ValueError("Bad update manifest.")
    _validate_url(man["url"], "manifest URL")
    req = urllib.request.Request(
        str(man["url"]),
        headers={"User-Agent": "STRATEX-OTA/1.0",
                 "Accept": "application/octet-stream",
                 "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        _check_final_url(resp)
        data = json.loads(_read_capped(
            resp, MAX_MANIFEST_BYTES,
            "Update manifest").decode("utf-8"))
    if not isinstance(data, dict) or not data.get("version"):
        raise ValueError("Bad update manifest.")
    bundle = assets.get("bundle.zip") or {}
    if bundle.get("url"):
        data["_api_bundle_url"] = _validate_url(
            bundle["url"], "bundle URL")
    return data


def _client_file_hashes():
    """Delta ke liye active slot ki file hashes server ko bhejo;
    warna server hamesha poora bundle deta tha (delta dead tha)."""
    hashes = {}
    overlay = get_active_overlay_dir()
    if not overlay:
        return hashes
    total = 0
    for root, dirs, files in os.walk(overlay):
        dirs[:] = [d for d in dirs
                   if not os.path.islink(os.path.join(root, d))]
        for fn in sorted(files):
            path = os.path.join(root, fn)
            if os.path.islink(path) or not os.path.isfile(path):
                continue
            rel = os.path.relpath(path, overlay).replace(os.sep, "/")
            try:
                _safe_name(rel)
            except ValueError:
                continue
            if len(hashes) >= MAX_ZIP_ENTRIES:
                return hashes
            digest = hashlib.sha256()
            size = 0
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(65536)
                    if not chunk:
                        break
                    size += len(chunk)
                    total += len(chunk)
                    if size > MAX_FILE_BYTES or total > MAX_BUNDLE_BYTES:
                        return hashes
                    digest.update(chunk)
            hashes[rel] = digest.hexdigest()
    return hashes


def _validate_manifest(manifest, source_url=""):
    """Manifest schema sakht: types, sha256, HTTPS URLs.
    Signature scheme abhi deferred hai (compat), lekin hash
    missing/http par fail-closed lazmi hai."""
    if not isinstance(manifest, dict):
        raise ValueError("Bad update manifest.")
    _validate_version(manifest.get("version"))
    build_id = str(manifest.get("build_id") or "")
    if build_id and not _BUILD_RE.match(build_id):
        raise ValueError("Bad update manifest: build_id")
    min_native = str(manifest.get("min_native_version") or "0.0.0")
    if not _VERSION_RE.match(min_native):
        raise ValueError("Bad update manifest: min_native_version")
    notes = manifest.get("notes") or []
    if isinstance(notes, str):
        notes = [notes]
    if not isinstance(notes, list) or not all(
            isinstance(n, str) for n in notes):
        raise ValueError("Bad update manifest: notes")
    _as_bool(manifest.get("mandatory", False))
    if manifest.get("size_bytes") is not None:
        _as_int(manifest["size_bytes"], "size_bytes",
                0, MAX_BUNDLE_BYTES)
    if manifest.get("rollout_percent") is not None:
        _as_int(manifest["rollout_percent"], "rollout_percent", 0, 100)
    apk_url = str(manifest.get("apk_url") or "")
    if apk_url:
        _validate_url(apk_url, "APK URL")
    files = manifest.get("files")
    if files is not None:
        if not isinstance(files, dict) or len(files) > MAX_ZIP_ENTRIES:
            raise ValueError("Bad update manifest: files")
        for name, meta in files.items():
            _safe_name(name)
            if not isinstance(meta, dict):
                raise ValueError("Bad update manifest: files")
            _require_sha256(meta.get("sha256"), "Update file")
            if meta.get("size") is not None:
                _as_int(meta["size"], "file size", 0, MAX_FILE_BYTES)
    # Bundle sha lazmi (delta-only server manifest me bhi
    # bundle sha hota hai); full-update-only manifest jahan
    # bundle_url hi nahi, wahan apk_url upar validate ho chuka.
    bundle_url = str(manifest.get("_api_bundle_url")
                     or manifest.get("bundle_url") or "")
    if bundle_url:
        _require_sha256(manifest.get("sha256")
                        or manifest.get("bundle_sha256"))
        resolved = urllib.parse.urljoin(source_url, bundle_url)
        _validate_url(resolved, "bundle URL")
    elif not apk_url and not (
            manifest.get("_delta_files")
            or manifest.get("delta_files")):
        raise ValueError("Bad update manifest: no bundle.")
    return manifest


def fetch_manifest(url, timeout=5):
    _validate_url(url, "manifest URL")
    # Self-hosted server ko current build + file hashes bhejo
    # taake sirf badli files (delta) wapas aayen.
    parsed = urllib.parse.urlparse(url)
    if parsed.path.endswith("/api/ota/latest"):
        st = _state()
        qs = dict(urllib.parse.parse_qsl(parsed.query))
        qs.setdefault("current_version", st["active_version"])
        qs.setdefault("current_build_id", st.get("active_build_id", ""))
        qs.setdefault("native_version", NATIVE_VERSION)
        qs.setdefault("channel", "stable")
        if "files" not in qs:
            hashes = _client_file_hashes()
            if hashes:
                qs["files"] = json.dumps(hashes, sort_keys=True)
        url = urllib.parse.urlunparse(parsed._replace(
            query=urllib.parse.urlencode(qs)))
    # Cache-bust: purana cached manifest "latest version"
    # keh kar popup rok deta tha (Samran 2026-12-29).
    sep = "&" if "?" in url else "?"
    fresh = (url + sep + "t=" + str(int(time.time() * 1000))
             + "-" + os.urandom(4).hex())
    req = urllib.request.Request(
        fresh, headers={"User-Agent": "STRATEX-OTA/1.0",
                        "Cache-Control": "no-store, no-cache",
                        "Pragma": "no-cache"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        _check_final_url(resp)
        data = json.loads(_read_capped(
            resp, MAX_MANIFEST_BYTES,
            "Update manifest").decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Bad update manifest.")
    # Self-hosted OTA server shape: {update_available, release:{...}}
    if "release" in data:
        if data["release"] is None:
            return {"version": _state()["active_version"],
                    "_server_update_available": False,
                    "_delta_files": [], "bundle_url": "",
                    "apk_url": "", "sha256": ""}
        if not isinstance(data["release"], dict):
            raise ValueError("Bad update manifest.")
        rel = dict(data["release"])
        rel["_server_update_available"] = _as_bool(
            data.get("update_available", False), "update_available")
        delta = data.get("delta_files") or []
        if not isinstance(delta, list):
            raise ValueError("Bad update manifest: delta_files")
        rel["_delta_files"] = delta
        rel["_download_size"] = data.get("download_size_bytes")
        if rel["_download_size"] is not None:
            _as_int(rel["_download_size"], "download_size_bytes",
                    0, MAX_BUNDLE_BYTES)
        return _validate_manifest(rel, url)
    if not data.get("version"):
        raise ValueError("Bad update manifest.")
    # Plain GitHub-repo manifest: delta_files har file ka raw
    # URL deta hai, bundle zip ki zaroorat nahi (Samran:
    # OTA khud repo me jaye, app me popup aaye).
    delta = data.get("delta_files") or []
    if not isinstance(delta, list):
        raise ValueError("Bad update manifest: delta_files")
    data["_delta_files"] = delta
    return _validate_manifest(data, url)


def check_update(manifest_url=None, _hops=0, force=False):
    """Manifest check. Returns public dict for the popup."""
    st = _state()
    if manifest_url:
        candidates = [_validate_url(manifest_url.strip(),
                                    "manifest URL")]
    else:
        candidates = _manifest_candidates()
    url = candidates[0] if candidates else ""
    manifest = None
    last_exc = None
    for cand in candidates:
        try:
            found = fetch_manifest(cand)
        except Exception as exc:  # purana link expire ho to agla
            last_exc = exc
            continue
        # Pehla manifest purana ho to "latest" par rukna nahi:
        # baqi pointer bhi check karo, sab se naya version jeete.
        if not isinstance(found, dict):
            continue
        if manifest is None or is_newer(
                str(found.get("version") or ""),
                str(manifest.get("version") or "")) or (
                _build_number(found.get("build_id"))
                > _build_number(manifest.get("build_id"))):
            manifest = found
            url = cand
        if is_newer(str(manifest.get("version") or ""),
                    st["active_version"]) or (
                _build_number(manifest.get("build_id"))
                > _build_number(st.get("active_build_id"))):
            break
    if manifest is None:
        raise last_exc or ValueError("Bad update manifest.")
    _save_manifest_pointer(url)
    # Cached purana manifest "latest version" bole to GitHub
    # API se asal latest verify karo (Samran 2026-12-29:
    # 1.3.39 par latest, server par 1.3.40 tha). Manual
    # check hamesha verify kare; auto poll par API hadd
    # (unauthenticated rate limit) ki wajah se 4 minute
    # me ek dafa. API fail ho to asal jawab waisa hi.
    if not is_newer(str(manifest.get("version") or ""),
                    st["active_version"]) and not (
            _build_number(manifest.get("build_id"))
            > _build_number(st.get("active_build_id"))):
        repo = _github_repo_from_url(url)
        now = time.time()
        if repo and (force
                     or now - _LAST_API_VERIFY[0] >= 30):
            _LAST_API_VERIFY[0] = now
            try:
                fresh = _fetch_manifest_via_github_api(repo)
            except Exception:
                fresh = None
            if fresh and (is_newer(
                    str(fresh.get("version") or ""),
                    str(manifest.get("version") or ""))
                    or (str(fresh.get("build_id") or "")
                        and str(fresh.get("build_id") or "")
                        != str(manifest.get("build_id") or "")
                        and _build_number(fresh.get("build_id"))
                        > _build_number(
                            manifest.get("build_id")))):
                manifest = _validate_manifest(fresh, url)
    nxt = str(manifest.get("next_manifest_url") or "").strip()
    # Untrusted pointer persist/follow nahi: sirf same-host
    # HTTPS (ya localhost dev) next_manifest_url qabool hai.
    if nxt and nxt != url and _url_ok(nxt) and (
            urllib.parse.urlparse(nxt).hostname
            == urllib.parse.urlparse(url).hostname):
        _save_manifest_pointer(nxt)
        # Ye manifest purana hai lekin agla link de raha hai:
        # wahi follow karo, "latest" par rukna nahi.
        if (_hops < 3 and not is_newer(
                str(manifest.get("version") or ""),
                st["active_version"])):
            return check_update(nxt, _hops + 1)
    base = {"ok": True, "current_version": st["active_version"],
            "native_version": NATIVE_VERSION,
            "update_available": False}
    if not url:
        base.update({"configured": False,
                     "message": "Update server not set yet."})
        return base
    base["configured"] = True
    if manifest.get("_server_update_available") is False and not (
            manifest.get("bundle_url") or manifest.get("apk_url")):
        base["message"] = "You are on the latest version."
        return base
    _validate_manifest(manifest, url)
    version = _validate_version(manifest.get("version"))
    delta_files = []
    raw_delta = manifest.get("_delta_files") or []
    if not isinstance(raw_delta, list) or len(raw_delta) > MAX_ZIP_ENTRIES:
        raise ValueError("Bad update manifest: delta_files")
    delta_total = 0
    for d in raw_delta:
        if not isinstance(d, dict):
            raise ValueError("Bad update manifest: delta_files")
        name = _safe_name(d.get("path"))
        digest = _require_sha256(d.get("sha256"), "Update file")
        size = _as_int(d.get("size") or 0, "file size",
                       0, MAX_FILE_BYTES)
        delta_total += size
        if delta_total > MAX_BUNDLE_BYTES:
            raise ValueError("Update too large. Nothing was changed.")
        durl = _validate_url(
            urllib.parse.urljoin(url, str(d.get("url") or "")),
            "update file URL")
        delta_files.append({"path": name, "sha256": digest,
                            "size": size, "url": durl})
    notes = manifest.get("notes") or []
    if isinstance(notes, str):
        notes = [notes]
    min_native = str(manifest.get("min_native_version") or "0.0.0")
    base.update({
        "build_id": str(manifest.get("build_id") or ""),
        "current_build_id": st.get("active_build_id", ""),
        "delta_files": delta_files,
        "version": version,
        "size_bytes": _as_int(manifest.get("size_bytes") or 0,
                              "size_bytes", 0, MAX_BUNDLE_BYTES),
        "mandatory": _as_bool(manifest.get("mandatory", False)),
        "notes": [n for n in notes if isinstance(n, str)][:6],
        "apk_url": str(manifest.get("apk_url") or ""),
        "bundle_url": _validate_url(
            str(manifest.get("_api_bundle_url") or "")
            or urllib.parse.urljoin(
                url, str(manifest.get("bundle_url") or "")),
            "bundle URL") if (manifest.get("_api_bundle_url")
                              or manifest.get("bundle_url")) else "",
        "sha256": str(manifest.get("sha256")
                      or manifest.get("bundle_sha256") or "").lower(),
    })
    if parse_version(NATIVE_VERSION) < parse_version(min_native):
        base.update({"full_update_required": True,
                     "message": "Full App Update Required"})
        return base
    # build_id asal pehchan hai: same version par hotfix bhi
    # popup laye, sirf semver par latest keh kar na ruke.
    build_id = base["build_id"]
    # Naya version, same-version hotfix, ya rollback: purana
    # version lekin fresh (bara) build_id bhi update hai.
    base["update_available"] = bool(
        is_newer(version, st["active_version"])
        or (build_id and build_id != st.get("active_build_id")
            and _build_number(build_id)
            > _build_number(st.get("active_build_id"))))
    if manifest.get("_download_size") is not None:
        base["size_bytes"] = _as_int(
            manifest["_download_size"], "download_size_bytes",
            0, MAX_BUNDLE_BYTES)
    # Snooze sirf isi phone ke state me hai; doosre phone par
    # popup phir bhi aayega. Naya build snooze tor deta hai.
    base["snoozed"] = bool(
        build_id and not base["mandatory"]
        and build_id == str(st.get("snoozed_build_id") or "")
        and time.time() < st.get("snoozed_until", 0))
    if not base["update_available"]:
        base["message"] = "You are on the latest version."
    return base


def _safe_extract(zip_path, dest):
    """Zip-Slip safe extract; sirf allowed changed files.
    Pehle poori entry list validate (duplicate/symlink/size
    caps), phir unique staging me extract, aakhir atomic
    replace -- partial extraction dest ko kabhi kharab nahi
    karti."""
    dest = os.path.abspath(dest)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    staging = "%s.extract-%d-%s" % (dest, os.getpid(),
                                    uuid.uuid4().hex)
    names, seen, total = [], set(), 0
    try:
        with zipfile.ZipFile(zip_path) as zf:
            infos = [i for i in zf.infolist()
                     if i.filename.replace("\\", "/").strip("/")]
            if len(infos) > MAX_ZIP_ENTRIES:
                raise ValueError("Update bundle has too many files.")
            plan = []
            for info in infos:
                name = info.filename.replace("\\", "/").lstrip("/")
                if name.endswith("/"):
                    continue
                # Unix symlink entry kabhi extract nahi.
                if (info.external_attr >> 16) & 0o170000 == 0o120000:
                    raise ValueError("Blocked file in update: " + name)
                if info.flag_bits & 0x1:
                    raise ValueError("Blocked file in update: " + name)
                if _is_protected_name(name):
                    raise ValueError("Blocked file in update: " + name)
                if not _ALLOWED.match(name):
                    raise ValueError(
                        "File not allowed in update: " + name)
                if name in seen:
                    raise ValueError(
                        "Duplicate file in update: " + name)
                seen.add(name)
                if info.file_size > MAX_FILE_BYTES:
                    raise ValueError("Update file too large: " + name)
                total += info.file_size
                if total > MAX_BUNDLE_BYTES:
                    raise ValueError("Update bundle too large.")
                plan.append((info, name))
            if not plan:
                raise ValueError("Update bundle is empty.")
            os.makedirs(staging)
            root = os.path.realpath(staging)
            for info, name in plan:
                target = os.path.realpath(os.path.join(root, name))
                if not target.startswith(root + os.sep):
                    raise ValueError("Unsafe path in update: " + name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                written = 0
                with zf.open(info) as src, open(target, "wb") as out:
                    while True:
                        chunk = src.read(65536)
                        if not chunk:
                            break
                        written += len(chunk)
                        if written > MAX_FILE_BYTES:
                            raise ValueError(
                                "Update file too large: " + name)
                        out.write(chunk)
                if written != info.file_size:
                    raise ValueError("Update bundle is corrupt.")
                names.append(name)
        # Atomic-ish swap: purana dest pehle side par, phir
        # staging jagah par; fail ho to purana wapas.
        trash = ""
        if os.path.islink(dest) or os.path.isfile(dest):
            os.remove(dest)
        elif os.path.isdir(dest):
            trash = "%s.old-%d-%s" % (dest, os.getpid(),
                                      uuid.uuid4().hex)
            os.replace(dest, trash)
        try:
            os.replace(staging, dest)
        except Exception:
            if trash and os.path.isdir(trash):
                os.replace(trash, dest)
            raise
        if trash:
            shutil.rmtree(trash, ignore_errors=True)
        return names
    finally:
        if os.path.isdir(staging):
            shutil.rmtree(staging, ignore_errors=True)


def _copy_atomic(src, dst):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = "%s.ota-tmp-%d-%s" % (dst, os.getpid(), uuid.uuid4().hex)
    try:
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _mirror_html(slot_path, names):
    """Pre-overlay APK compat: sirf index/static HTML app
    folder me best-effort mirror (writable ho tab). Python
    .py/.pyc kabhi mirror nahi — wo sirf overlay slot se
    sys.path[0] par import hoti hain (apk_main)."""
    for name in names:
        if not (name == "index.html" or name.startswith("static/")
                or name == "realtime_hub/static/index.html"):
            continue
        src = os.path.join(slot_path, name)
        if not os.path.isfile(src):
            continue
        try:
            _copy_atomic(src, _safe_app_target(name))
        except Exception:
            pass


def _apply_bundle_locked(bundle_dir, names, version, build_id=""):
    """Verified files writable A/B overlay slot me atomic
    activate karo: SAMRAN_DATA_DIR/ota/slots/<build_id>/.
    Chaquopy asset folder me Python kabhi write nahi hota.
    Delta ho to previous slot ki unchanged files clone hoti
    hain, sirf badli files upar aati hain. Login hifazat:
    pehle SAARAY naam validate; ek bhi protected ho to kuch
    write nahi hota."""
    _validate_version(version)
    names = [_safe_name(n) for n in names]
    for name in names:
        if not os.path.isfile(os.path.join(bundle_dir, name)):
            raise ValueError("Update file missing: " + name)
    slot = _slot_id(build_id, version)
    slots = os.path.realpath(_slots_dir())
    dest = os.path.join(slots, slot)
    staging = os.path.join(
        slots, ".staging-%s-%d-%s" % (slot, os.getpid(),
                                      uuid.uuid4().hex))
    os.makedirs(staging)
    # Previous slot clone (unchanged files), sirf allowed.
    prev = get_active_overlay_dir()
    if prev and os.path.realpath(prev) != os.path.realpath(dest):
        for root, dirs, files in os.walk(prev):
            dirs[:] = [d for d in dirs if not os.path.islink(
                os.path.join(root, d))]
            for fn in files:
                src_path = os.path.join(root, fn)
                if os.path.islink(src_path):
                    continue
                rel = os.path.relpath(
                    src_path, prev).replace(os.sep, "/")
                try:
                    _safe_name(rel)
                except ValueError:
                    continue
                _copy_atomic(src_path, os.path.join(staging, rel))
    for name in names:
        _copy_atomic(os.path.join(bundle_dir, name),
                     os.path.join(staging, name))
        # Nayi file purani par overwrite (Samran 2026-12-31):
        # purani .pyc/__pycache__ nayi .py ko rok sakti hai.
        if name.endswith(".py"):
            for stale in (os.path.join(staging, name + "c"),
                          os.path.join(staging, name[:-3] + ".pyc")):
                try:
                    if os.path.isfile(stale):
                        os.remove(stale)
                except OSError:
                    pass
    for root, dirs, _files in os.walk(staging):
        if "__pycache__" in dirs:
            shutil.rmtree(os.path.join(root, "__pycache__"),
                          ignore_errors=True)
            dirs.remove("__pycache__")
    with open(os.path.join(staging, "slot.meta"), "w",
              encoding="utf-8") as f:
        json.dump({"version": version, "build_id": str(build_id or ""),
                   "files": names}, f)
    trash = ""
    if os.path.islink(dest) or os.path.isfile(dest):
        os.remove(dest)
    elif os.path.isdir(dest):
        trash = os.path.join(
            slots, ".old-%s-%d-%s" % (slot, os.getpid(),
                                      uuid.uuid4().hex))
        os.replace(dest, trash)
    try:
        os.replace(staging, dest)
    except Exception:
        if trash and os.path.isdir(trash):
            os.replace(trash, dest)
        raise
    if trash:
        shutil.rmtree(trash, ignore_errors=True)
    _mirror_html(dest, names)
    return slot


def _apply_bundle(bundle_dir, names, version, build_id=""):
    with _LOCK:
        return _apply_bundle_locked(bundle_dir, names, version,
                                    build_id)


def _restore_backup():
    """Rollback: active_slot previous_slot par wapas, HTML
    mirror bhi wapas. Kuch restore karne ko na ho to jhooti
    success nahi -- ValueError. Login files kabhi nahi."""
    st = _state()
    prev_slot = str(st.get("previous_slot") or "")
    prev_path = _slot_dir(prev_slot)
    if prev_path and os.path.isdir(prev_path) \
            and not os.path.islink(prev_path):
        names = []
        for root, dirs, files in os.walk(prev_path):
            dirs[:] = [d for d in dirs if not os.path.islink(
                os.path.join(root, d))]
            for fn in files:
                if os.path.islink(os.path.join(root, fn)):
                    continue
                rel = os.path.relpath(
                    os.path.join(root, fn), prev_path).replace(
                        os.sep, "/")
                try:
                    names.append(_safe_name(rel))
                except ValueError:
                    continue
        if not names:
            raise ValueError("Previous version is not available.")
        _mirror_html(prev_path, names)
        return prev_slot
    # Active slot se bundled (APK) version par wapas bhi
    # asal rollback hai.
    active_path = _slot_dir(str(st.get("active_slot") or ""))
    if active_path and os.path.isdir(active_path):
        return ""
    # Legacy backup (purani APK) sirf HTML wapas.
    backup = os.path.join(_ota_dir(), "backup")
    meta = _load_json(os.path.join(backup, "backup.json"), {})
    restored = []
    files = meta.get("files") if isinstance(meta, dict) else []
    for name in files if isinstance(files, list) else []:
        try:
            name = _safe_name(name)
        except ValueError:
            continue
        src = os.path.join(backup, name)
        if os.path.isfile(src) and not os.path.islink(src):
            _mirror_html(backup, [name])
            restored.append(name)
    if restored:
        return ""
    raise ValueError("Previous version is not available.")


def _cleanup_locked(keep_version=""):
    """Sirf purane OTA slot/version folder saaf hon; active +
    previous slot, backup, login kabhi delete nahi."""
    st = _state()
    keep = {str(st.get("active_slot") or ""),
            str(st.get("previous_slot") or "")}
    try:
        slots = _slots_dir()
        for entry in os.listdir(slots):
            path = os.path.join(slots, entry)
            if os.path.islink(path) or not os.path.isdir(path):
                continue
            if entry in keep:
                continue
            shutil.rmtree(path, ignore_errors=True)
    except Exception:
        pass
    ota = _ota_dir()
    for entry in os.listdir(ota):
        path = os.path.join(ota, entry)
        if os.path.islink(path) or not os.path.isdir(path):
            continue
        if entry in ("slots", "backup") or entry == keep_version:
            continue
        if not _VERSION_RE.match(entry):
            continue
        shutil.rmtree(path, ignore_errors=True)


def _cleanup(keep_version=""):
    with _LOCK:
        _cleanup_locked(keep_version)


def _activate(bundle_dir, names, version, build_id):
    """Slot apply + state ek hi lock me; previous_build_id
    yaad rakho taake rollback par active_build_id sahi ho."""
    with _LOCK, _STATE_LOCK:
        st = _state()
        previous = st["active_version"]
        slot = _apply_bundle(bundle_dir, names, version, build_id)
        st.update({"previous_slot": st.get("active_slot", ""),
                   "active_slot": slot,
                   "active_version": version,
                   "previous_build_id": st.get("active_build_id", ""),
                   "active_build_id": str(build_id or ""),
                   "previous_version": previous,
                   "pending_confirm": True, "boot_attempts": 0,
                   "snoozed_build_id": "", "snoozed_until": 0,
                   "applied_at": int(time.time()), "files": names})
        _save_json(_state_path(), st)
        _cleanup_locked(version)
        return slot


def _download_and_apply(info):
    # Poora download+apply ek lock me: doosra apply/rollback
    # beech me state/slot nahi badal sakta.
    with _LOCK:
        _download_and_apply_locked(info)


def _download_and_apply_locked(info):
    global _PROGRESS
    if not isinstance(info, dict):
        info = {}
    version = str(info.get("version") or "")
    zip_path = ""
    try:
        version = _validate_version(version)
        build_id = str(info.get("build_id") or "")
        if build_id and not _BUILD_RE.match(build_id):
            raise ValueError("Bad update build.")
        _PROGRESS = {"state": "downloading", "percent": 0,
                     "version": version, "error": "", "message": ""}
        unique = "%d-%s" % (os.getpid(), uuid.uuid4().hex)
        bundle_dir = os.path.join(
            _ota_dir(), version + ".bundle-" + unique)
        delta = info.get("delta_files") or []
        if not isinstance(delta, list):
            raise ValueError("Bad update manifest: delta_files")
        if delta:
            if len(delta) > MAX_ZIP_ENTRIES:
                raise ValueError("Update has too many files.")
            os.makedirs(bundle_dir)
            names, seen, total, done = [], set(), 0, 0
            for d in delta:
                if not isinstance(d, dict):
                    raise ValueError("Bad update manifest: delta_files")
                total += _as_int(d.get("size") or 0, "file size",
                                 0, MAX_FILE_BYTES)
            if total > MAX_BUNDLE_BYTES:
                raise ValueError("Update too large. Nothing was changed.")
            for d in delta:
                name = _safe_name(d.get("path"))
                if name in seen:
                    raise ValueError("Duplicate file in update: " + name)
                seen.add(name)
                expected = _require_sha256(d.get("sha256"),
                                           "Update file")
                # file:// sirf direct local/simulated call ke
                # liye; manifest flow (check_update) HTTPS hi
                # deta hai.
                durl = _validate_url(d.get("url"), "update file URL",
                                     allow_file=True)
                req = urllib.request.Request(
                    durl, headers={"User-Agent": "STRATEX-OTA/1.0"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    _check_final_url(resp, allow_file=True)
                    data = _read_capped(resp, MAX_FILE_BYTES,
                                        "Update file")
                if hashlib.sha256(data).hexdigest() != expected:
                    raise ValueError(
                        "Update file did not verify. "
                        "Nothing was changed.")
                declared = _as_int(d.get("size") or 0, "file size",
                                   0, MAX_FILE_BYTES)
                if declared and len(data) != declared:
                    raise ValueError(
                        "Update file did not verify. "
                        "Nothing was changed.")
                target = os.path.join(bundle_dir, name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with open(target, "wb") as out:
                    out.write(data)
                names.append(name)
                done += len(data)
                if total:
                    _PROGRESS["percent"] = min(
                        99, int(done * 100 / total))
            _PROGRESS.update({"state": "applying", "percent": 100})
            _activate(bundle_dir, names, version, build_id)
            shutil.rmtree(bundle_dir, ignore_errors=True)
            _PROGRESS = {"state": "applied", "percent": 100,
                         "version": version, "error": "",
                         "needs_engine_restart": any(
                             n.endswith((".py", ".pyc"))
                             for n in names),
                         "message": "Updated to v" + version}
            return
        # Bundle: sha256 lazmi (64-hex), URL HTTPS/localhost
        # (file:// sirf direct local/simulated call).
        expected = _require_sha256(info.get("sha256"))
        bundle_url = _validate_url(info.get("bundle_url"),
                                   "bundle URL", allow_file=True)
        declared_size = _as_int(info.get("size_bytes") or 0,
                                "size_bytes", 0, MAX_BUNDLE_BYTES)
        zip_path = os.path.join(
            _ota_dir(), version + ".zip-" + unique)

        def _fetch_bundle(url):
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "STRATEX-OTA/1.0",
                         "Accept": "application/octet-stream",
                         "Cache-Control": "no-cache"})
            digest = hashlib.sha256()
            done = 0
            total = declared_size
            with urllib.request.urlopen(req, timeout=30) as resp, \
                    open(zip_path, "wb") as out:
                _check_final_url(resp, allow_file=True)
                if not total:
                    try:
                        total = int(resp.headers.get(
                            "Content-Length") or 0)
                    except Exception:
                        total = 0
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    done += len(chunk)
                    if done > MAX_BUNDLE_BYTES:
                        raise ValueError(
                            "Update too large. Nothing was changed.")
                    out.write(chunk)
                    digest.update(chunk)
                    if total:
                        _PROGRESS["percent"] = min(
                            99, int(done * 100 / total))
            return digest.hexdigest(), done

        got, got_size = _fetch_bundle(bundle_url)
        if got != expected:
            # Cached purana bundle mila ho sakta hai: GitHub
            # API asset-id se taaza bundle ek dafa aur lo.
            repo = _github_repo_from_url(bundle_url)
            retry_url = ""
            if repo and "api.github.com" not in bundle_url:
                try:
                    fresh = _fetch_manifest_via_github_api(repo)
                    _validate_manifest(fresh, bundle_url)
                    if str(fresh.get("build_id") or "") == build_id \
                            and _require_sha256(
                                fresh.get("sha256")) == expected:
                        retry_url = str(
                            fresh.get("_api_bundle_url") or "")
                except Exception:
                    retry_url = ""
            if retry_url:
                got, got_size = _fetch_bundle(retry_url)
        if got != expected or (declared_size
                               and got_size != declared_size):
            raise ValueError(
                "Update file did not verify. Nothing was changed.")
        _PROGRESS.update({"state": "applying", "percent": 100})
        names = _safe_extract(zip_path, bundle_dir)
        _activate(bundle_dir, names, version, build_id)
        shutil.rmtree(bundle_dir, ignore_errors=True)
        _PROGRESS = {"state": "applied", "percent": 100,
                     "version": version, "error": "",
                     "needs_engine_restart": any(
                         n.endswith((".py", ".pyc")) for n in names),
                     "message": "Updated to v" + version}
    except Exception as exc:
        _PROGRESS = {"state": "error", "percent": 0,
                     "version": version,
                     "error": str(exc)[:180],
                     "message": "Update failed. Current version "
                                "is unchanged."}
    finally:
        if zip_path:
            try:
                os.remove(zip_path)
            except OSError:
                pass


def confirm_boot():
    """Sirf tab confirm jab pending slot asal me maujood ho;
    slot gayab ho to jhooti success nahi, pending rehta hai
    taake boot-budget rollback chale."""
    with _LOCK, _STATE_LOCK:
        st = _state()
        if not st.get("pending_confirm"):
            return {"ok": True,
                    "active_version": st["active_version"]}
        slot_path = _slot_dir(str(st.get("active_slot") or ""))
        if not slot_path or not os.path.isdir(slot_path) \
                or os.path.islink(slot_path):
            return {"ok": False,
                    "error": "Updated version is not available.",
                    "active_version": st["active_version"]}
        st.update({"pending_confirm": False, "boot_attempts": 0})
        _save_json(_state_path(), st)
        _cleanup_locked(st["active_version"])
        return {"ok": True, "active_version": st["active_version"]}


def boot_check():
    """Engine start par ek dafa: confirm na hui update 2 boot
    fail ho to purani files wapas (rollback)."""
    if _BOOT_COUNTED[0]:
        return {"ok": True}
    _BOOT_COUNTED[0] = True
    try:
        with _LOCK, _STATE_LOCK:
            st = _state()
            if not st.get("pending_confirm"):
                return {"ok": True}
            st["boot_attempts"] = st.get("boot_attempts", 0) + 1
            if st["boot_attempts"] > 2:
                restored = _restore_backup()
                st.update({
                    "previous_slot": st.get("active_slot", ""),
                    "active_slot": restored,
                    "previous_version": st["active_version"],
                    "active_version": st.get("previous_version")
                    or BUNDLE_VERSION,
                    "previous_build_id": st.get("active_build_id", ""),
                    "active_build_id": st.get("previous_build_id", "")
                    if restored else "",
                    "pending_confirm": False, "boot_attempts": 0,
                    "rolled_back_at": int(time.time())})
                _save_json(_state_path(), st)
                return {"ok": True, "rolled_back": True}
            _save_json(_state_path(), st)
    except Exception:
        pass
    return {"ok": True}


def handle_action(data):
    """OTA API. Returns (obj, http_code). Short English only."""
    if not isinstance(data, dict):
        return {"error": "Bad update request."}, 400
    action = str(data.get("ota_action") or "").strip().lower()
    if action.startswith("telegram_"):
        # Telegram backend par (Samran 2026-12-29)
        import telegram_bot
        return telegram_bot.handle_action(data)
    try:
        if action == "check":
            return check_update(
                force=_as_bool(data.get("manual", False),
                               "manual")), 200
        if action == "status":
            st = _state()
            return {"ok": True, "progress": dict(_PROGRESS),
                    "active_version": st["active_version"],
                    "active_build_id": st.get("active_build_id", ""),
                    "pending_confirm": bool(
                        st.get("pending_confirm"))}, 200
        if action == "confirm":
            result = confirm_boot()
            return result, 200 if result.get("ok") else 409
        if action == "snooze":
            build_id = str(data.get("build_id") or "")
            if build_id and not _BUILD_RE.match(build_id):
                return {"error": "Bad update build."}, 400
            with _STATE_LOCK:
                st = _state()
                st.update({"snoozed_build_id": build_id,
                           "snoozed_until": int(time.time()) + 900})
                _save_json(_state_path(), st)
            return {"ok": True}, 200
        if action == "rollback":
            with _LOCK, _STATE_LOCK:
                st = _state()
                restored = _restore_backup()
                st.update({
                    "previous_slot": st.get("active_slot", ""),
                    "active_slot": restored,
                    "previous_version": st["active_version"],
                    "active_version": st.get("previous_version")
                    or BUNDLE_VERSION,
                    "previous_build_id": st.get("active_build_id", ""),
                    "active_build_id": st.get("previous_build_id", "")
                    if restored else "",
                    "pending_confirm": False,
                    "boot_attempts": 0})
                _save_json(_state_path(), st)
            return {"ok": True,
                    "message": "Previous version restored."}, 200
        if action == "download":
            info = check_update(force=True)
            if info.get("full_update_required"):
                return info, 200
            if not info.get("update_available"):
                return info, 200
            with _LOCK:
                if _PROGRESS.get("state") in ("downloading",
                                              "applying"):
                    return {"ok": True,
                            "progress": dict(_PROGRESS)}, 200
                _PROGRESS.update({"state": "downloading",
                                  "percent": 0,
                                  "version": info["version"],
                                  "error": "", "message": ""})
                thread = threading.Thread(
                    target=_download_and_apply, args=(info,),
                    daemon=True)
                thread.start()
            return {"ok": True, "started": True,
                    "version": info["version"]}, 200
        return {"error": "Unknown update action."}, 400
    except Exception as exc:
        return {"ok": False,
                "error": str(exc)[:180],
                "message": "Could not check for updates."}, 200
