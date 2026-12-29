#!/usr/bin/env python3
"""STRATEX self-hosted real-time OTA update server (stdlib only).

Samran 2026-12-29: jab yahan nayi files publish hon, connected
apps ko foran popup mile -- Check for updates dabaye ya na
dabaye. Is liye server teen cheezen deta hai:
  1. GET  /api/ota/latest     build_id + per-file delta manifest
  2. GET  /api/ota/events     Server-Sent Events push channel
                              (upload/rollback par foran event)
  3. POST /api/ota/admin/upload   (X-Admin-Token, zip body)
     POST /api/ota/admin/rollback/<release_id>
     GET  /api/ota/admin/releases, GET /admin/ota (upload page)
     POST /api/ota/telemetry
Downloads: /api/ota/download/<id>/bundle.zip aur
/api/ota/download/<id>/file/<path> (ETag + Range).
Releases data/ota_releases/<release_id>/ me rehte hain, aakhri
10 rakhe jate hain. Manifest HMAC-SHA256 signed hota hai jab
OTA_SIGNING_KEY set ho. Login/data files release me kabhi
nahi ja sakteen (session/accounts/.env reject).
Chalana: OTA_ADMIN_TOKEN=... python3 -m ota_server.server 8899
"""
import hashlib
import hmac
import io
import json
import os
import queue
import re
import shutil
import threading
import time
import urllib.parse
import uuid
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
DATA = os.environ.get("OTA_DATA_DIR") or os.path.join(
    ROOT, "data", "ota_releases")
ADMIN_TOKEN = os.environ.get("OTA_ADMIN_TOKEN", "")
SIGNING_KEY = os.environ.get("OTA_SIGNING_KEY", "")
_LOCK = threading.RLock()
_SUBSCRIBERS = []          # SSE queues (real-time push)
_TELEMETRY = {}
MAX_BUNDLE_BYTES = 64 * 1024 * 1024
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_ZIP_ENTRIES = 512
MAX_TELEMETRY_BYTES = 16 * 1024
MAX_SUBSCRIBERS = 100
_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
_CHANNEL_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
_RELEASE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_ADMIN_FAILS = {}          # ip -> [timestamps]
_ADMIN_HITS = {}           # ip -> [timestamps]
_BLOCKED = ("session.json", "accounts.json", "api_token",
            ".env", "trade_history", "trade_results")
_ALLOWED = re.compile(
    r"^(index\.html|static/[\w./-]+|[\w./-]+\.(?:py|pyc)|"
    r"pyquotex/[\w./-]+\.(?:py|pyc)|"
    r"realtime_hub/[\w./-]+\.(?:py|pyc)|"
    r"ota_server/[\w./-]+\.(?:py|pyc)|"
    r"realtime_hub/static/index\.html)$")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.tmp-%d-%s" % (path, os.getpid(), uuid.uuid4().hex)
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        try:
            os.remove(tmp)
        except OSError:
            pass


def _valid_version(value, what="version"):
    value = str(value or "").strip()
    if not _VERSION_RE.match(value):
        raise ValueError("Bad " + what + ".")
    return value


def _valid_channel(value):
    value = str(value or "stable").strip().lower()
    if not _CHANNEL_RE.match(value):
        raise ValueError("Bad channel.")
    return value


def _valid_apk_url(value):
    value = str(value or "").strip()
    if not value:
        return ""
    parsed = urllib.parse.urlparse(value)
    host = (parsed.hostname or "").lower()
    if parsed.username or parsed.password or not host or (
            parsed.scheme != "https" and not (
                parsed.scheme == "http" and host in (
                    "localhost", "127.0.0.1", "::1"))):
        raise ValueError("Bad apk_url.")
    return value


def _as_bool(value, what="mandatory"):
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in (
            "true", "false", "1", "0", "yes", "no"):
        return value.strip().lower() in ("true", "1", "yes")
    raise ValueError("Bad " + what + ".")


def _build_number(build_id):
    head = str(build_id or "").split("-", 1)[0]
    return int(head) if head.isdigit() else 0


def _parse_range(header, length):
    """Range header -> (start, end) inclusive, ya ValueError.
    Suffix range (bytes=-500) support; multi-range reject."""
    if length <= 0:
        raise ValueError("range")
    value = str(header or "").strip()
    if not value.startswith("bytes=") or "," in value:
        raise ValueError("range")
    lo, sep, hi = value[6:].partition("-")
    if not sep:
        raise ValueError("range")
    lo, hi = lo.strip(), hi.strip()
    if not lo and not hi:
        raise ValueError("range")
    if not lo:  # suffix: aakhri N bytes
        if not hi.isdigit() or int(hi) <= 0:
            raise ValueError("range")
        return max(0, length - int(hi)), length - 1
    if not lo.isdigit():
        raise ValueError("range")
    start = int(lo)
    if start >= length:
        raise ValueError("range")
    if not hi:
        return start, length - 1
    if not hi.isdigit() or int(hi) < start:
        raise ValueError("range")
    return start, min(int(hi), length - 1)


def sign_manifest(manifest):
    if not SIGNING_KEY:
        return ""
    body = json.dumps(
        {k: v for k, v in manifest.items() if k != "signature"},
        sort_keys=True).encode()
    return hmac.new(SIGNING_KEY.encode(), body,
                    hashlib.sha256).hexdigest()


def broadcast(event):
    """Upload/rollback ke foran baad har connected app ko push."""
    dead = []
    for q in list(_SUBSCRIBERS):
        try:
            q.put_nowait(event)
        except Exception:
            dead.append(q)
    for q in dead:
        if q in _SUBSCRIBERS:
            _SUBSCRIBERS.remove(q)
    return len(_SUBSCRIBERS)


def _release_dir(release_id):
    release_id = str(release_id or "")
    if not _RELEASE_RE.match(release_id) or ".." in release_id:
        raise ValueError("Bad release id.")
    return os.path.join(DATA, release_id)


def _active_path():
    return os.path.join(DATA, "active.json")


def _active_map():
    """Per-channel active pointers; purana {release_id} shape
    stable channel samjha jata hai (migration)."""
    try:
        with open(_active_path(), encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    channels = data.get("channels")
    if isinstance(channels, dict):
        return {str(k): str(v) for k, v in channels.items()
                if _CHANNEL_RE.match(str(k))
                and _RELEASE_RE.match(str(v)) and ".." not in str(v)}
    rid = str(data.get("release_id") or "")
    return {"stable": rid} if rid and _RELEASE_RE.match(rid) else {}


def _set_active(channel, release_id):
    channels = _active_map()
    channels[channel] = release_id
    _atomic_write_json(_active_path(), {
        "channels": channels,
        # Back-compat: purane readers ke liye stable pointer.
        "release_id": channels.get("stable", "")})


def _read_manifest(release_id):
    with open(os.path.join(_release_dir(release_id),
                           "manifest.json"), encoding="utf-8") as f:
        manifest = json.load(f)
    if not isinstance(manifest, dict):
        raise ValueError("Bad manifest.")
    return manifest


def active_release(channel="stable"):
    try:
        rid = _active_map().get(_valid_channel(channel), "")
        return _read_manifest(rid) if rid else None
    except Exception:
        return None


def list_releases():
    out = []
    if os.path.isdir(DATA):
        for rid in os.listdir(DATA):
            if not _RELEASE_RE.match(rid) or ".." in rid:
                continue
            mp = os.path.join(DATA, rid, "manifest.json")
            if os.path.isfile(mp) and not os.path.islink(mp):
                try:
                    manifest = _read_manifest(rid)
                except Exception:
                    continue
                if str(manifest.get("release_id") or rid) != rid:
                    continue
                out.append(manifest)
    out.sort(key=lambda m: (int(m.get("created_at") or 0)
                            if str(m.get("created_at") or "").isdigit()
                            else 0,
                            _build_number(m.get("build_id"))),
             reverse=True)
    return out


def publish_zip(zip_bytes, version, notes=None, mandatory=False,
                channel="stable", min_native="1.0.0", apk_url="",
                rollout=100):
    """Zip validate + hash + atomic promote + real-time push."""
    version = _valid_version(version)
    channel = _valid_channel(channel)
    min_native = _valid_version(min_native, "min_native_version")
    apk_url = _valid_apk_url(apk_url)
    mandatory = _as_bool(mandatory)
    if isinstance(rollout, bool):
        raise ValueError("Bad rollout_percent.")
    try:
        rollout = int(rollout)
    except Exception:
        raise ValueError("Bad rollout_percent.")
    if rollout < 0 or rollout > 100:
        raise ValueError("Bad rollout_percent.")
    if notes is None:
        notes = []
    if isinstance(notes, str):
        notes = [notes]
    if not isinstance(notes, (list, tuple)) or not all(
            isinstance(n, str) for n in notes):
        raise ValueError("Bad notes.")
    if not isinstance(zip_bytes, (bytes, bytearray)) \
            or not zip_bytes or len(zip_bytes) > MAX_BUNDLE_BYTES:
        raise ValueError("Release bundle missing or too large.")
    zip_bytes = bytes(zip_bytes)
    files, seen, total = {}, set(), 0
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        infos = [i for i in zf.infolist()
                 if i.filename.replace("\\", "/").strip("/")]
        if len(infos) > MAX_ZIP_ENTRIES:
            raise ValueError("Release has too many files.")
        for info in infos:
            name = info.filename.replace("\\", "/").lstrip("/")
            if name.endswith("/"):
                continue
            if (info.external_attr >> 16) & 0o170000 == 0o120000:
                raise ValueError("Blocked file in release: " + name)
            if info.flag_bits & 0x1:
                raise ValueError("Blocked file in release: " + name)
            parts = [p.lower() for p in name.split("/") if p]
            if (".." in parts or "." in parts
                    or parts[-1] in _BLOCKED
                    or parts[-1].startswith(".env")
                    or any(p in ("session", "accounts",
                                 "feed_accounts")
                           for p in parts[:-1])
                    or not _ALLOWED.match(name)):
                raise ValueError("Blocked file in release: " + name)
            if name in seen:
                raise ValueError("Duplicate file in release: " + name)
            seen.add(name)
            if info.file_size > MAX_FILE_BYTES:
                raise ValueError("Release file too large: " + name)
            total += info.file_size
            if total > MAX_BUNDLE_BYTES:
                raise ValueError("Release bundle too large.")
            data = zf.read(info)
            if len(data) != info.file_size:
                raise ValueError("Release bundle is corrupt.")
            files[name] = {"sha256": _sha(data), "size": len(data),
                           "_data": data}
    if not files:
        raise ValueError("Release bundle is empty.")
    build_id = "%d-%s%s" % (int(time.time() * 1000),
                            _sha(zip_bytes)[:8],
                            uuid.uuid4().hex[:6])
    release_id = build_id
    manifest = {
        "release_id": release_id, "build_id": build_id,
        "version": version, "channel": channel,
        "min_native_version": min_native,
        "mandatory": mandatory,
        "rollout_percent": rollout,
        "notes": [n[:300] for n in notes][:6],
        "bundle_url": "/api/ota/download/%s/bundle.zip" % release_id,
        "bundle_sha256": _sha(zip_bytes),
        "bundle_size_bytes": len(zip_bytes),
        "size_bytes": len(zip_bytes), "sha256": _sha(zip_bytes),
        "apk_url": apk_url, "created_at": int(time.time()),
        "files": {name: {"sha256": m["sha256"], "size": m["size"],
                         "url": "/api/ota/download/%s/file/%s"
                                % (release_id, name)}
                  for name, m in files.items()},
    }
    manifest["signature"] = sign_manifest(manifest)
    with _LOCK:
        os.makedirs(DATA, exist_ok=True)
        staging = _release_dir(
            release_id + ".staging-" + uuid.uuid4().hex)
        final = _release_dir(release_id)
        try:
            os.makedirs(os.path.join(staging, "files"))
            with open(os.path.join(staging, "bundle.zip"), "wb") as f:
                f.write(zip_bytes)
            for name, m in files.items():
                target = os.path.join(staging, "files", name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with open(target, "wb") as f:
                    f.write(m["_data"])
            _atomic_write_json(
                os.path.join(staging, "manifest.json"), manifest)
            if os.path.exists(final):
                raise ValueError("Release already exists.")
            os.replace(staging, final)
        finally:
            if os.path.isdir(staging):
                shutil.rmtree(staging, ignore_errors=True)
        _set_active(channel, release_id)
        # Retention: aakhri 10, lekin kisi bhi channel ka
        # active release kabhi delete nahi.
        protected = set(_active_map().values()) | {release_id}
        rels = [r["release_id"] for r in list_releases()]
        for old in rels[10:]:
            if old not in protected:
                shutil.rmtree(_release_dir(old), ignore_errors=True)
    broadcast({"type": "ota_update_available",
               "release_id": release_id, "build_id": build_id,
               "version": manifest["version"], "channel": channel,
               "size_bytes": manifest["bundle_size_bytes"],
               "mandatory": manifest["mandatory"],
               "notes": manifest["notes"]})
    return manifest


def rollback(release_id, channel=None):
    with _LOCK:
        manifest = _read_manifest(release_id)
        channel = _valid_channel(
            channel or manifest.get("channel") or "stable")
        # Fresh push_id: purani release par wapas jaana bhi
        # clients ko naya update lage, snooze/latest par na ruke.
        manifest["build_id"] = "%d-rb%s%s" % (
            int(time.time() * 1000), str(release_id)[-8:],
            uuid.uuid4().hex[:6])
        manifest["channel"] = channel
        manifest["signature"] = sign_manifest(manifest)
        _atomic_write_json(
            os.path.join(_release_dir(release_id), "manifest.json"),
            manifest)
        _set_active(channel, release_id)
    broadcast({"type": "ota_update_available",
               "release_id": release_id,
               "build_id": manifest["build_id"],
               "version": manifest["version"], "channel": channel,
               "size_bytes": manifest.get("bundle_size_bytes", 0),
               "mandatory": bool(manifest.get("mandatory")),
               "notes": manifest.get("notes") or []})
    return manifest


def latest(current_version="", current_build_id="",
           native_version="1.0.0", channel="stable",
           client_files=None, device_id=""):
    channel = _valid_channel(channel)
    manifest = active_release(channel)
    if not manifest:
        return {"update_available": False, "release": None,
                "delta_files": [], "download_size_bytes": 0}
    def ver(t):
        p = [int("".join(c for c in x if c.isdigit()) or 0)
             for x in str(t or "0").split(".")]
        return tuple((p + [0, 0, 0])[:3])
    # Naya version/hotfix, ya rollback (purana version, fresh
    # bara build_id) -- dono update hain.
    newer = bool(manifest.get("build_id")
                 and manifest["build_id"] != current_build_id
                 and (ver(manifest.get("version"))
                      >= ver(current_version)
                      or _build_number(manifest.get("build_id"))
                      > _build_number(current_build_id)))
    # Rollout: device_id par deterministic bucket.
    try:
        rollout = int(manifest.get("rollout_percent", 100))
    except Exception:
        rollout = 100
    rollout = max(0, min(100, rollout))
    if newer and rollout < 100:
        seed = str(device_id or current_build_id
                   or current_version or "")
        bucket = int(hashlib.sha256(
            (seed + ":" + str(manifest.get("build_id"))).encode()
        ).hexdigest()[:8], 16) % 100
        if not seed or bucket >= rollout:
            newer = False
    files_meta = manifest.get("files")
    if not isinstance(files_meta, dict):
        files_meta = {}
    if client_files is not None and not isinstance(client_files, dict):
        raise ValueError("Bad client files.")
    delta, size = [], 0
    for name, meta in files_meta.items():
        if not isinstance(meta, dict):
            continue
        if (client_files or {}).get(name) != meta.get("sha256"):
            delta.append({"path": name, "sha256": meta.get("sha256"),
                          "size": meta.get("size", 0),
                          "url": meta.get("url", "")})
            try:
                size += int(meta.get("size") or 0)
            except Exception:
                pass
    if not client_files:      # base maloom nahi: poora bundle
        delta, size = [], int(manifest.get("bundle_size_bytes") or 0)
    return {"update_available": bool(newer), "release": manifest,
            "delta_files": delta, "download_size_bytes": size,
            "full_update_required":
                ver(native_version)
                < ver(manifest.get("min_native_version"))}


_ADMIN_HTML = """<!doctype html><meta charset=utf-8>
<title>STRATEX OTA</title>
<body style="background:#0b101b;color:#e5edf9;font-family:sans-serif;
padding:24px;max-width:560px;margin:auto">
<h2>STRATEX OTA Releases</h2>
<p>Upload changed-files zip. Connected apps get the popup live.</p>
<input id=tok type=password placeholder="Admin token" style="width:100%">
<input id=ver placeholder="Version e.g. 1.2.0" style="width:100%">
<input id=notes placeholder="Notes" style="width:100%">
<label><input id=mand type=checkbox> Mandatory</label>
<input id=file type=file accept=".zip" style="width:100%">
<button onclick=up() style="width:100%;padding:12px">Upload &amp; Push Live</button>
<pre id=out></pre><div id=rels></div>
<script>
async function up(){const f=document.getElementById('file').files[0];
const q=new URLSearchParams({version:ver.value,notes:notes.value,
mandatory:mand.checked?'1':'0'});
const r=await fetch('/api/ota/admin/upload?'+q,{method:'POST',
headers:{'X-Admin-Token':tok.value},body:await f.arrayBuffer()});
out.textContent=await r.text();load();}
async function load(){const r=await fetch('/api/ota/admin/releases',
{headers:{'X-Admin-Token':tok.value}});rels.textContent=await r.text();}
</script></body>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _client_ip(self):
        return str(self.client_address[0]) if self.client_address else "?"

    def _rate_limited(self, table, limit, window=60):
        now = time.time()
        with _LOCK:
            hits = [t for t in table.get(self._client_ip(), [])
                    if now - t < window]
            table[self._client_ip()] = hits
            return len(hits) >= limit

    def _record(self, table):
        with _LOCK:
            table.setdefault(self._client_ip(), []).append(time.time())
            # Table unbounded na barhe.
            if len(table) > 10000:
                table.clear()

    def _admin_ok(self):
        """Token bytes compare (non-ASCII par crash nahi) +
        failed attempts par rate limit."""
        if self._rate_limited(_ADMIN_FAILS, 10):
            return False
        token = self.headers.get("X-Admin-Token", "")
        ok = bool(ADMIN_TOKEN) and hmac.compare_digest(
            str(token).encode("utf-8", "surrogatepass"),
            ADMIN_TOKEN.encode("utf-8", "surrogatepass"))
        if not ok:
            self._record(_ADMIN_FAILS)
        return ok

    def _admin_gate(self):
        """True agar request aage ja sakti hai; warna jawab
        bhej diya gaya hai. Body parhne se PEHLE call karo."""
        if self._rate_limited(_ADMIN_HITS, 120):
            self._json({"error": "rate limited"}, 429)
            return False
        self._record(_ADMIN_HITS)
        if self._rate_limited(_ADMIN_FAILS, 10):
            self._json({"error": "rate limited"}, 429)
            return False
        if not self._admin_ok():
            self._json({"error": "unauthorized"}, 401)
            return False
        return True

    def _content_length(self, cap):
        raw = self.headers.get("Content-Length")
        if raw is None:
            return 0
        try:
            length = int(str(raw).strip())
        except Exception:
            raise ValueError("Bad Content-Length.")
        if length < 0 or length > cap:
            raise ValueError("Request body too large.")
        return length

    def _read_body(self, cap):
        length = self._content_length(cap)
        body = self.rfile.read(length) if length else b""
        if len(body) != length:
            raise ValueError("Incomplete request body.")
        return body

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path, qs = parsed.path, urllib.parse.parse_qs(parsed.query)
        if path == "/admin/ota":
            body = _ADMIN_HTML.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if path == "/api/ota/latest":
            cf = {}
            raw_files = qs.get("files", [None])[0]
            if raw_files:
                if len(raw_files) > 256 * 1024:
                    return self._json({"error": "bad files"}, 400)
                try:
                    cf = json.loads(raw_files)
                except Exception:
                    return self._json({"error": "bad files"}, 400)
                if not isinstance(cf, dict) or len(cf) > MAX_ZIP_ENTRIES \
                        or not all(isinstance(k, str)
                                   and isinstance(v, str)
                                   and re.match(r"^[0-9a-f]{64}$", v)
                                   for k, v in cf.items()):
                    return self._json({"error": "bad files"}, 400)
            try:
                return self._json(latest(
                    qs.get("current_version", [""])[0][:32],
                    qs.get("current_build_id", [""])[0][:128],
                    qs.get("native_version", ["1.0.0"])[0][:32],
                    qs.get("channel", ["stable"])[0], cf,
                    qs.get("device_id", [""])[0][:128]))
            except ValueError as exc:
                return self._json({"error": str(exc)}, 400)
        if path == "/api/ota/events":   # real-time push (SSE)
            with _LOCK:
                if len(_SUBSCRIBERS) >= MAX_SUBSCRIBERS:
                    return self._json({"error": "too many clients"}, 503)
                q = queue.Queue(maxsize=16)
                _SUBSCRIBERS.append(q)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while True:
                    try:
                        event = q.get(timeout=25)
                        self.wfile.write(
                            ("data: " + json.dumps(event)
                             + "\n\n").encode())
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
            except Exception:
                pass
            finally:
                with _LOCK:
                    if q in _SUBSCRIBERS:
                        _SUBSCRIBERS.remove(q)
            return
        if path == "/api/ota/admin/releases":
            if not self._admin_gate():
                return
            return self._json({
                "releases": list_releases(),
                "active": _active_map(),
                "connected_clients": len(_SUBSCRIBERS),
                "telemetry": dict(_TELEMETRY)})
        m = re.match(r"^/api/ota/download/([\w.-]+)/(bundle\.zip|"
                     r"file/(.+))$", path)
        if m:
            rid = m.group(1)
            try:
                if m.group(2) == "bundle.zip":
                    target = os.path.join(_release_dir(rid),
                                          "bundle.zip")
                else:
                    name = urllib.parse.unquote(m.group(3))
                    if not _ALLOWED.match(name) or ".." in name.split("/"):
                        return self._json({"error": "bad path"}, 400)
                    root = os.path.realpath(
                        os.path.join(_release_dir(rid), "files"))
                    target = os.path.realpath(os.path.join(root, name))
                    if not target.startswith(root + os.sep):
                        return self._json({"error": "bad path"}, 400)
            except ValueError:
                return self._json({"error": "bad path"}, 400)
            if not os.path.isfile(target) or os.path.islink(target):
                return self._json({"error": "not found"}, 404)
            length = os.path.getsize(target)
            start, end, code = 0, length - 1, 200
            rng = self.headers.get("Range", "")
            if rng:
                try:
                    start, end = _parse_range(rng, length)
                    code = 206
                except ValueError:
                    body = json.dumps(
                        {"error": "range not satisfiable"}).encode()
                    self.send_response(416)
                    self.send_header("Content-Range",
                                     "bytes */%d" % length)
                    self.send_header("Content-Type",
                                     "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
            with open(target, "rb") as f:
                f.seek(start)
                chunk = f.read(end - start + 1)
            self.send_response(code)
            self.send_header("ETag", '"' + _sha(chunk)[:16] + '"'
                             if code == 200 else
                             '"%d-%d-%d"' % (length, start, end))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "immutable")
            self.send_header("Content-Length", str(len(chunk)))
            if code == 206:
                self.send_header(
                    "Content-Range",
                    "bytes %d-%d/%d" % (start, end, length))
            self.end_headers()
            self.wfile.write(chunk)
            return
        return self._json({"error": "not found"}, 404)

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path, qs = parsed.path, urllib.parse.parse_qs(parsed.query)
        if path == "/api/ota/telemetry":
            try:
                body = self._read_body(MAX_TELEMETRY_BYTES)
                event = json.loads(body or b"{}")
                if not isinstance(event, dict):
                    raise ValueError("bad telemetry")
                key = str(event.get("event") or "unknown")[:64]
                if not re.match(r"^[A-Za-z0-9_.:-]+$", key):
                    key = "unknown"
                with _LOCK:
                    if key in _TELEMETRY or len(_TELEMETRY) < 100:
                        _TELEMETRY[key] = _TELEMETRY.get(key, 0) + 1
            except Exception:
                return self._json({"ok": False,
                                   "error": "bad telemetry"}, 400)
            return self._json({"ok": True})
        # Admin: auth + rate-limit body parhne se PEHLE.
        if path.startswith("/api/ota/admin/"):
            if not self._admin_gate():
                return
            try:
                if path == "/api/ota/admin/upload":
                    body = self._read_body(MAX_BUNDLE_BYTES)
                    manifest = publish_zip(
                        body, qs.get("version", [""])[0],
                        [n for n in qs.get("notes", [""])[0].split("|")
                         if n],
                        qs.get("mandatory", ["0"])[0],
                        qs.get("channel", ["stable"])[0],
                        qs.get("min_native_version", ["1.0.0"])[0],
                        qs.get("apk_url", [""])[0],
                        qs.get("rollout_percent", ["100"])[0])
                    return self._json(
                        {"ok": True, "release": manifest,
                         "pushed_to": len(_SUBSCRIBERS)})
                m = re.match(r"^/api/ota/admin/rollback/([\w.-]+)$",
                             path)
                if m:
                    self._read_body(MAX_TELEMETRY_BYTES)
                    return self._json(
                        {"ok": True,
                         "release": rollback(
                             m.group(1),
                             qs.get("channel", [None])[0])})
            except Exception as exc:
                return self._json({"ok": False, "error": str(exc)}, 400)
            return self._json({"error": "not found"}, 404)
        return self._json({"error": "not found"}, 404)


def main(port=8899):
    os.makedirs(DATA, exist_ok=True)
    host = os.environ.get("OTA_HOST", "127.0.0.1")
    if host not in ("127.0.0.1", "localhost", "::1") \
            and not ADMIN_TOKEN:
        raise SystemExit(
            "OTA_ADMIN_TOKEN lazmi hai jab OTA_HOST loopback na ho")
    print("STRATEX OTA server on", host, port)
    ThreadingHTTPServer((host, port), Handler).serve_forever()


if __name__ == "__main__":
    import sys
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 8899)
