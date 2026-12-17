"""
vctube_onrender_com — Multi-Platform Media Downloader, Playlist Episode Merger & Studio.

Supports:
  - YouTube (watch, shorts, playlists, mixes), Facebook (share/r/, share/v/, watch, reels),
    Instagram (reels/videos via yt-dlp; photos/carousels via gallery-dl fallback), and direct links
  - Checkpointed background job queue (download while navigating/revisiting, Resume/Retry)
  - Audio extraction (MP3, M4A, Opus, WAV, FLAC, AAC, WebM) & bitrates (64k–320k/Best)
  - Video download (144p–2160p/Best) in MP4 / MKV / WebM
  - Playlist expansion + range selection + Smart Episode Sort (ep-1, ep-2, ep-3...) + Combine/Group MP3/Video merge
  - Multi-account Webshare proxy rotation (10-IP pools + rotating gateways) + direct fallback + optional cookies.txt
  - Backwards-compatible GET/POST /?url=...&format=... legacy vctube endpoint
"""
from __future__ import annotations

import atexit
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import hmac
import json
import logging
from logging.handlers import RotatingFileHandler
import mimetypes
import os
from pathlib import Path
import re
import shutil
import tempfile
import threading
import time
import traceback
import uuid
import zipfile
from typing import Any, Dict, List, Optional

BASE_DIR = os.path.abspath(os.path.dirname(__file__))


def _load_dotenv(env_path: str) -> None:
    if not os.path.isfile(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                ln = raw_line.strip()
                if not ln or ln.startswith("#") or "=" not in ln:
                    continue
                k, v = ln.split("=", 1)
                k, v = k.strip(), v.strip()
                if len(v) >= 2 and ((v[0] == v[-1] == '"') or (v[0] == v[-1] == "'")):
                    v = v[1:-1]
                if k and k not in os.environ:
                    os.environ[k] = v
    except OSError:
        pass


_load_dotenv(os.path.join(BASE_DIR, ".env"))

from flask import Flask, jsonify, render_template, request, send_file  # noqa: E402
import yt_dlp  # noqa: E402

from media_engine import (  # noqa: E402
    DownloadCancelledError,
    VALID_AUDIO_BITRATES,
    VALID_AUDIO_FORMATS,
    VALID_COOKIE_MODES,
    VALID_ENGINES,
    VALID_GROUP_MODES,
    VALID_MODES,
    VALID_PLAYER_CLIENTS,
    VALID_VIDEO_CONTAINERS,
    VALID_VIDEO_QUALITIES,
    download_media_item,
    expand_and_inspect_urls,
    find_ffmpeg,
    merge_media_files,
    parse_urls_input,
    sanitize_filename,
)
from media_sorter import VALID_SORT_MODES  # noqa: E402
from proxy_manager import (  # noqa: E402
    HAS_CURL_CFFI,
    HAS_FREE_PROXY,
    VALID_STRATEGIES,
    proxy_manager,
)

# ── Secret-safe Logging ──────────────────────────────────────────────────────

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("vctube")

_LOG_SECRET_RE = re.compile(
    r"((https?|socks5h?)://[^:\s/@]+:[^@\s/@]+@|Token\s+[A-Za-z0-9]{12,})"
)


def _mask_log_secrets(msg: str) -> str:
    def _sub(m: re.Match) -> str:
        val = m.group(0)
        if "://" in val and val.endswith("@"):
            scheme = val.split("://", 1)[0]
            return f"{scheme}://***:***@"
        if val.startswith("Token "):
            return "Token ***"
        return "***"

    return _LOG_SECRET_RE.sub(_sub, msg or "")


class _MemoryLogHandler(logging.Handler):
    def __init__(self, maxlen: int = 1000) -> None:
        super().__init__()
        self._buf: deque = deque(maxlen=maxlen)
        self._lock = threading.Lock()
        self.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", "%H:%M:%S"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            text = _mask_log_secrets(self.format(record))
            entry = {
                "ts": record.created,
                "level": record.levelname,
                "logger": record.name,
                "text": text,
            }
            with self._lock:
                self._buf.append(entry)
        except Exception:
            pass

    def get_entries(self, level: str = "all", limit: int = 350) -> List[dict]:
        with self._lock:
            items = list(self._buf)
        lvl = (level or "all").strip().lower()
        if lvl == "error":
            items = [e for e in items if e["level"] in ("ERROR", "CRITICAL", "WARNING")]
        elif lvl == "proxy":
            items = [e for e in items if "proxy" in e["text"].lower() or "429" in e["text"] or "bot" in e["text"].lower()]
        elif lvl == "download":
            items = [e for e in items if "download" in e["text"].lower() or "yt-dlp" in e["text"].lower() or "gallery" in e["text"].lower()]
        elif lvl == "merge":
            items = [e for e in items if "merge" in e["text"].lower() or "ffmpeg" in e["text"].lower()]
        return items[-max(1, min(1000, limit)):]

    def clear(self) -> None:
        with self._lock:
            self._buf.clear()


_MEM_LOG = _MemoryLogHandler()
logging.getLogger().addHandler(_MEM_LOG)

# ── Runtime Directories & Settings ───────────────────────────────────────────

DATA_DIR = os.environ.get("DATA_DIR") or os.path.join(BASE_DIR, "data")
MEDIA_DIR = os.path.join(DATA_DIR, "media")
JOBS_WORK_DIR = os.path.join(DATA_DIR, "work")
STATE_FILE = os.path.join(DATA_DIR, "jobs_state.json")
COOKIES_FILE = os.path.join(DATA_DIR, "cookies.txt")
SETTINGS_FILE = os.path.join(DATA_DIR, "vctube_config.json")
LOG_FILE = os.path.join(DATA_DIR, "vctube.log")

for _d in (DATA_DIR, MEDIA_DIR, JOBS_WORK_DIR):
    os.makedirs(_d, exist_ok=True)

try:
    _fh = RotatingFileHandler(LOG_FILE, maxBytes=2 * 1024 * 1024, backupCount=2, encoding="utf-8")
    _fh.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
    logging.getLogger().addHandler(_fh)
except OSError:
    pass


def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        return max(lo, min(hi, int(os.environ.get(name, str(default)))))
    except ValueError:
        return default


MAX_WORKERS = _env_int("MAX_WORKERS", 3, 1, 8)
MAX_ACTIVE_JOBS = _env_int("MAX_ACTIVE_JOBS", 24, 2, 100)
JOB_TTL_SECONDS = _env_int("JOB_TTL_HOURS", 48, 1, 720) * 3600
DEFAULT_PROXY_ATTEMPTS = _env_int("PROXY_ATTEMPTS", 10, 1, 30)

RUNNING_STATUSES = ("queued", "expanding", "downloading", "merging")
ACTIVE_STATUSES = RUNNING_STATUSES + ("paused",)

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 25 * 1024 * 1024

JOBS: Dict[str, dict] = {}
JOB_CONTROLS: Dict[str, dict] = {}
JOBS_LOCK = threading.RLock()
_ACTIVE_DOWNLOADS: Dict[str, int] = {}
JOB_EXECUTOR = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="vctube-job")
_SAVE_LOCK = threading.Lock()
_SETTINGS_LOCK = threading.RLock()
_DIRTY = threading.Event()
_STATE_MTIME: float = 0.0


@atexit.register
def _shutdown() -> None:
    JOB_EXECUTOR.shutdown(wait=False, cancel_futures=True)


_SETTINGS: Dict[str, Any] = {
    "player_client": "auto",
    "default_engine": "auto",
    "cookie_mode": (
        os.environ.get("YT_COOKIE_MODE", "fallback_only").strip().lower()
        if os.environ.get("YT_COOKIE_MODE", "fallback_only").strip().lower() in VALID_COOKIE_MODES
        else "fallback_only"
    ),
    "max_proxy_attempts": DEFAULT_PROXY_ATTEMPTS,
}


def _normalize_cookies_text(raw: str) -> str:
    """Accept Netscape cookie file OR raw `NAME=VAL; ...` Cookie header string and emit Netscape format."""
    text = (raw or "").replace("\r\n", "\n").strip()
    if not text:
        return ""
    if "# Netscape" in text or "# HTTP Cookie File" in text or any(len(ln.split("\t")) >= 6 for ln in text.splitlines() if ln.strip() and not ln.lstrip().startswith("#")):
        if not text.lstrip().startswith("#"):
            return "# Netscape HTTP Cookie File\n" + text + "\n"
        return text + "\n"
    # Raw header fallback -> Netscape format for .youtube.com
    lines = ["# Netscape HTTP Cookie File"]
    for part in text.split(";"):
        p = part.strip()
        if "=" not in p:
            continue
        k, v = p.split("=", 1)
        k, v = k.strip(), v.strip()
        if not k:
            continue
        sec = "TRUE" if (k.startswith("__Secure-") or k.startswith("__Host-")) else "FALSE"
        lines.append(f".youtube.com\tTRUE\t/\t{sec}\t1893456000\t{k}\t{v}")
    return "\n".join(lines) + "\n"


def _load_settings() -> None:
    if os.path.isfile(SETTINGS_FILE):
        try:
            data = json.loads(open(SETTINGS_FILE, "r", encoding="utf-8").read())
            with _SETTINGS_LOCK:
                if data.get("player_client") in VALID_PLAYER_CLIENTS:
                    _SETTINGS["player_client"] = data["player_client"]
                if data.get("default_engine") in VALID_ENGINES:
                    _SETTINGS["default_engine"] = data["default_engine"]
                if data.get("cookie_mode") in VALID_COOKIE_MODES:
                    _SETTINGS["cookie_mode"] = data["cookie_mode"]
                elif "use_cookies" in data:
                    _SETTINGS["cookie_mode"] = "fallback_only" if data["use_cookies"] else "off"
                if "max_proxy_attempts" in data:
                    _SETTINGS["max_proxy_attempts"] = max(1, min(30, int(data["max_proxy_attempts"])))
        except Exception:
            pass
    env_cookies = (os.environ.get("YT_COOKIES_TXT") or "").strip()
    if env_cookies and not os.path.isfile(COOKIES_FILE):
        try:
            norm = _normalize_cookies_text(env_cookies.replace("\\n", "\n"))
            if norm:
                with open(COOKIES_FILE, "w", encoding="utf-8") as f:
                    f.write(norm)
        except OSError:
            pass


def _save_settings() -> None:
    with _SETTINGS_LOCK:
        tmp = SETTINGS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_SETTINGS, f, indent=2)
        os.replace(tmp, SETTINGS_FILE)


def _active_cookiefile() -> Optional[str]:
    with _SETTINGS_LOCK:
        cm = _SETTINGS.get("cookie_mode", "fallback_only")
    if cm != "off" and os.path.isfile(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 0:
        return COOKIES_FILE
    return None


def _active_cookie_mode() -> str:
    with _SETTINGS_LOCK:
        return str(_SETTINGS.get("cookie_mode", "fallback_only"))


def _cookies_summary() -> Dict[str, Any]:
    if not os.path.isfile(COOKIES_FILE):
        return {"present": False, "bytes": 0, "entries": 0, "domains": [], "signed_in": False}
    try:
        raw = open(COOKIES_FILE, "r", encoding="utf-8", errors="replace").read()
        domains = set()
        names = set()
        entries = 0
        for ln in raw.splitlines():
            s = ln.strip()
            if not s or s.startswith("#"):
                continue
            parts = s.split("\t")
            if len(parts) >= 7:
                entries += 1
                domains.add(parts[0].lstrip("."))
                names.add(parts[5])
        auth_keys = {"SID", "SAPISID", "LOGIN_INFO", "__Secure-1PSID", "__Secure-3PSID"}
        return {
            "present": entries > 0,
            "bytes": len(raw.encode("utf-8")),
            "entries": entries,
            "domains": sorted(domains)[:12],
            "signed_in": bool(names & auth_keys),
        }
    except OSError:
        return {"present": False, "bytes": 0, "entries": 0, "domains": [], "signed_in": False}


# ── File / Download / State Helpers ──────────────────────────────────────────

def _remove_quiet(path: str) -> None:
    try:
        if path and os.path.isfile(path):
            os.remove(path)
    except OSError:
        pass


def _acquire_download_pin(job_ids: List[str]) -> None:
    with JOBS_LOCK:
        for jid in job_ids:
            _ACTIVE_DOWNLOADS[jid] = _ACTIVE_DOWNLOADS.get(jid, 0) + 1


def _release_download_pin(job_ids: List[str]) -> None:
    with JOBS_LOCK:
        for jid in job_ids:
            cur = _ACTIVE_DOWNLOADS.get(jid, 0)
            if cur <= 1:
                _ACTIVE_DOWNLOADS.pop(jid, None)
            else:
                _ACTIVE_DOWNLOADS[jid] = cur - 1


def _send_temp_file_and_cleanup(tmp_path: str, mimetype: str, download_name: str):
    fh = open(tmp_path, "rb")
    try:
        size = os.path.getsize(tmp_path)
        resp = send_file(fh, mimetype=mimetype, as_attachment=True, download_name=download_name, max_age=0)
        resp.headers["Content-Length"] = str(size)
    except Exception:
        fh.close()
        _remove_quiet(tmp_path)
        raise

    @resp.call_on_close
    def _cleanup() -> None:
        try:
            fh.close()
        except Exception:
            pass
        _remove_quiet(tmp_path)

    return resp


def _job_media_dir(job_id: str) -> str:
    return os.path.join(MEDIA_DIR, job_id)


def _job_work_dir(job_id: str) -> str:
    return os.path.join(JOBS_WORK_DIR, job_id)


def _save_state() -> None:
    global _STATE_MTIME
    with JOBS_LOCK:
        snapshot = [dict(j) for j in JOBS.values()]
        _DIRTY.clear()
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        data = json.dumps({"version": 1, "jobs": snapshot}, ensure_ascii=False)
        with _SAVE_LOCK:
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
            os.replace(tmp, STATE_FILE)
            _STATE_MTIME = os.path.getmtime(STATE_FILE)
    except Exception as exc:
        log.warning("Could not save jobs_state.json: %s", exc)
        _DIRTY.set()


def _load_state() -> None:
    global _STATE_MTIME
    if not os.path.isfile(STATE_FILE):
        return
    try:
        data = json.loads(open(STATE_FILE, "r", encoding="utf-8").read())
        _STATE_MTIME = os.path.getmtime(STATE_FILE)
    except Exception as exc:
        log.warning("Could not read jobs_state.json: %s", exc)
        return
    now = time.time()
    restored = 0
    with JOBS_LOCK:
        for j in data.get("jobs", []):
            if not isinstance(j, dict) or not j.get("job_id"):
                continue
            if j.get("status") in ACTIVE_STATUSES:
                j.update(
                    status="error",
                    updated_at=now,
                    message="Interrupted by server restart. Click Retry to resume from checkpoint.",
                )
            JOBS[j["job_id"]] = j
            restored += 1
    if restored:
        log.info("Restored %d job(s) from disk.", restored)
        _save_state()


def _remove_job_files(job_id: str) -> None:
    shutil.rmtree(_job_media_dir(job_id), ignore_errors=True)
    shutil.rmtree(_job_work_dir(job_id), ignore_errors=True)


def _expire_jobs() -> None:
    cutoff = time.time() - JOB_TTL_SECONDS
    with JOBS_LOCK:
        pinned = set(_ACTIVE_DOWNLOADS.keys())
        stale = [
            jid for jid, j in JOBS.items()
            if jid not in pinned and j.get("status") in ("done", "error", "cancelled") and j.get("updated_at", 0) < cutoff
        ]
    for jid in stale:
        with JOBS_LOCK:
            JOBS.pop(jid, None)
            JOB_CONTROLS.pop(jid, None)
        _remove_job_files(jid)
    if stale:
        _save_state()


_LAST_KEEPALIVE_TS = 0.0


def _maybe_self_ping() -> None:
    global _LAST_KEEPALIVE_TS
    base = (os.environ.get("KEEPALIVE_URL") or os.environ.get("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
    if not base:
        return
    with JOBS_LOCK:
        has_active = any(j.get("status") in ACTIVE_STATUSES for j in JOBS.values())
    if not has_active:
        return
    now = time.time()
    if (now - _LAST_KEEPALIVE_TS) < 240:
        return
    _LAST_KEEPALIVE_TS = now
    try:
        import requests as std_req

        std_req.get(f"{base}/ping", timeout=8)
    except Exception:
        pass


def _janitor_loop() -> None:
    ticks = 0
    while True:
        time.sleep(5)
        ticks += 1
        try:
            if _DIRTY.is_set():
                _save_state()
            if ticks % 12 == 0:
                _expire_jobs()
                _maybe_self_ping()
            proxy_manager.maybe_refresh_quotas_bg()
        except Exception:
            log.warning("janitor error:\n%s", traceback.format_exc())


_STARTED = False
_START_LOCK = threading.Lock()


def _ensure_started() -> None:
    global _STARTED
    if _STARTED:
        return
    with _START_LOCK:
        if _STARTED:
            return
        _load_settings()
        _load_state()
        threading.Thread(target=_janitor_loop, daemon=True, name="janitor").start()
        if getattr(proxy_manager, "_env_api_entries", None) or any(
            a.get("api_key") for a in getattr(proxy_manager, "webshare_accounts", [])
        ):
            proxy_manager.maybe_refresh_quotas_bg(interval_sec=0)
        _STARTED = True


# ── Admin Gate ───────────────────────────────────────────────────────────────

def _admin_token() -> str:
    return (os.environ.get("ADMIN_TOKEN") or os.environ.get("PROXY_ADMIN_TOKEN") or "").strip()


def _is_admin_authenticated() -> bool:
    token = _admin_token()
    if not token:
        return True
    supplied = request.headers.get("X-Admin-Token") or request.args.get("token") or ""
    return hmac.compare_digest(supplied.encode("utf-8"), token.encode("utf-8"))


_GUARDED_PREFIXES = ("/api/proxy", "/api/settings", "/api/logs", "/download-logs")


@app.before_request
def _before():
    if request.path in ("/ping", "/health"):
        return None
    _ensure_started()
    if request.path.startswith(_GUARDED_PREFIXES):
        if not _is_admin_authenticated():
            return jsonify({"status": "error", "message": "Admin token required."}), 401
    return None


# ── Background Job Execution & Checkpointing ─────────────────────────────────

def _update_job(job_id: str, persist: bool = False, **fields) -> None:
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return
        j.update(fields)
        j["updated_at"] = time.time()
    _DIRTY.set()
    if persist:
        _save_state()


def _append_job_log(job_id: str, msg: str) -> None:
    clean = _mask_log_secrets(msg)
    ts = time.strftime("%H:%M:%S")
    line = f"[{ts}] {clean}"
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return
        logs = j.setdefault("logs", [])
        logs.append(line)
        if len(logs) > 250:
            del logs[: len(logs) - 250]
    _DIRTY.set()


def _ensure_control(job_id: str) -> dict:
    with JOBS_LOCK:
        ctrl = JOB_CONTROLS.get(job_id)
        if ctrl is None:
            ctrl = {"pause": threading.Event(), "cancel": threading.Event()}
            ctrl["pause"].set()  # unpaused
            JOB_CONTROLS[job_id] = ctrl
        return ctrl


def _check_pause_cancel(job_id: str, ctrl: dict) -> None:
    if ctrl["cancel"].is_set():
        raise DownloadCancelledError("Job cancelled by user")
    if not ctrl["pause"].is_set():
        _update_job(job_id, status="paused", message="Paused — click Resume to continue")
        while not ctrl["pause"].is_set():
            if ctrl["cancel"].is_set():
                raise DownloadCancelledError("Job cancelled by user")
            time.sleep(0.4)
        _update_job(job_id, status="downloading", message="Resuming download...")


def _output_kind_mime(ext: str) -> str:
    low = (ext or "").lower().lstrip(".")
    return {
        "mp3": "audio/mpeg",
        "m4a": "audio/mp4",
        "aac": "audio/aac",
        "opus": "audio/ogg",
        "wav": "audio/wav",
        "flac": "audio/flac",
        "webm": "video/webm",
        "mp4": "video/mp4",
        "mkv": "video/x-matroska",
        "zip": "application/zip",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "png": "image/png",
        "webp": "image/webp",
    }.get(low, mimetypes.guess_type(f"f.{low}")[0] or "application/octet-stream")


def _build_carousel_zip(files: List[str], dest_zip: str) -> str:
    with zipfile.ZipFile(dest_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for idx, p in enumerate(files, 1):
            arc = f"{idx:03d}_{os.path.basename(p)}"
            zf.write(p, arcname=arc)
    return dest_zip


def _unique_media_filename(media_dir: str, desired_name: str) -> str:
    base, ext = os.path.splitext(desired_name)
    cand = f"{base}{ext}"
    n = 2
    while os.path.exists(os.path.join(media_dir, cand)):
        cand = f"{base}_{n}{ext}"
        n += 1
    return cand


def _run_job(job_id: str) -> None:
    ctrl = _ensure_control(job_id)
    with JOBS_LOCK:
        job = dict(JOBS.get(job_id) or {})
    if not job:
        return

    media_dir = _job_media_dir(job_id)
    work_dir = _job_work_dir(job_id)
    os.makedirs(media_dir, exist_ok=True)
    os.makedirs(work_dir, exist_ok=True)

    cfg = job.get("config") or {}
    mode = cfg.get("mode", "audio")
    audio_format = cfg.get("audio_format", "mp3")
    audio_bitrate = cfg.get("audio_bitrate", "128")
    video_quality = cfg.get("video_quality", "360")
    video_container = cfg.get("video_container", "mp4")
    group_mode = cfg.get("group_mode", "separate")
    group_size = max(2, min(100, int(cfg.get("group_size") or 5)))
    sort_mode = cfg.get("sort_mode", "smart_episode")
    download_playlist = bool(cfg.get("download_playlist", False))
    playlist_range = str(cfg.get("playlist_range") or "")
    engine = cfg.get("engine", "auto")
    strategy = cfg.get("proxy_strategy") or getattr(proxy_manager, "strategy", "proxy_then_direct")
    urls = list(cfg.get("urls") or [])

    with _SETTINGS_LOCK:
        player_client = _SETTINGS.get("player_client", "auto")
        max_attempts = int(_SETTINGS.get("max_proxy_attempts", DEFAULT_PROXY_ATTEMPTS))
    cookiefile = _active_cookiefile()
    cookie_mode = _active_cookie_mode()

    try:
        _check_pause_cancel(job_id, ctrl)

        # Phase 1: Expand playlists + smart sort (reused cleanly on Retry!)
        items = list(job.get("items") or [])
        if not items:
            _update_job(job_id, status="expanding", progress=3, message="Inspecting URLs & sorting playlist episodes...")
            _append_job_log(job_id, f"Inspecting {len(urls)} input URL(s) (playlist={download_playlist}, sort={sort_mode})...")
            items = expand_and_inspect_urls(
                urls=urls,
                download_playlist=download_playlist,
                playlist_range=playlist_range,
                sort_mode=sort_mode,
                strategy=strategy,
                cookiefile=cookiefile,
                cookie_mode=cookie_mode,
                player_client=player_client,
                cancel_event=ctrl["cancel"],
            )
            for idx, it in enumerate(items, 1):
                it["order"] = idx
                it["status"] = "pending"
                it["error"] = None
            _update_job(job_id, items=items, total_items=len(items), progress=8, persist=True)
            _append_job_log(job_id, f"Prepared {len(items)} item(s) in {sort_mode} order.")

        total = max(1, len(items))
        uniform_merge = (mode == "audio" and group_mode in ("combined", "group") and total > 1)
        completed_outputs: List[dict] = [o for o in (job.get("outputs") or []) if o.get("type") == "track" and os.path.isfile(os.path.join(media_dir, o.get("filename", "")))]
        done_orders = {int(o.get("order")) for o in completed_outputs if o.get("order") is not None}

        # Phase 2: Download each item cleanly with checkpoints
        _update_job(job_id, status="downloading", message=f"Downloading 0/{total}...")
        track_files_in_order: List[str] = []
        failed_count = 0

        for idx, item in enumerate(items):
            _check_pause_cancel(job_id, ctrl)
            order = int(item.get("order") or (idx + 1))
            base_pct = 8 + int((idx / total) * 76)

            # Checkpoint hit: already downloaded on disk!
            if item.get("status") == "done" and item.get("filename"):
                existing_p = os.path.join(media_dir, item["filename"])
                if os.path.isfile(existing_p) and os.path.getsize(existing_p) > 0:
                    if not item["filename"].lower().endswith(".zip"):
                        track_files_in_order.append(existing_p)
                    continue

            item["status"] = "downloading"
            item["error"] = None
            title_hint = str(item.get("title") or f"Track {order}")
            _update_job(
                job_id,
                items=items,
                current_item=order,
                progress=base_pct,
                message=f"[{order}/{total}] Downloading: {title_hint[:55]}",
            )
            _append_job_log(job_id, f"[{order}/{total}] Starting: {title_hint} ({item['url']})")

            last_hook_ts = [0.0]

            def _on_prog(d: Dict[str, Any]) -> None:
                now = time.time()
                if now - last_hook_ts[0] < 0.7:
                    return
                last_hook_ts[0] = now
                st = d.get("status")
                if st == "downloading":
                    dl_b = d.get("downloaded_bytes") or 0
                    tot_b = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
                    pct_item = int((dl_b * 100) / tot_b) if tot_b else 0
                    spd = d.get("speed") or 0
                    spd_s = f" @ {spd / (1024*1024):.1f} MB/s" if spd else ""
                    overall = min(84, base_pct + int((pct_item / 100.0) * (76 / total)))
                    _update_job(
                        job_id,
                        progress=overall,
                        message=f"[{order}/{total}] {pct_item}%{spd_s}: {title_hint[:45]}",
                    )
                elif st == "finished":
                    _update_job(job_id, message=f"[{order}/{total}] Converting / post-processing: {title_hint[:45]}")

            try:
                res = download_media_item(
                    url=item["url"],
                    work_dir=work_dir,
                    file_prefix=f"item_{order:04d}",
                    mode=mode,
                    audio_format=audio_format,
                    audio_bitrate=audio_bitrate,
                    video_quality=video_quality,
                    video_container=video_container,
                    uniform_audio_for_merge=uniform_merge,
                    engine=engine,
                    strategy=strategy,
                    max_proxy_attempts=max_attempts,
                    cookiefile=cookiefile,
                    cookie_mode=cookie_mode,
                    player_client=player_client,
                    progress_cb=_on_prog,
                    log_cb=lambda m, o=order: _append_job_log(job_id, f"[{o}/{total}] {m}"),
                    cancel_event=ctrl["cancel"],
                )
                extra = res.get("extra_files") or [res["file_path"]]
                real_title = res.get("title") or title_hint
                safe_title = sanitize_filename(real_title, fallback=f"track_{order:04d}")
                prefix_num = f"{order:03d}_" if total > 1 else ""

                if len(extra) > 1:
                    final_name = _unique_media_filename(media_dir, f"{prefix_num}{safe_title}_gallery.zip")
                    dest_path = os.path.join(media_dir, final_name)
                    _build_carousel_zip(extra, dest_path)
                    final_ext = "zip"
                else:
                    src_file = res["file_path"]
                    final_ext = res.get("ext") or os.path.splitext(src_file)[1].lstrip(".") or ("mp3" if mode == "audio" else "mp4")
                    final_name = _unique_media_filename(media_dir, f"{prefix_num}{safe_title}.{final_ext}")
                    dest_path = os.path.join(media_dir, final_name)
                    shutil.move(src_file, dest_path)
                    track_files_in_order.append(dest_path)

                size_b = os.path.getsize(dest_path)
                item.update(
                    title=real_title,
                    status="done",
                    filename=final_name,
                    ext=final_ext,
                    size_bytes=size_b,
                    duration=res.get("duration") or item.get("duration"),
                    via=res.get("via"),
                    engine_used=res.get("engine_used"),
                )
                if order not in done_orders:
                    completed_outputs.append({
                        "type": "track",
                        "order": order,
                        "title": real_title,
                        "filename": final_name,
                        "ext": final_ext,
                        "mime": _output_kind_mime(final_ext),
                        "size_bytes": size_b,
                        "duration": item.get("duration"),
                        "playable": final_ext in ("mp3", "m4a", "opus", "wav", "flac", "aac", "webm", "mp4", "mkv"),
                        "is_video": final_ext in ("mp4", "mkv", "webm") and mode == "video",
                    })
                    done_orders.add(order)

                done_cnt = sum(1 for x in items if x.get("status") == "done")
                _append_job_log(
                    job_id,
                    f"[{order}/{total}] Ready: {final_name} ({size_b / (1024*1024):.2f} MB via {res.get('via')}, {res.get('engine_used')})",
                )
                _update_job(
                    job_id,
                    items=items,
                    outputs=completed_outputs,
                    completed_items=done_cnt,
                    persist=True,
                )
            except DownloadCancelledError:
                raise
            except Exception as exc:
                failed_count += 1
                err_msg = str(exc)[:260]
                item.update(status="error", error=err_msg)
                _append_job_log(job_id, f"[{order}/{total}] FAILED: {err_msg}")
                log.error("Job %s item %d failed: %s", job_id, order, err_msg)
                _update_job(job_id, items=items, persist=True)

        # Phase 3: Merging (combined or every N items)
        merged_outputs: List[dict] = []
        target_ext = "opus" if (mode == "audio" and audio_format == "webm_audio") else (audio_format if mode == "audio" else video_container)
        job_stem = sanitize_filename(job.get("title") or "vctube_bundle", fallback="vctube")

        if group_mode in ("combined", "group") and len(track_files_in_order) >= 2:
            _check_pause_cancel(job_id, ctrl)
            _update_job(job_id, status="merging", progress=88, message=f"Merging {len(track_files_in_order)} files via FFmpeg...")

            batches: List[List[str]] = []
            if group_mode == "combined":
                batches = [track_files_in_order]
            else:
                for i in range(0, len(track_files_in_order), group_size):
                    batches.append(track_files_in_order[i:i + group_size])

            for b_idx, batch in enumerate(batches, 1):
                _check_pause_cancel(job_id, ctrl)
                suffix = "_COMBINED" if len(batches) == 1 else f"_Part_{b_idx:02d}"
                merged_name = _unique_media_filename(media_dir, f"{job_stem}{suffix}.{target_ext}")
                merged_path = os.path.join(media_dir, merged_name)
                if len(batch) == 1:
                    shutil.copyfile(batch[0], merged_path)
                else:
                    merge_media_files(
                        input_paths=batch,
                        output_path=merged_path,
                        mode=mode,
                        audio_format=audio_format,
                        audio_bitrate=audio_bitrate,
                        video_container=video_container,
                        cancel_event=ctrl["cancel"],
                        log_cb=lambda m: _append_job_log(job_id, m),
                    )
                msize = os.path.getsize(merged_path)
                _append_job_log(job_id, f"Merged output ready: {merged_name} ({msize / (1024*1024):.2f} MB from {len(batch)} file(s))")
                merged_outputs.append({
                    "type": "merged",
                    "order": 0 if len(batches) == 1 else -100 + b_idx,
                    "title": f"Combined ({len(batch)} tracks)" if len(batches) == 1 else f"Part {b_idx} ({len(batch)} tracks)",
                    "filename": merged_name,
                    "ext": target_ext,
                    "mime": _output_kind_mime(target_ext),
                    "size_bytes": msize,
                    "playable": True,
                    "is_video": mode == "video",
                })

        final_outputs = merged_outputs + completed_outputs
        done_cnt = sum(1 for x in items if x.get("status") == "done")
        if done_cnt == 0 and failed_count > 0:
            _update_job(
                job_id,
                status="error",
                progress=100,
                outputs=final_outputs,
                completed_items=0,
                message=items[0].get("error") or "All downloads failed.",
                persist=True,
            )
        else:
            note = f"Done: {done_cnt}/{total} ready"
            if failed_count:
                note += f" ({failed_count} failed — click Retry to fetch missing)"
            if merged_outputs:
                note += f" + {len(merged_outputs)} merged file(s)"
            _update_job(
                job_id,
                status="done",
                progress=100,
                outputs=final_outputs,
                completed_items=done_cnt,
                message=note,
                persist=True,
            )
            _append_job_log(job_id, note)
    except DownloadCancelledError:
        _append_job_log(job_id, "Job cancelled.")
        _update_job(job_id, status="cancelled", message="Cancelled by user.", persist=True)
    except Exception as exc:
        log.error("Job %s failed:\n%s", job_id, traceback.format_exc())
        _append_job_log(job_id, f"ERROR: {exc}")
        _update_job(job_id, status="error", message=str(exc)[:260], persist=True)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


# ── Flask Routes ─────────────────────────────────────────────────────────────

@app.route("/ping", methods=["GET", "HEAD"])
def ping():
    return "ok", 200


@app.route("/health", methods=["GET", "HEAD"])
def health():
    _ensure_started()
    with JOBS_LOCK:
        active = sum(1 for j in JOBS.values() if j.get("status") in ACTIVE_STATUSES)
    return jsonify({
        "status": "ok",
        "yt_dlp_version": getattr(yt_dlp.version, "__version__", "unknown"),
        "ffmpeg": bool(find_ffmpeg()),
        "proxies_configured": len(proxy_manager.configured_proxies()),
        "active_jobs": active,
    })


@app.route("/", methods=["GET", "POST"])
def index():
    # Legacy backwards-compatible endpoint from vctube.onrender.com:
    # GET /?url=...&format=wav   OR   POST / with form url=...&format=...
    url = (request.values.get("url") or "").strip()
    if url:
        fmt = (request.values.get("format") or "mp3").strip().lower()
        mode = "video" if fmt in ("mp4", "mkv", "webm") else "audio"
        audio_fmt = fmt if fmt in VALID_AUDIO_FORMATS else "mp3"
        video_cont = fmt if fmt in VALID_VIDEO_CONTAINERS else "mp4"
        vq = (request.values.get("quality") or "360").strip().lower()
        if vq not in VALID_VIDEO_QUALITIES:
            vq = "360"
        br = (request.values.get("bitrate") or "128").strip().lower()
        if br not in VALID_AUDIO_BITRATES:
            br = "128"
        tmp_dir = tempfile.mkdtemp(prefix="vctube_quick_")
        with _SETTINGS_LOCK:
            pc = _SETTINGS.get("player_client", "auto")
            max_att = int(_SETTINGS.get("max_proxy_attempts", DEFAULT_PROXY_ATTEMPTS))
        try:
            res = download_media_item(
                url=url,
                work_dir=tmp_dir,
                file_prefix="quick",
                mode=mode,
                audio_format=audio_fmt,
                audio_bitrate=br,
                video_quality=vq,
                video_container=video_cont,
                strategy=getattr(proxy_manager, "strategy", "proxy_then_direct"),
                max_proxy_attempts=max_att,
                cookiefile=_active_cookiefile(),
                cookie_mode=_active_cookie_mode(),
                player_client=pc,
            )
            dl_name = f"{sanitize_filename(res.get('title') or 'download')}.{res['ext']}"
            tmp_out = os.path.join(tempfile.gettempdir(), f"vctube_q_{uuid.uuid4().hex[:10]}.{res['ext']}")
            shutil.move(res["file_path"], tmp_out)
            shutil.rmtree(tmp_dir, ignore_errors=True)
            return _send_temp_file_and_cleanup(tmp_out, _output_kind_mime(res["ext"]), dl_name)
        except Exception as exc:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            if request.accept_mimetypes.accept_json and not request.accept_mimetypes.accept_html:
                return jsonify({"status": "error", "message": str(exc)}), 400
            return render_template(
                "index.html",
                error_message=str(exc),
                auth_required=bool(_admin_token()),
                has_ffmpeg=bool(find_ffmpeg()),
                has_curl_cffi=HAS_CURL_CFFI,
                proxy_strategy=getattr(proxy_manager, "strategy", "proxy_then_direct"),
            )

    return render_template(
        "index.html",
        error_message="",
        auth_required=bool(_admin_token()),
        has_ffmpeg=bool(find_ffmpeg()),
        has_curl_cffi=HAS_CURL_CFFI,
        proxy_strategy=getattr(proxy_manager, "strategy", "proxy_then_direct"),
    )


@app.route("/api/inspect", methods=["POST"])
def api_inspect():
    data = request.get_json(silent=True) or {}
    raw_urls = data.get("urls_text") or ""
    urls = parse_urls_input(raw_urls)
    if not urls:
        return jsonify({"status": "error", "message": "Enter at least one valid http(s) URL."}), 400
    download_playlist = bool(data.get("download_playlist", False))
    playlist_range = str(data.get("playlist_range") or "")
    sort_mode = str(data.get("sort_mode") or "smart_episode")
    if sort_mode not in VALID_SORT_MODES:
        sort_mode = "smart_episode"
    strategy = data.get("proxy_strategy") or getattr(proxy_manager, "strategy", "proxy_then_direct")
    with _SETTINGS_LOCK:
        pc = _SETTINGS.get("player_client", "auto")
    try:
        items = expand_and_inspect_urls(
            urls=urls,
            download_playlist=download_playlist,
            playlist_range=playlist_range,
            sort_mode=sort_mode,
            strategy=strategy,
            cookiefile=_active_cookiefile(),
            cookie_mode=_active_cookie_mode(),
            player_client=pc,
        )
        return jsonify({"status": "ok", "items": items, "total": len(items)})
    except Exception as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400


@app.route("/api/jobs", methods=["GET", "POST"])
def api_jobs():
    if request.method == "GET":
        with JOBS_LOCK:
            lst = sorted(JOBS.values(), key=lambda x: x.get("created_at", 0), reverse=True)
            slim = []
            for j in lst:
                copy_j = dict(j)
                copy_j["logs"] = (j.get("logs") or [])[-20:]
                slim.append(copy_j)
        return jsonify({"status": "ok", "jobs": slim})

    # POST: create new background download job (JSON or multipart form with .txt file)
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        raw_text = str(payload.get("urls_text") or "")
    else:
        payload = request.form.to_dict()
        raw_text = str(payload.get("urls_text") or "")
        up = request.files.get("urls_file")
        if up and up.filename:
            raw_text += "\n" + up.read().decode("utf-8", errors="replace")

    urls = parse_urls_input(raw_text)
    if not urls:
        return jsonify({"status": "error", "message": "Provide at least one valid URL or upload a .txt URL list."}), 400

    with JOBS_LOCK:
        active_cnt = sum(1 for j in JOBS.values() if j.get("status") in ACTIVE_STATUSES)
        if active_cnt >= MAX_ACTIVE_JOBS:
            return jsonify({"status": "error", "message": f"Too many active jobs ({active_cnt}/{MAX_ACTIVE_JOBS}). Wait or clear completed jobs."}), 429

    def _b(v, default=False):
        if isinstance(v, bool):
            return v
        if v is None:
            return default
        return str(v).strip().lower() in ("1", "true", "yes", "on")

    mode = str(payload.get("mode") or "audio").lower()
    if mode not in VALID_MODES:
        mode = "audio"
    audio_format = str(payload.get("audio_format") or "mp3").lower()
    if audio_format not in VALID_AUDIO_FORMATS:
        audio_format = "mp3"
    audio_bitrate = str(payload.get("audio_bitrate") or "128").lower()
    if audio_bitrate not in VALID_AUDIO_BITRATES:
        audio_bitrate = "128"
    video_quality = str(payload.get("video_quality") or "360").lower().rstrip("p")
    if video_quality not in VALID_VIDEO_QUALITIES:
        video_quality = "360"
    video_container = str(payload.get("video_container") or "mp4").lower()
    if video_container not in VALID_VIDEO_CONTAINERS:
        video_container = "mp4"
    group_mode = str(payload.get("group_mode") or "separate").lower()
    if group_mode not in VALID_GROUP_MODES:
        group_mode = "separate"
    try:
        group_size = max(2, min(100, int(payload.get("group_size") or 5)))
    except ValueError:
        group_size = 5
    sort_mode = str(payload.get("sort_mode") or "smart_episode").lower()
    if sort_mode not in VALID_SORT_MODES:
        sort_mode = "smart_episode"
    download_playlist = _b(payload.get("download_playlist"), False)
    playlist_range = str(payload.get("playlist_range") or "").strip()
    engine = str(payload.get("engine") or "auto").lower()
    if engine not in VALID_ENGINES:
        engine = "auto"
    strategy = str(payload.get("proxy_strategy") or getattr(proxy_manager, "strategy", "proxy_then_direct")).lower()
    if strategy not in VALID_STRATEGIES:
        strategy = "proxy_then_direct"

    custom_title = str(payload.get("title") or "").strip()
    if not custom_title:
        custom_title = sanitize_filename(urls[0].split("?")[0].rstrip("/").split("/")[-1] or "vctube_job")
        if len(urls) > 1:
            custom_title += f"_and_{len(urls)-1}_more"

    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    job_doc = {
        "job_id": job_id,
        "title": custom_title[:70],
        "status": "queued",
        "progress": 1,
        "message": "Queued...",
        "created_at": now,
        "updated_at": now,
        "total_items": len(urls),
        "completed_items": 0,
        "current_item": 0,
        "config": {
            "urls": urls,
            "mode": mode,
            "audio_format": audio_format,
            "audio_bitrate": audio_bitrate,
            "video_quality": video_quality,
            "video_container": video_container,
            "download_playlist": download_playlist,
            "playlist_range": playlist_range,
            "sort_mode": sort_mode,
            "group_mode": group_mode,
            "group_size": group_size,
            "engine": engine,
            "proxy_strategy": strategy,
        },
        "items": [],
        "outputs": [],
        "logs": [f"[{time.strftime('%H:%M:%S')}] Job created ({len(urls)} URL(s), mode={mode})"],
    }
    with JOBS_LOCK:
        JOBS[job_id] = job_doc
        _ensure_control(job_id)
    _save_state()
    JOB_EXECUTOR.submit(_run_job, job_id)
    return jsonify({"status": "accepted", "job_id": job_id, "job": job_doc}), 202


@app.route("/api/jobs/<job_id>", methods=["GET"])
def api_job_detail(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        snap = dict(j)
    return jsonify({"status": "ok", "job": snap})


@app.route("/api/jobs/<job_id>/pause", methods=["POST"])
def api_job_pause(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        ctrl = _ensure_control(job_id)
        ctrl["pause"].clear()
        j["status"] = "paused"
        j["message"] = "Paused"
        j["updated_at"] = time.time()
    _save_state()
    return jsonify({"status": "ok"})


@app.route("/api/jobs/<job_id>/resume", methods=["POST"])
def api_job_resume(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        ctrl = _ensure_control(job_id)
        ctrl["pause"].set()
        if j.get("status") == "paused":
            j["status"] = "downloading"
            j["message"] = "Resumed..."
            j["updated_at"] = time.time()
    _save_state()
    return jsonify({"status": "ok"})


@app.route("/api/jobs/<job_id>/cancel", methods=["POST"])
def api_job_cancel(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        ctrl = _ensure_control(job_id)
        ctrl["cancel"].set()
        ctrl["pause"].set()
        j["message"] = "Cancelling..."
        j["updated_at"] = time.time()
    return jsonify({"status": "ok"})


@app.route("/api/jobs/<job_id>/retry", methods=["POST"])
def api_job_retry(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        if j.get("status") in RUNNING_STATUSES:
            return jsonify({"status": "error", "message": "Job is already running"}), 400
        ctrl = {"pause": threading.Event(), "cancel": threading.Event()}
        ctrl["pause"].set()
        JOB_CONTROLS[job_id] = ctrl
        j["status"] = "queued"
        j["message"] = "Re-queued from checkpoint..."
        j["updated_at"] = time.time()
    _save_state()
    JOB_EXECUTOR.submit(_run_job, job_id)
    return jsonify({"status": "ok"})


@app.route("/api/jobs/<job_id>/delete", methods=["POST"])
def api_job_delete(job_id: str):
    with JOBS_LOCK:
        if job_id not in JOBS:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        if job_id in _ACTIVE_DOWNLOADS:
            return jsonify({"status": "error", "message": "Download in progress for this job; wait until done."}), 409
        ctrl = JOB_CONTROLS.pop(job_id, None)
        if ctrl:
            ctrl["cancel"].set()
            ctrl["pause"].set()
        JOBS.pop(job_id, None)
    _remove_job_files(job_id)
    _save_state()
    return jsonify({"status": "ok"})


@app.route("/api/jobs/delete-all", methods=["POST"])
def api_jobs_delete_all():
    with JOBS_LOCK:
        pinned = set(_ACTIVE_DOWNLOADS.keys())
        ids = [jid for jid in list(JOBS.keys()) if jid not in pinned]
        for jid in ids:
            ctrl = JOB_CONTROLS.pop(jid, None)
            if ctrl:
                ctrl["cancel"].set()
                ctrl["pause"].set()
            JOBS.pop(jid, None)
    for jid in ids:
        _remove_job_files(jid)
    _save_state()
    return jsonify({"status": "ok", "deleted": len(ids)})


# ── Media Play / Download / ZIP Endpoints ────────────────────────────────────

def _safe_job_file(job_id: str, filename: str) -> Optional[str]:
    clean = os.path.basename(filename or "")
    if not clean:
        return None
    base_dir = os.path.abspath(_job_media_dir(job_id))
    target = os.path.abspath(os.path.join(base_dir, clean))
    if not target.startswith(base_dir + os.sep):
        return None
    return target if os.path.isfile(target) else None


@app.route("/media/<job_id>/<path:filename>", methods=["GET", "HEAD"])
def stream_media(job_id: str, filename: str):
    p = _safe_job_file(job_id, filename)
    if not p:
        return jsonify({"status": "error", "message": "File not found"}), 404
    ext = os.path.splitext(p)[1].lstrip(".").lower()
    return send_file(p, mimetype=_output_kind_mime(ext), as_attachment=False, conditional=True, max_age=0)


@app.route("/download/<job_id>/<path:filename>", methods=["GET", "HEAD"])
def download_media(job_id: str, filename: str):
    p = _safe_job_file(job_id, filename)
    if not p:
        return jsonify({"status": "error", "message": "File not found"}), 404
    ext = os.path.splitext(p)[1].lstrip(".").lower()
    return send_file(p, mimetype=_output_kind_mime(ext), as_attachment=True, download_name=os.path.basename(p), max_age=0)


@app.route("/download-zip/<job_id>", methods=["GET", "HEAD"])
def download_job_zip(job_id: str):
    with JOBS_LOCK:
        j = JOBS.get(job_id)
        if not j:
            return jsonify({"status": "error", "message": "Job not found"}), 404
        outs = list(j.get("outputs") or [])
        title = sanitize_filename(j.get("title") or job_id, fallback=job_id)
    files = []
    for o in outs:
        p = _safe_job_file(job_id, o.get("filename") or "")
        if p:
            files.append(p)
    if not files:
        return jsonify({"status": "error", "message": "No ready files in this job yet."}), 404

    _acquire_download_pin([job_id])
    tmp_zip = os.path.join(tempfile.gettempdir(), f"vctube_zip_{job_id}_{uuid.uuid4().hex[:6]}.zip")
    try:
        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_STORED) as zf:
            for p in files:
                zf.write(p, arcname=os.path.basename(p))
        return _send_temp_file_and_cleanup(tmp_zip, "application/zip", f"{title}.zip")
    finally:
        _release_download_pin([job_id])


@app.route("/download-all-zip", methods=["GET", "HEAD"])
def download_all_zip():
    with JOBS_LOCK:
        snap = [(jid, dict(j)) for jid, j in JOBS.items()]
    entries = []
    pinned_ids = []
    for jid, j in snap:
        for o in (j.get("outputs") or []):
            p = _safe_job_file(jid, o.get("filename") or "")
            if p:
                entries.append((f"{jid}_{os.path.basename(p)}", p))
                if jid not in pinned_ids:
                    pinned_ids.append(jid)
    if not entries:
        return jsonify({"status": "error", "message": "No downloaded files available yet."}), 404
    _acquire_download_pin(pinned_ids)
    tmp_zip = os.path.join(tempfile.gettempdir(), f"vctube_all_{uuid.uuid4().hex[:8]}.zip")
    try:
        with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_STORED) as zf:
            for arc, p in entries:
                zf.write(p, arcname=arc)
        return _send_temp_file_and_cleanup(tmp_zip, "application/zip", "vctube_all_downloads.zip")
    finally:
        _release_download_pin(pinned_ids)


@app.route("/api/files", methods=["GET"])
def api_files():
    with JOBS_LOCK:
        snap = sorted(JOBS.values(), key=lambda x: x.get("created_at", 0), reverse=True)
        out = []
        for j in snap:
            jid = j["job_id"]
            for o in (j.get("outputs") or []):
                p = _safe_job_file(jid, o.get("filename") or "")
                if p:
                    out.append({
                        "job_id": jid,
                        "job_title": j.get("title"),
                        "type": o.get("type"),
                        "title": o.get("title"),
                        "filename": o.get("filename"),
                        "ext": o.get("ext"),
                        "size_bytes": os.path.getsize(p),
                        "playable": bool(o.get("playable", True)),
                        "is_video": bool(o.get("is_video", False)),
                        "stream_url": f"/media/{jid}/{o['filename']}",
                        "download_url": f"/download/{jid}/{o['filename']}",
                    })
    return jsonify({"status": "ok", "files": out})


# ── Proxy Management Endpoints ───────────────────────────────────────────────

@app.route("/api/proxy", methods=["GET"])
def api_proxy_get():
    return jsonify({
        "status": "ok",
        "config": proxy_manager.get_config(),
        "live": proxy_manager.get_status(),
    })


@app.route("/api/proxy/save", methods=["POST"])
def api_proxy_save():
    data = request.get_json(silent=True) or {}
    proxy_manager.update_config(data, bg_refresh=False)
    proxy_manager.resolve_missing_accounts()
    return jsonify({
        "status": "ok",
        "config": proxy_manager.get_config(),
        "live": proxy_manager.get_status(),
    })


@app.route("/api/proxy/quota", methods=["POST"])
def api_proxy_quota():
    quotas = proxy_manager.refresh_all_quotas()
    return jsonify({
        "status": "ok",
        "checked": len(quotas),
        "config": proxy_manager.get_config(),
        "live": proxy_manager.get_status(),
    })


@app.route("/api/proxy/scrape", methods=["POST"])
def api_proxy_scrape():
    px = proxy_manager.scrape_free_proxy()
    if not px:
        return jsonify({"status": "error", "message": proxy_manager.last_scrape_error or "Could not scrape free proxy."}), 400
    return jsonify({"status": "ok", "proxy": px, "live": proxy_manager.get_status()})


@app.route("/api/proxy/test", methods=["POST"])
def api_proxy_test():
    data = request.get_json(silent=True) or {}
    pool_kind = (data.get("pool") or "webshare").strip().lower()
    if pool_kind == "static":
        pool = proxy_manager.get_static_proxy_pool(max_accounts=4, force_refresh=True)
    elif pool_kind == "free_proxy":
        if not getattr(proxy_manager, "_free_proxy_pool", None):
            proxy_manager.scrape_free_proxy()
        pool = list(getattr(proxy_manager, "_free_proxy_pool", []))
    else:
        pool = proxy_manager.active_pool()
    results = [proxy_manager.test_proxy(p, timeout=8) for p in pool[:8]]
    return jsonify({"status": "ok", "pool": pool_kind, "results": results, "live": proxy_manager.get_status()})


# ── Extractor & Cookies Settings Endpoints ───────────────────────────────────

@app.route("/api/settings", methods=["GET", "POST"])
def api_settings():
    if request.method == "GET":
        with _SETTINGS_LOCK:
            cfg = dict(_SETTINGS)
        return jsonify({
            "status": "ok",
            "settings": cfg,
            "cookies": _cookies_summary(),
            "ffmpeg": find_ffmpeg() or "missing",
            "yt_dlp_version": getattr(yt_dlp.version, "__version__", "unknown"),
        })

    if request.is_json:
        data = request.get_json(silent=True) or {}
        with _SETTINGS_LOCK:
            if data.get("player_client") in VALID_PLAYER_CLIENTS:
                _SETTINGS["player_client"] = data["player_client"]
            if data.get("default_engine") in VALID_ENGINES:
                _SETTINGS["default_engine"] = data["default_engine"]
            if data.get("cookie_mode") in VALID_COOKIE_MODES:
                _SETTINGS["cookie_mode"] = data["cookie_mode"]
            if "max_proxy_attempts" in data:
                try:
                    _SETTINGS["max_proxy_attempts"] = max(1, min(30, int(data["max_proxy_attempts"])))
                except (ValueError, TypeError):
                    return jsonify({"status": "error", "message": "Invalid max_proxy_attempts integer"}), 400
        _save_settings()

        if data.get("clear_cookies"):
            _remove_quiet(COOKIES_FILE)
        elif data.get("cookies_txt"):
            norm = _normalize_cookies_text(str(data["cookies_txt"]))
            if norm:
                with open(COOKIES_FILE, "w", encoding="utf-8") as f:
                    f.write(norm)
    else:
        up = request.files.get("cookies_file")
        if up and up.filename:
            raw = up.read().decode("utf-8", errors="replace")
            norm = _normalize_cookies_text(raw)
            if norm:
                with open(COOKIES_FILE, "w", encoding="utf-8") as f:
                    f.write(norm)

    with _SETTINGS_LOCK:
        cfg = dict(_SETTINGS)
    return jsonify({"status": "ok", "settings": cfg, "cookies": _cookies_summary()})


# ── Logs Endpoints ───────────────────────────────────────────────────────────

@app.route("/api/logs", methods=["GET"])
def api_logs():
    lvl = request.args.get("level", "all")
    try:
        limit = int(request.args.get("limit", "300"))
    except ValueError:
        limit = 300
    return jsonify({"status": "ok", "entries": _MEM_LOG.get_entries(level=lvl, limit=limit)})


@app.route("/api/logs/clear", methods=["POST"])
def api_logs_clear():
    _MEM_LOG.clear()
    return jsonify({"status": "ok"})


@app.route("/download-logs", methods=["GET", "HEAD"])
def download_logs():
    if os.path.isfile(LOG_FILE) and os.path.getsize(LOG_FILE) > 0:
        tmp = os.path.join(tempfile.gettempdir(), f"vctube_log_{uuid.uuid4().hex[:6]}.log")
        raw = open(LOG_FILE, "r", encoding="utf-8", errors="replace").read()
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(_mask_log_secrets(raw))
        return _send_temp_file_and_cleanup(tmp, "text/plain; charset=utf-8", "vctube.log")
    entries = _MEM_LOG.get_entries(level="all", limit=1000)
    txt = "\n".join(e["text"] for e in entries) or "No logs recorded yet."
    tmp = os.path.join(tempfile.gettempdir(), f"vctube_log_{uuid.uuid4().hex[:6]}.log")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(txt)
    return _send_temp_file_and_cleanup(tmp, "text/plain; charset=utf-8", "vctube.log")


if __name__ == "__main__":
    _ensure_started()
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
