"""
Core Media Extraction, Download, Proxy-Retry & FFmpeg Conversion/Merge Engine for VCTube.

Supports:
  - YouTube (watch, shorts, playlists, mixes, youtu.be)
  - Facebook (share/r/, share/v/, watch, reel)
  - Instagram (reels, video posts via yt-dlp; photo/carousel/story fallback via gallery-dl / instaloader)
  - Other yt-dlp / gallery-dl supported sites + direct media URLs
  - Multi-account Webshare proxy rotation + direct fallback to avoid HTTP 429 & datacenter bot checks
  - Optional Netscape cookies.txt authentication
  - Low-RAM disk streaming FFmpeg audio/video conversion and concat merging
"""
from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import yt_dlp

from media_sorter import VALID_SORT_MODES, extract_episode_number, sort_media_items
from proxy_manager import proxy_manager

try:
    import imageio_ffmpeg
except Exception:
    imageio_ffmpeg = None

log = logging.getLogger("vctube.media")

VALID_MODES = ("audio", "video")
VALID_AUDIO_FORMATS = ("mp3", "m4a", "opus", "wav", "flac", "aac", "webm_audio")
VALID_AUDIO_BITRATES = ("64", "128", "192", "256", "320", "best")
VALID_VIDEO_QUALITIES = ("144", "240", "360", "480", "720", "1080", "1440", "2160", "best")
VALID_VIDEO_CONTAINERS = ("mp4", "mkv", "webm")
VALID_GROUP_MODES = ("separate", "combined", "group")
VALID_ENGINES = ("auto", "yt_dlp", "gallery_dl", "instaloader")
VALID_PLAYER_CLIENTS = ("auto", "default", "web", "mweb", "android", "android_vr", "ios", "tv")
VALID_COOKIE_MODES = ("fallback_only", "always", "off")

_URL_RE = re.compile(r"https?://[^\s<>\"'\]\)]+", re.IGNORECASE)
_CLEANUP_PUNCT = ",.;!?"

_FFMPEG_CACHE: Optional[str] = None
_FFMPEG_LOCK = threading.Lock()


class DownloadCancelledError(Exception):
    pass


def find_ffmpeg() -> Optional[str]:
    """Return absolute path to ffmpeg executable (system PATH first, then imageio-ffmpeg)."""
    global _FFMPEG_CACHE
    with _FFMPEG_LOCK:
        if _FFMPEG_CACHE and os.path.isfile(_FFMPEG_CACHE):
            return _FFMPEG_CACHE
        sys_ff = shutil.which("ffmpeg")
        if sys_ff:
            _FFMPEG_CACHE = sys_ff
            return sys_ff
        if imageio_ffmpeg is not None:
            try:
                exe = imageio_ffmpeg.get_ffmpeg_exe()
                if exe and os.path.isfile(exe):
                    _FFMPEG_CACHE = exe
                    return exe
            except Exception:
                pass
        return None


def find_ffprobe() -> Optional[str]:
    sys_fp = shutil.which("ffprobe")
    if sys_fp:
        return sys_fp
    ff = find_ffmpeg()
    if ff:
        cand = os.path.join(os.path.dirname(ff), "ffprobe" + (".exe" if os.name == "nt" else ""))
        if os.path.isfile(cand):
            return cand
    return None


def parse_urls_input(raw_text: str) -> List[str]:
    """
    Extract unique valid HTTP(S) URLs from multi-line or chat-pasted text.
    Skips `#` comment lines and preserves original order.
    """
    out: List[str] = []
    seen: set = set()
    for line in (raw_text or "").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        for match in _URL_RE.findall(s):
            u = match.rstrip(_CLEANUP_PUNCT)
            if not u:
                continue
            if u not in seen:
                seen.add(u)
                out.append(u)
    return out


def sanitize_filename(name: str, fallback: str = "media") -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", (name or "").strip())
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" ._")
    return (cleaned or fallback)[:96]


def is_playlist_url(url: str) -> bool:
    low = (url or "").lower()
    if "youtube.com/playlist" in low:
        return True
    if ("youtube.com/" in low or "youtu.be/" in low) and "list=" in low:
        return True
    return False


def is_pure_playlist_url(url: str) -> bool:
    low = (url or "").lower()
    return "youtube.com/playlist" in low and "list=" in low


def is_instagram_url(url: str) -> bool:
    host = (urlparse(url or "").hostname or "").lower()
    return "instagram.com" in host or "instagr.am" in host


def parse_playlist_range(raw: str) -> Optional[str]:
    """Normalize playlist slice range like '1-10', '2,5,8', or '1-3,7' for yt-dlp playlist_items."""
    s = re.sub(r"\s+", "", (raw or ""))
    if not s:
        return None
    if re.fullmatch(r"\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*", s):
        return s
    return None


def _expand_slice_indices(range_str: str, total: int) -> List[int]:
    """Convert 1-based playlist range ('1-3,5') into sorted 0-based indices within [0, total)."""
    chosen: List[int] = []
    seen: set = set()
    for part in range_str.split(","):
        if "-" in part:
            a_s, b_s = part.split("-", 1)
            a, b = max(1, int(a_s)), min(total, int(b_s))
            if a <= b:
                for idx in range(a - 1, b):
                    if idx not in seen:
                        seen.add(idx)
                        chosen.append(idx)
        else:
            idx = int(part) - 1
            if 0 <= idx < total and idx not in seen:
                seen.add(idx)
                chosen.append(idx)
    return chosen


def _is_retryable_ytdlp_error(msg: str) -> bool:
    low = (msg or "").lower()
    tokens = (
        "429",
        "too many requests",
        "sign in to confirm",
        "not a bot",
        "403",
        "forbidden",
        "timed out",
        "timeout",
        "connection",
        "proxy",
        "tunnel",
        "reset by peer",
        "remote end closed",
        "ssl",
        "eof occurred",
        "temporarily unavailable",
        "unable to download webpage",
        "http error 5",
    )
    return any(t in low for t in tokens)


def _is_photo_or_no_video_error(msg: str) -> bool:
    low = (msg or "").lower()
    tokens = (
        "no video formats found",
        "there is no video in this post",
        "requested content is not available",
        "unsupported url",
    )
    return any(t in low for t in tokens)


def build_proxy_candidates(strategy: Optional[str] = None, max_proxies: int = 10) -> List[Optional[str]]:
    """
    Build ordered proxy/direct attempt list honoring ProxyManager strategy & 10-IP Webshare pools.
    `None` represents a direct (no proxy) connection.
    """
    strat = (strategy or getattr(proxy_manager, "strategy", "proxy_then_direct") or "proxy_then_direct").lower()
    if strat == "direct_only" or not proxy_manager.is_active():
        if strat == "proxy_only" and proxy_manager.is_active():
            pass
        else:
            return [None]

    proxies: List[str] = []
    seen: set = set()
    tried_arg: set = set()

    # 1. Pick rotating/configured proxies first via ProxyManager priority rules
    for _ in range(max_proxies):
        p = proxy_manager.get_proxy_url(exclude=tried_arg)
        if not p:
            break
        tried_arg.add(p)
        if p not in seen:
            seen.add(p)
            proxies.append(p)

    # 2. Enrich with individual static IPs from Webshare API keys (10 IPs per key)
    try:
        static_pool = proxy_manager.get_static_proxy_pool(max_accounts=6)
        for p in static_pool:
            if p not in seen and len(proxies) < max_proxies * 2:
                seen.add(p)
                proxies.append(p)
    except Exception:
        pass

    proxies = proxies[:max_proxies]

    if strat == "direct_only":
        return [None]
    if strat == "proxy_only":
        return list(proxies) if proxies else ([None] if proxy_manager.fallback_direct else [])
    if strat == "direct_then_proxy":
        return [None] + list(proxies)
    # Default: proxy_then_direct
    out: List[Optional[str]] = list(proxies)
    if getattr(proxy_manager, "fallback_direct", True) or not out:
        out.append(None)
    return out


class _YtdlpLogger:
    def __init__(self, prefix: str = ""):
        self.prefix = prefix

    def debug(self, msg):
        if msg and not str(msg).startswith("[debug] "):
            pass

    def info(self, msg):
        pass

    def warning(self, msg):
        if msg:
            log.warning("%s%s", self.prefix, msg)

    def error(self, msg):
        if msg:
            log.error("%s%s", self.prefix, msg)


def _apply_common_ytdlp_opts(
    opts: Dict[str, Any],
    proxy_url: Optional[str] = None,
    cookiefile: Optional[str] = None,
    player_client: str = "auto",
) -> Dict[str, Any]:
    ff = find_ffmpeg()
    if ff:
        opts["ffmpeg_location"] = ff
    opts["socket_timeout"] = 25
    opts["retries"] = 2
    opts["fragment_retries"] = 3
    opts["nocheckcertificate"] = True
    opts["quiet"] = True
    opts["no_warnings"] = True
    if proxy_url:
        opts["proxy"] = proxy_url
    if cookiefile and os.path.isfile(cookiefile) and os.path.getsize(cookiefile) > 0:
        opts["cookiefile"] = cookiefile
    if player_client and player_client not in ("auto", "default"):
        opts["extractor_args"] = {"youtube": {"player_client": [player_client]}}
    return opts


def _cookie_stages(cookiefile: Optional[str], cookie_mode: str = "fallback_only") -> List[bool]:
    has_cf = bool(cookiefile and os.path.isfile(cookiefile) and os.path.getsize(cookiefile) > 0)
    cm = (cookie_mode or "fallback_only").strip().lower()
    if not has_cf or cm == "off":
        return [False]
    if cm == "always":
        return [True]
    return [False, True]


def _make_temp_cookie_copy(cookiefile: Optional[str]) -> Optional[str]:
    if not (cookiefile and os.path.isfile(cookiefile) and os.path.getsize(cookiefile) > 0):
        return None
    fd, tmp_p = tempfile.mkstemp(prefix="vctube_ck_", suffix=".txt")
    os.close(fd)
    shutil.copyfile(cookiefile, tmp_p)
    return tmp_p


def expand_and_inspect_urls(
    urls: List[str],
    download_playlist: bool = False,
    playlist_range: str = "",
    sort_mode: str = "smart_episode",
    strategy: Optional[str] = None,
    cookiefile: Optional[str] = None,
    cookie_mode: str = "fallback_only",
    player_client: str = "auto",
    cancel_event: Optional[threading.Event] = None,
) -> List[Dict[str, Any]]:
    """
    Resolve input URLs into a concrete ordered list of playable/downloadable items.
    Expands playlists when `download_playlist=True`, applies range slicing & smart episode sorting.
    """
    candidates = build_proxy_candidates(strategy=strategy, max_proxies=8)
    items: List[Dict[str, Any]] = []
    rng = parse_playlist_range(playlist_range)

    for src_idx, url in enumerate(urls, 1):
        if cancel_event and cancel_event.is_set():
            raise DownloadCancelledError("Job cancelled")

        want_pl = bool(download_playlist) and is_playlist_url(url)
        pure_pl = is_pure_playlist_url(url)

        # If it's a single video or playlist expansion is disabled for watch?v=...&list=...
        if not want_pl and not pure_pl:
            # Fast metadata inspect for title/duration (best effort; don't block if site needs gallery-dl)
            meta = _inspect_single_best_effort(url, candidates, cookiefile, cookie_mode, player_client)
            items.append({
                "source_index": src_idx,
                "url": url,
                "title": meta.get("title") or f"Track {src_idx}",
                "duration": meta.get("duration"),
                "extractor": meta.get("extractor") or "",
                "webpage_url": meta.get("webpage_url") or url,
                "episode_num": extract_episode_number(meta.get("title") or ""),
                "from_playlist": False,
            })
            continue

        # Playlist URL (or pure /playlist link): flat extract entries
        pl_entries, pl_title = _extract_playlist_flat(
            url,
            candidates=candidates,
            cookiefile=cookiefile,
            cookie_mode=cookie_mode,
            player_client=player_client,
        )
        if not pl_entries:
            items.append({
                "source_index": src_idx,
                "url": url,
                "title": pl_title or f"Item {src_idx}",
                "duration": None,
                "extractor": "",
                "webpage_url": url,
                "episode_num": extract_episode_number(pl_title or ""),
                "from_playlist": False,
            })
            continue

        if pure_pl and not download_playlist:
            pl_entries = pl_entries[:1]
        elif rng:
            idxs = _expand_slice_indices(rng, len(pl_entries))
            if idxs:
                pl_entries = [pl_entries[i] for i in idxs]

        # Apply smart sorting across this playlist's entries
        sorted_entries = sort_media_items(
            pl_entries,
            mode=sort_mode,
            title_fn=lambda e: str(e.get("title") or ""),
        )
        for p_idx, ent in enumerate(sorted_entries, 1):
            vid_url = ent.get("url") or ent.get("webpage_url") or ""
            vid_id = ent.get("id") or ""
            if vid_url and not vid_url.startswith("http") and vid_id:
                vid_url = f"https://www.youtube.com/watch?v={vid_id}"
            elif not vid_url and vid_id:
                vid_url = f"https://www.youtube.com/watch?v={vid_id}"
            title = str(ent.get("title") or f"{pl_title or 'Playlist'} #{p_idx}").strip()
            items.append({
                "source_index": len(items) + 1,
                "url": vid_url or url,
                "title": title,
                "duration": ent.get("duration"),
                "extractor": ent.get("ie_key") or "youtube",
                "webpage_url": vid_url or url,
                "playlist_title": pl_title,
                "playlist_orig_index": ent.get("playlist_index"),
                "episode_num": extract_episode_number(title),
                "from_playlist": True,
            })

    # If multiple standalone URLs were provided and user picked smart_episode sort, sort across them too
    if len(items) > 1 and not any(it.get("from_playlist") for it in items) and sort_mode != "playlist_order":
        items = sort_media_items(items, mode=sort_mode, title_fn=lambda e: str(e.get("title") or ""))
        for idx, it in enumerate(items, 1):
            it["source_index"] = idx

    return items


def _inspect_single_best_effort(
    url: str,
    candidates: List[Optional[str]],
    cookiefile: Optional[str],
    cookie_mode: str = "fallback_only",
    player_client: str = "auto",
) -> Dict[str, Any]:
    for use_ck in _cookie_stages(cookiefile, cookie_mode):
        tmp_ck = _make_temp_cookie_copy(cookiefile) if use_ck else None
        try:
            for px in candidates[:4]:
                opts = _apply_common_ytdlp_opts(
                    {"noplaylist": True, "skip_download": True, "logger": _YtdlpLogger()},
                    proxy_url=px,
                    cookiefile=tmp_ck,
                    player_client=player_client,
                )
                try:
                    with yt_dlp.YoutubeDL(opts) as ydl:
                        info = ydl.extract_info(url, download=False)
                    if info:
                        proxy_manager.report_success(px)
                        return {
                            "title": info.get("title"),
                            "duration": info.get("duration"),
                            "extractor": info.get("extractor") or info.get("extractor_key"),
                            "webpage_url": info.get("webpage_url") or url,
                        }
                except Exception as exc:
                    if px:
                        proxy_manager.report_failure(px)
                    if not _is_retryable_ytdlp_error(str(exc)):
                        return {}
        finally:
            if tmp_ck and os.path.isfile(tmp_ck):
                try:
                    os.remove(tmp_ck)
                except OSError:
                    pass
    return {}


def _extract_playlist_flat(
    url: str,
    candidates: List[Optional[str]],
    cookiefile: Optional[str],
    cookie_mode: str = "fallback_only",
    player_client: str = "auto",
) -> Tuple[List[Dict[str, Any]], str]:
    for use_ck in _cookie_stages(cookiefile, cookie_mode):
        tmp_ck = _make_temp_cookie_copy(cookiefile) if use_ck else None
        try:
            for px in candidates[:5]:
                opts = _apply_common_ytdlp_opts(
                    {"extract_flat": "in_playlist", "skip_download": True, "logger": _YtdlpLogger()},
                    proxy_url=px,
                    cookiefile=tmp_ck,
                    player_client=player_client,
                )
                try:
                    with yt_dlp.YoutubeDL(opts) as ydl:
                        info = ydl.extract_info(url, download=False)
                    if info:
                        proxy_manager.report_success(px)
                        entries = [e for e in (info.get("entries") or []) if isinstance(e, dict)]
                        return entries, str(info.get("title") or "Playlist")
                except Exception as exc:
                    if px:
                        proxy_manager.report_failure(px)
                    log.warning("Playlist flat extract failed (%s): %s", "proxy" if px else "direct", str(exc)[:180])
        finally:
            if tmp_ck and os.path.isfile(tmp_ck):
                try:
                    os.remove(tmp_ck)
                except OSError:
                    pass
    return [], ""


def _build_ytdlp_download_opts(
    out_dir: str,
    file_prefix: str,
    mode: str,
    audio_format: str,
    audio_bitrate: str,
    video_quality: str,
    video_container: str,
    uniform_audio_for_merge: bool = False,
    proxy_url: Optional[str] = None,
    cookiefile: Optional[str] = None,
    player_client: str = "auto",
    progress_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    outtmpl = os.path.join(out_dir, f"{file_prefix}.%(ext)s")

    def _hook(d: Dict[str, Any]) -> None:
        if cancel_event and cancel_event.is_set():
            raise DownloadCancelledError("Job cancelled")
        if progress_cb:
            progress_cb(d)

    opts: Dict[str, Any] = {
        "outtmpl": outtmpl,
        "noplaylist": True,
        "overwrites": True,
        "progress_hooks": [_hook],
        "logger": _YtdlpLogger(prefix="[yt-dlp] "),
    }

    if mode == "audio":
        af = audio_format if audio_format in VALID_AUDIO_FORMATS else "mp3"
        br = audio_bitrate if audio_bitrate in VALID_AUDIO_BITRATES else "128"
        if af == "webm_audio":
            opts["format"] = "bestaudio[ext=webm]/bestaudio/best"
        else:
            opts["format"] = "bestaudio/best"
            codec_map = {
                "mp3": "mp3",
                "m4a": "m4a",
                "opus": "opus",
                "wav": "wav",
                "flac": "flac",
                "aac": "aac",
            }
            target_codec = codec_map.get(af, "mp3")
            quality_val = "0" if br == "best" or target_codec in ("wav", "flac") else br
            opts["postprocessors"] = [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": target_codec,
                    "preferredquality": quality_val,
                }
            ]
            # Uniform sample rate & stereo channels make FFmpeg stream-copy concat instantaneous!
            if uniform_audio_for_merge:
                sr = "48000" if target_codec == "opus" else "44100"
                opts["postprocessor_args"] = {"ExtractAudio": ["-ar", sr, "-ac", "2"]}
    else:
        vq = video_quality if video_quality in VALID_VIDEO_QUALITIES else "360"
        vc = video_container if video_container in VALID_VIDEO_CONTAINERS else "mp4"
        if vq == "best":
            opts["format"] = "bestvideo+bestaudio/best"
        else:
            h = int(vq)
            if vc == "mp4":
                opts["format"] = (
                    f"bestvideo[height<={h}][ext=mp4]+bestaudio[ext=m4a]/"
                    f"bestvideo[height<={h}]+bestaudio/best[height<={h}]/best"
                )
            elif vc == "webm":
                opts["format"] = (
                    f"bestvideo[height<={h}][ext=webm]+bestaudio[ext=webm]/"
                    f"bestvideo[height<={h}]+bestaudio/best[height<={h}]/best"
                )
            else:
                opts["format"] = f"bestvideo[height<={h}]+bestaudio/best[height<={h}]/best"
        opts["merge_output_format"] = vc

    return _apply_common_ytdlp_opts(opts, proxy_url=proxy_url, cookiefile=cookiefile, player_client=player_client)


def _find_produced_file(work_dir: str, prefix: str) -> Optional[str]:
    matches = []
    for name in os.listdir(work_dir):
        if name.startswith(prefix + ".") and not name.endswith(".part") and not name.endswith(".ytdl"):
            p = os.path.join(work_dir, name)
            if os.path.isfile(p) and os.path.getsize(p) > 0:
                matches.append(p)
    if not matches:
        return None
    matches.sort(key=lambda p: os.path.getsize(p), reverse=True)
    return matches[0]


def _download_with_gallery_dl(
    url: str,
    dest_dir: str,
    proxy_url: Optional[str] = None,
    cookiefile: Optional[str] = None,
) -> List[str]:
    """Companion extractor for Instagram photos/carousels and galleries where yt-dlp finds no video."""
    os.makedirs(dest_dir, exist_ok=True)
    cmd = [sys.executable, "-m", "gallery_dl", "-d", dest_dir, "--no-mtime"]
    if proxy_url:
        cmd.extend(["--proxy", proxy_url])
    if cookiefile and os.path.isfile(cookiefile):
        cmd.extend(["--cookies", cookiefile])
    cmd.append(url)
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if proc.returncode != 0:
        raise RuntimeError((proc.stderr or proc.stdout or f"gallery-dl exit {proc.returncode}")[:240])
    files: List[str] = []
    for root, _, names in os.walk(dest_dir):
        for n in sorted(names):
            p = os.path.join(root, n)
            if os.path.getsize(p) > 0:
                files.append(p)
    if not files:
        raise RuntimeError("gallery-dl completed but produced no media files")
    return files


def download_media_item(
    url: str,
    work_dir: str,
    file_prefix: str,
    mode: str = "audio",
    audio_format: str = "mp3",
    audio_bitrate: str = "128",
    video_quality: str = "360",
    video_container: str = "mp4",
    uniform_audio_for_merge: bool = False,
    engine: str = "auto",
    strategy: Optional[str] = None,
    max_proxy_attempts: int = 10,
    cookiefile: Optional[str] = None,
    cookie_mode: str = "fallback_only",
    player_client: str = "auto",
    progress_cb: Optional[Callable[[Dict[str, Any]], None]] = None,
    log_cb: Optional[Callable[[str], None]] = None,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    """
    Download and convert one media item with automatic proxy rotation, cookie fallback, and gallery-dl fallback.
    Returns dict with keys: file_path, title, ext, size_bytes, via, engine_used.
    """
    os.makedirs(work_dir, exist_ok=True)
    candidates = build_proxy_candidates(strategy=strategy, max_proxies=max_proxy_attempts)

    if engine == "gallery_dl":
        last_err = None
        for idx, px in enumerate(candidates, 1):
            if cancel_event and cancel_event.is_set():
                raise DownloadCancelledError("Job cancelled")
            try:
                gdir = os.path.join(work_dir, f"{file_prefix}_gdl")
                ck_arg = cookiefile if cookie_mode != "off" else None
                files = _download_with_gallery_dl(url, gdir, proxy_url=px, cookiefile=ck_arg)
                proxy_manager.report_success(px)
                return {
                    "file_path": files[0],
                    "extra_files": files,
                    "title": Path(files[0]).stem,
                    "ext": Path(files[0]).suffix.lstrip(".").lower() or "jpg",
                    "size_bytes": sum(os.path.getsize(f) for f in files),
                    "via": "direct" if px is None else f"proxy#{idx}",
                    "engine_used": "gallery-dl",
                }
            except Exception as exc:
                last_err = str(exc)
                if px:
                    proxy_manager.report_failure(px)
        raise RuntimeError(f"gallery-dl failed: {last_err}")

    last_err = "Unknown download error"
    tried_gallery_fallback = False
    stages = _cookie_stages(cookiefile, cookie_mode)

    for stage_idx, use_ck in enumerate(stages):
        if stage_idx > 0 and log_cb:
            log_cb("Normal cookie-less download failed; retrying with uploaded cookies.txt fallback...")
        tmp_ck = _make_temp_cookie_copy(cookiefile) if use_ck else None
        # When retrying with cookies fallback after normal stage failed, test first few candidates quickly
        stage_candidates = candidates if not (stage_idx > 0 and len(candidates) > 3) else (candidates[:2] + ([None] if None in candidates[2:] else []))
        try:
            for idx, px in enumerate(stage_candidates, 1):
                if cancel_event and cancel_event.is_set():
                    raise DownloadCancelledError("Job cancelled")

                base_label = "direct" if px is None else f"proxy#{idx}"
                label = f"{base_label}+cookies" if use_ck else base_label
                opts = _build_ytdlp_download_opts(
                    out_dir=work_dir,
                    file_prefix=file_prefix,
                    mode=mode,
                    audio_format=audio_format,
                    audio_bitrate=audio_bitrate,
                    video_quality=video_quality,
                    video_container=video_container,
                    uniform_audio_for_merge=uniform_audio_for_merge,
                    proxy_url=px,
                    cookiefile=tmp_ck,
                    player_client=player_client,
                    progress_cb=progress_cb,
                    cancel_event=cancel_event,
                )
                try:
                    if log_cb:
                        log_cb(f"Downloading via {label} ({player_client})...")
                    with yt_dlp.YoutubeDL(opts) as ydl:
                        info = ydl.extract_info(url, download=True)
                    produced = _find_produced_file(work_dir, file_prefix)
                    if not produced:
                        raise RuntimeError("yt-dlp finished without producing an output file")
                    proxy_manager.report_success(px)
                    ext = os.path.splitext(produced)[1].lstrip(".").lower()
                    return {
                        "file_path": produced,
                        "extra_files": [produced],
                        "title": str((info or {}).get("title") or file_prefix),
                        "ext": ext,
                        "duration": (info or {}).get("duration"),
                        "size_bytes": os.path.getsize(produced),
                        "via": label,
                        "engine_used": "yt-dlp",
                    }
                except DownloadCancelledError:
                    raise
                except Exception as exc:
                    err_str = str(exc)
                    last_err = err_str
                    if px:
                        proxy_manager.report_failure(px)

                    # Photo-only Instagram/gallery post -> fallback cleanly to gallery-dl
                    if not tried_gallery_fallback and engine == "auto" and _is_photo_or_no_video_error(err_str):
                        tried_gallery_fallback = True
                        if log_cb:
                            log_cb("No video stream found; trying gallery-dl companion extractor...")
                        try:
                            gdir = os.path.join(work_dir, f"{file_prefix}_gdl")
                            files = _download_with_gallery_dl(url, gdir, proxy_url=px, cookiefile=tmp_ck)
                            proxy_manager.report_success(px)
                            return {
                                "file_path": files[0],
                                "extra_files": files,
                                "title": Path(files[0]).stem,
                                "ext": Path(files[0]).suffix.lstrip(".").lower() or "jpg",
                                "size_bytes": sum(os.path.getsize(f) for f in files),
                                "via": label,
                                "engine_used": "gallery-dl",
                            }
                        except Exception as g_exc:
                            last_err = f"{err_str} | gallery-dl: {g_exc}"

                    if log_cb:
                        short_err = err_str.splitlines()[0][:160]
                        log_cb(f"{label} failed: {short_err}")

                    if not _is_retryable_ytdlp_error(err_str) and px is None:
                        break
        finally:
            if tmp_ck and os.path.isfile(tmp_ck):
                try:
                    os.remove(tmp_ck)
                except OSError:
                    pass

    raise RuntimeError(last_err[:320])


def _run_ffmpeg_cancellable(cmd: List[str], cancel_event: Optional[threading.Event] = None, timeout_sec: int = 3600) -> Tuple[int, str]:
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    deadline = time.time() + timeout_sec
    tail: List[str] = []
    while True:
        if cancel_event and cancel_event.is_set():
            proc.terminate()
            raise DownloadCancelledError("Job cancelled during FFmpeg merge")
        line = proc.stdout.readline() if proc.stdout else ""
        if line:
            tail.append(line.strip())
            if len(tail) > 40:
                tail.pop(0)
        elif proc.poll() is not None:
            break
        else:
            time.sleep(0.15)
        if time.time() > deadline:
            proc.kill()
            return 124, "FFmpeg merge timed out"
    return proc.returncode or 0, "\n".join(tail)


def merge_media_files(
    input_paths: List[str],
    output_path: str,
    mode: str = "audio",
    audio_format: str = "mp3",
    audio_bitrate: str = "128",
    video_container: str = "mp4",
    cancel_event: Optional[threading.Event] = None,
    log_cb: Optional[Callable[[str], None]] = None,
) -> str:
    """
    Merge ordered audio or video files on disk via FFmpeg.
    Tries ultra-fast low-RAM `-f concat -c copy` first; automatically falls back to re-encoding if streams differ.
    """
    ff = find_ffmpeg()
    if not ff:
        raise RuntimeError("FFmpeg not found (install imageio-ffmpeg or system ffmpeg)")
    valid = [p for p in input_paths if p and os.path.isfile(p) and os.path.getsize(p) > 0]
    if not valid:
        raise ValueError("No valid input files to merge")
    if len(valid) == 1:
        shutil.copyfile(valid[0], output_path)
        return output_path

    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    fd, list_path = tempfile.mkstemp(prefix="vctube_concat_", suffix=".txt")
    os.close(fd)
    try:
        with open(list_path, "w", encoding="utf-8") as f:
            for p in valid:
                safe_p = Path(p).resolve().as_posix().replace("'", "'\\''")
                f.write(f"file '{safe_p}'\n")

        # Pass 1: Fast stream-copy concat (~seconds even for 30h+ audio, ~15MB RAM)
        if log_cb:
            log_cb(f"Merging {len(valid)} files via FFmpeg stream-copy concat...")
        cmd_copy = [ff, "-y", "-f", "concat", "-safe", "0", "-i", list_path, "-c", "copy", output_path]
        rc, tail = _run_ffmpeg_cancellable(cmd_copy, cancel_event=cancel_event)
        if rc == 0 and os.path.isfile(output_path) and os.path.getsize(output_path) > 0:
            return output_path

        # Pass 2: Normalized re-encode fallback (handles mixed sample rates/codecs/resolutions)
        if log_cb:
            log_cb("Stream-copy concat incompatible across inputs; normalizing & re-encoding...")
        if os.path.isfile(output_path):
            try:
                os.remove(output_path)
            except OSError:
                pass

        if mode == "audio":
            br = audio_bitrate if audio_bitrate in ("64", "128", "192", "256", "320") else "128"
            af = audio_format.lower()
            cmd_re = [ff, "-y", "-f", "concat", "-safe", "0", "-i", list_path, "-vn"]
            if af == "mp3":
                cmd_re += ["-c:a", "libmp3lame", "-b:a", f"{br}k", "-ar", "44100", "-ac", "2"]
            elif af == "m4a" or af == "aac":
                cmd_re += ["-c:a", "aac", "-b:a", f"{br}k", "-ar", "44100", "-ac", "2"]
            elif af in ("opus", "webm_audio"):
                cmd_re += ["-c:a", "libopus", "-b:a", f"{br}k", "-ar", "48000", "-ac", "2"]
            elif af == "wav":
                cmd_re += ["-c:a", "pcm_s16le", "-ar", "44100", "-ac", "2"]
            elif af == "flac":
                cmd_re += ["-c:a", "flac", "-ar", "44100", "-ac", "2"]
            else:
                cmd_re += ["-b:a", f"{br}k", "-ar", "44100", "-ac", "2"]
            cmd_re.append(output_path)
        else:
            vc = video_container.lower()
            cmd_re = [ff, "-y", "-f", "concat", "-safe", "0", "-i", list_path]
            if vc == "webm":
                cmd_re += ["-c:v", "libvpx-vp9", "-crf", "32", "-b:v", "0", "-c:a", "libopus"]
            else:
                cmd_re += ["-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-c:a", "aac", "-b:a", "128k"]
            cmd_re.append(output_path)

        rc2, tail2 = _run_ffmpeg_cancellable(cmd_re, cancel_event=cancel_event)
        if rc2 != 0 or not os.path.isfile(output_path) or os.path.getsize(output_path) == 0:
            raise RuntimeError(f"FFmpeg merge failed (rc={rc2}): {tail2[-300:] or tail[-300:]}")
        return output_path
    finally:
        try:
            if os.path.isfile(list_path):
                os.remove(list_path)
        except OSError:
            pass
