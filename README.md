# VCTube Studio (`vctube_onrender_com`)

Multi-platform batch media & playlist downloader with smart episode ordering, FFmpeg audio/video conversion & merging, built-in HTML5 player, checkpointed background jobs, and multi-account Webshare proxy rotation.

## Features
- **Multi-Platform**: YouTube (videos, Shorts, playlists, mixes), Facebook (`share/r/`, `share/v/`, watch, reels), Instagram (video/reels via `yt-dlp`, photo/carousel fallback via `gallery-dl`), plus direct media URLs.
- **Audio & Video Formats**:
  - **Audio**: `mp3` (default), `m4a`, `opus`, `wav`, `flac`, `aac`, `webm_audio` at `64`, `128`, `192`, `256`, `320`, or `best` bitrate.
  - **Video**: `144p`, `240p`, `360p`, `480p`, `720p`, `1080p`, `1440p`, `2160p`, or `best` in `mp4`, `mkv`, or `webm`.
- **Playlists & Smart Episode Merge**:
  - Toggle single video vs entire playlist + optional range (`1-10`).
  - Automatically orders episodes naturally (`ep-1`, `ep-2`, `ep-3`, etc. even if the playlist was uploaded out of order) before merging into one MP3/video or every N tracks.
- **Background Jobs & Player**:
  - Jobs persist in `data/jobs_state.json`; pause, resume, cancel, retry from checkpoint, play in-browser, or download single files / ZIP bundles.
- **Anti-429 Multi-Account Proxy Pool + Cookies**:
  - Rotates across multiple Webshare API keys (10-IP pools + rotating gateways), `free-proxy`, and direct fallback (`proxy_then_direct` / `direct_then_proxy`), plus optional Netscape `cookies.txt` upload.
- **Legacy `vctube` Endpoint Compatible**:
  - `GET /?url=...&format=mp3` and `POST /` still work for direct `curl` / script requests.

## Local Setup (Conda `env`)
```bash
conda activate env
pip install -r requirements.txt
python app.py
```

## Render Deployment
- **Build Command**: `pip install -r requirements.txt`
- **Start Command**: `gunicorn -w 1 -k gthread --threads 16 --timeout 300 --graceful-timeout 60 -b 0.0.0.0:$PORT app:app`
- **Recommended Env Vars**: `PYTHON_VERSION=3.12.8`, `WEB_CONCURRENCY=1`, `PROXY_ADMIN_TOKEN`, `WEBSHARE_API_KEYS`, `PROXY_URLS`, `PROXY_STRATEGY=proxy_then_direct`.
- **Uptime Ping**: `GET /ping` returns `ok` (`200`).
