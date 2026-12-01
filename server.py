#!/usr/bin/env python3
"""
Xiaozhi Vietnam Cloud Music + MCP Server (Lightweight FastAPI — Render / Koyeb Free Tier)

Uses ~75-90 MB RAM (no Gradio bloat, no Docker needed):
  1. Official xiaozhi.me Cloud MCP WebSocket Client (JSON-RPC 2.0 over wss://...)
     - cloud_music_search: YouTube / SoundCloud / ZingMP3 -> MP3 stream + Cover JPG + Synced .lrc
     - cloud_music_lyrics: Synced .lrc lyrics lookup via LRCLIB
     - cloud_radio_vov: VOV1 / VOV2 / VOV3 / VOV Giao Thong live MP3 streams
     - cloud_vn_news / cloud_vn_prices / cloud_vn_time
  2. FastAPI HTTP Streaming Proxy:
     - GET /           -> Lightweight HTML Dashboard + live tester
     - GET /health     -> JSON status (ping every 10m via cron-job.org to stay awake 24/7)
     - GET /search?q=  -> JSON tracks (title, artist, url, cover_url, lyrics_url)
     - GET /stream?q=  -> 24kHz mono 96kbps MP3 stream (with /tmp disk cache)
     - GET /yt?id=     -> 24kHz mono 96kbps MP3 stream by YouTube video ID
     - GET /lyrics?q=  -> UTF-8 synced .lrc text for ESP32-S3 karaoke display
     - GET /vov?ch=    -> Live VOV Radio HLS -> MP3 stream
"""

import asyncio
import datetime
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse

# ---------------------------------------------------------------------------
# Configuration & Runtime Paths
# ---------------------------------------------------------------------------

PORT = int(os.environ.get("PORT", "8000"))
MCP_ENDPOINT = os.environ.get("MCP_ENDPOINT", "").strip()
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
ZING_PROXY_URL = os.environ.get("ZING_PROXY_URL", "").strip().rstrip("/")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").strip().rstrip("/")
CACHE_DIR = Path(os.environ.get("MUSIC_CACHE_DIR", "/tmp/xiaozhi_music_cache"))
MAX_CACHED_SONGS = int(os.environ.get("MAX_CACHED_SONGS", "12"))


def _resolve_ffmpeg() -> str:
    sys_ff = shutil.which("ffmpeg")
    if sys_ff:
        return sys_ff
    try:
        import imageio_ffmpeg  # type: ignore

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return ""


FFMPEG_BIN = _resolve_ffmpeg()
HAS_FFMPEG = bool(FFMPEG_BIN)

VOV_STREAMS = {
    "vov1": ("VOV1 Thời Sự", "https://str.vov.gov.vn/vovlive/vov1vov5Vietnamese.sdp_aac/playlist.m3u8"),
    "vov2": ("VOV2 Văn Hóa Đời Sống", "https://str.vov.gov.vn/vovlive/vov2.sdp_aac/playlist.m3u8"),
    "vov3": ("VOV3 Âm Nhạc", "https://str.vov.gov.vn/vovlive/vov3.sdp_aac/playlist.m3u8"),
    "vovgt_hn": ("VOV Giao Thông Hà Nội", "https://str.vov.gov.vn/vovlive/vovGTHN.sdp_aac/playlist.m3u8"),
    "vovgt_hcm": ("VOV Giao Thông TP.HCM", "https://str.vov.gov.vn/vovlive/vovGTHCM.sdp_aac/playlist.m3u8"),
}

VN_RSS_FEEDS = {
    "moi": "https://vnexpress.net/rss/tin-moi-nhat.rss",
    "thoi_su": "https://vnexpress.net/rss/thoi-su.rss",
    "the_gioi": "https://vnexpress.net/rss/the-gioi.rss",
    "kinh_doanh": "https://vnexpress.net/rss/kinh-doanh.rss",
    "the_thao": "https://vnexpress.net/rss/the-thao.rss",
    "cong_nghe": "https://vnexpress.net/rss/khoa-hoc-cong-nghe.rss",
    "giai_tri": "https://vnexpress.net/rss/giai-tri.rss",
    "tuoi_tre": "https://tuoitre.vn/rss/tin-moi-nhat.rss",
    "dan_tri": "https://dantri.com.vn/rss/home.rss",
}

MCP_STATE: dict[str, Any] = {
    "connected": False,
    "last_status": "Chưa đặt biến môi trường MCP_ENDPOINT" if not MCP_ENDPOINT else "Đang kết nối...",
    "tool_calls": 0,
    "started_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
}

_LYRICS_CACHE: dict[str, tuple[float, str]] = {}
_SEARCH_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_CACHE_LOCK = threading.Lock()
_MCP_STARTED = False


def get_public_base_url(request: Request | None = None) -> str:
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL
    render_url = os.environ.get("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
    if render_url:
        return render_url
    koyeb_domain = os.environ.get("KOYEB_PUBLIC_DOMAIN", "").strip()
    if koyeb_domain:
        return f"https://{koyeb_domain}"
    if request is not None:
        return str(request.base_url).rstrip("/")
    return f"http://localhost:{PORT}"


def http_get_text(url: str, timeout: int = 10, headers: dict[str, str] | None = None) -> str:
    req_headers = {
        "User-Agent": "Mozilla/5.0 (compatible; XiaozhiCloudMusicMCP/1.1)",
        "Accept": "*/*",
    }
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, headers=req_headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="ignore")


def http_get_json(url: str, timeout: int = 10, headers: dict[str, str] | None = None) -> Any:
    return json.loads(http_get_text(url, timeout=timeout, headers=headers))


# ---------------------------------------------------------------------------
# Lyrics Engine (LRCLIB Synced .lrc)
# ---------------------------------------------------------------------------


def clean_song_title_for_lyrics(raw: str) -> str:
    s = html.unescape(raw or "").strip()
    s = re.sub(
        r"[\(\[\{].*?(official|mv|music video|lyric|lyrics|audio|hd|4k|live|remix|prod\.).*?[\)\]\}]",
        "",
        s,
        flags=re.I,
    )
    s = re.sub(
        r"\b(official\s*mv|official\s*music\s*video|official\s*audio|lyric\s*video|lyrics|full\s*hd|4k)\b",
        "",
        s,
        flags=re.I,
    )
    s = re.sub(r"\s*\|\s*.*$", "", s)
    s = re.sub(r"\s+", " ", s).strip(" -–—|")
    return s or raw.strip()


def fetch_lrc_lyrics(query: str) -> str:
    cleaned = clean_song_title_for_lyrics(query)
    if not cleaned:
        return ""
    cache_key = cleaned.lower()
    now = time.time()
    with _CACHE_LOCK:
        hit = _LYRICS_CACHE.get(cache_key)
        if hit and (now - hit[0]) < 3600:
            return hit[1]

    lrc_text = ""
    candidates = [cleaned]
    if " - " in cleaned:
        parts = [p.strip() for p in cleaned.split(" - ", 1)]
        if parts[0]:
            candidates.append(parts[0])
        if len(parts) > 1 and parts[1]:
            candidates.append(f"{parts[1]} {parts[0]}")

    for q in candidates:
        try:
            url = "https://lrclib.net/api/search?q=" + urllib.parse.quote(q)
            items = http_get_json(url, timeout=6)
            if not isinstance(items, list) or not items:
                continue
            for item in items:
                synced = (item.get("syncedLyrics") or "").strip()
                if synced and "[" in synced:
                    lrc_text = synced
                    break
            if lrc_text:
                break
            for item in items:
                plain = (item.get("plainLyrics") or "").strip()
                if plain:
                    lines = [ln.strip() for ln in plain.splitlines() if ln.strip()]
                    wrapped = []
                    sec = 2
                    for ln in lines[:80]:
                        wrapped.append(f"[{sec // 60:02d}:{sec % 60:02d}.00] {ln}")
                        sec += 4
                    lrc_text = "\n".join(wrapped)
                    break
            if lrc_text:
                break
        except Exception:
            continue

    with _CACHE_LOCK:
        _LYRICS_CACHE[cache_key] = (now, lrc_text)
    return lrc_text


# ---------------------------------------------------------------------------
# Multi-Source Music Search (YouTube / SoundCloud / ZingMP3 / VOV)
# ---------------------------------------------------------------------------


def _run_ytdlp_json(search_spec: str, limit: int = 3, timeout: int = 16) -> list[dict[str, Any]]:
    cmd = [
        sys.executable,
        "-m",
        "yt_dlp",
        "--flat-playlist",
        "--dump-json",
        "--no-warnings",
        "--quiet",
        search_spec,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if proc.returncode != 0:
        return []
    out: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            continue
        if len(out) >= limit:
            break
    return out


def search_music_tracks(query: str, base_url: str, limit: int = 3) -> list[dict[str, Any]]:
    q = (query or "").strip()
    if not q:
        return []

    low = q.lower()
    for key, (label, _) in VOV_STREAMS.items():
        if (
            key in low
            or (key == "vovgt_hn" and "giao thông hà nội" in low)
            or (key == "vovgt_hcm" and "giao thông hồ chí minh" in low)
        ):
            return [
                {
                    "title": label,
                    "artist": "Đài Tiếng Nói Việt Nam (VOV)",
                    "source": "vov",
                    "url": f"{base_url}/vov?ch={key}",
                    "stream_url": f"{base_url}/vov?ch={key}",
                    "cover_url": "",
                    "lyrics_url": "",
                }
            ]

    cache_key = f"{base_url}|{low}|{limit}"
    now = time.time()
    with _CACHE_LOCK:
        hit = _SEARCH_CACHE.get(cache_key)
        if hit and (now - hit[0]) < 600:
            return hit[1]

    results: list[dict[str, Any]] = []

    if ZING_PROXY_URL:
        try:
            zurl = f"{ZING_PROXY_URL}/search?q={urllib.parse.quote(q)}"
            zdata = http_get_json(zurl, timeout=6)
            zitems = zdata if isinstance(zdata, list) else (zdata.get("results") or zdata.get("tracks") or [])
            for it in zitems[:limit]:
                if not isinstance(it, dict):
                    continue
                u = it.get("url") or it.get("stream_url") or it.get("audio_url") or ""
                if not u:
                    continue
                title = str(it.get("title") or it.get("name") or q)
                artist = str(it.get("artist") or "")
                cover = str(it.get("cover_url") or it.get("thumbnail") or "")
                lyrics_u = str(it.get("lyrics_url") or f"{base_url}/lyrics?q={urllib.parse.quote(title)}")
                results.append(
                    {
                        "title": title,
                        "artist": artist,
                        "source": "zingmp3",
                        "url": u,
                        "stream_url": u,
                        "cover_url": cover,
                        "lyrics_url": lyrics_u,
                    }
                )
        except Exception:
            pass

    if not results and YOUTUBE_API_KEY:
        try:
            yt_api = (
                "https://www.googleapis.com/youtube/v3/search?part=snippet&type=video&videoCategoryId=10"
                f"&maxResults={limit}&q={urllib.parse.quote(q)}&key={urllib.parse.quote(YOUTUBE_API_KEY)}"
            )
            data = http_get_json(yt_api, timeout=6)
            for item in data.get("items", []):
                vid = item.get("id", {}).get("videoId", "")
                snip = item.get("snippet", {})
                if not vid:
                    continue
                title = html.unescape(snip.get("title") or q)
                artist = html.unescape(snip.get("channelTitle") or "")
                cover = (
                    snip.get("thumbnails", {}).get("high", {}).get("url")
                    or f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
                )
                stream_u = f"{base_url}/yt?id={vid}&title={urllib.parse.quote(title)}"
                results.append(
                    {
                        "title": title,
                        "artist": artist,
                        "source": "youtube",
                        "video_id": vid,
                        "url": stream_u,
                        "stream_url": stream_u,
                        "cover_url": cover,
                        "lyrics_url": f"{base_url}/lyrics?q={urllib.parse.quote(title)}",
                    }
                )
        except Exception:
            pass

    if not results:
        try:
            entries = _run_ytdlp_json(f"ytsearch{limit}:{q}", limit=limit)
            for e in entries:
                vid = e.get("id") or ""
                if not vid:
                    continue
                title = html.unescape(str(e.get("title") or q))
                artist = html.unescape(str(e.get("uploader") or e.get("channel") or ""))
                cover = str(e.get("thumbnail") or f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg")
                stream_u = f"{base_url}/yt?id={vid}&title={urllib.parse.quote(title)}"
                results.append(
                    {
                        "title": title,
                        "artist": artist,
                        "source": "youtube",
                        "video_id": vid,
                        "url": stream_u,
                        "stream_url": stream_u,
                        "cover_url": cover,
                        "lyrics_url": f"{base_url}/lyrics?q={urllib.parse.quote(title)}",
                    }
                )
        except Exception:
            pass

    if not results:
        try:
            entries = _run_ytdlp_json(f"scsearch{limit}:{q}", limit=limit)
            for e in entries:
                page_url = e.get("webpage_url") or e.get("url") or ""
                if not page_url:
                    continue
                title = html.unescape(str(e.get("title") or q))
                artist = html.unescape(str(e.get("uploader") or ""))
                cover = str(e.get("thumbnail") or "")
                stream_u = f"{base_url}/stream?q={urllib.parse.quote(page_url)}"
                results.append(
                    {
                        "title": title,
                        "artist": artist,
                        "source": "soundcloud",
                        "url": stream_u,
                        "stream_url": stream_u,
                        "cover_url": cover,
                        "lyrics_url": f"{base_url}/lyrics?q={urllib.parse.quote(title)}",
                    }
                )
        except Exception:
            pass

    if results:
        with _CACHE_LOCK:
            _SEARCH_CACHE[cache_key] = (now, results)
    return results


# ---------------------------------------------------------------------------
# MP3 Transcoding & Disk Cache (24kHz Mono 96kbps — ESP32-S3 Friendly)
# ---------------------------------------------------------------------------


def _prune_cache() -> None:
    try:
        if not CACHE_DIR.exists():
            return
        files = sorted(CACHE_DIR.glob("*.mp3"), key=lambda p: p.stat().st_mtime, reverse=True)
        for old in files[MAX_CACHED_SONGS:]:
            old.unlink(missing_ok=True)
    except Exception:
        pass


def _resolve_direct_audio_url(target: str) -> str:
    cmd = [
        sys.executable,
        "-m",
        "yt_dlp",
        "-f",
        "bestaudio[ext=m4a]/bestaudio/best",
        "-g",
        "--no-playlist",
        "--no-warnings",
        "--quiet",
        target,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=22)
    if proc.returncode != 0:
        return ""
    for ln in proc.stdout.splitlines():
        ln = ln.strip()
        if ln.startswith("http"):
            return ln
    return ""


def stream_mp3_generator(source_spec: str, cache_key: str, live_stream: bool = False):
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_file = CACHE_DIR / f"{hashlib.md5(cache_key.encode('utf-8')).hexdigest()}.mp3"

    if not live_stream and cache_file.exists() and cache_file.stat().st_size > 16384:
        with cache_file.open("rb") as fh:
            while True:
                chunk = fh.read(8192)
                if not chunk:
                    break
                yield chunk
        return

    audio_url = source_spec
    if not live_stream and (
        not source_spec.startswith("http")
        or "youtube.com" in source_spec
        or "youtu.be" in source_spec
        or "soundcloud.com" in source_spec
    ):
        audio_url = _resolve_direct_audio_url(source_spec)

    if not audio_url:
        return

    if not HAS_FFMPEG:
        req = urllib.request.Request(audio_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            while True:
                chunk = resp.read(8192)
                if not chunk:
                    break
                yield chunk
        return

    ff_cmd = [
        FFMPEG_BIN,
        "-hide_banner",
        "-loglevel",
        "error",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "4",
        "-i",
        audio_url,
        "-vn",
        "-ac",
        "1",
        "-ar",
        "24000",
        "-b:a",
        "96k",
        "-f",
        "mp3",
        "pipe:1",
    ]
    proc = subprocess.Popen(ff_cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    tmp_path = cache_file.with_suffix(".tmp") if not live_stream else None
    tmp_fh = tmp_path.open("wb") if tmp_path is not None else None
    total_bytes = 0
    try:
        assert proc.stdout is not None
        while True:
            chunk = proc.stdout.read(4096)
            if not chunk:
                break
            total_bytes += len(chunk)
            if tmp_fh is not None:
                tmp_fh.write(chunk)
            yield chunk
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        if tmp_fh is not None:
            tmp_fh.close()
        if tmp_path is not None:
            if total_bytes > 24576:
                try:
                    tmp_path.replace(cache_file)
                    _prune_cache()
                except Exception:
                    tmp_path.unlink(missing_ok=True)
            else:
                tmp_path.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# Vietnam Utilities
# ---------------------------------------------------------------------------


def get_vn_news(category: str = "moi", limit: int = 5) -> str:
    feed_url = VN_RSS_FEEDS.get((category or "moi").lower().strip(), VN_RSS_FEEDS["moi"])
    xml_txt = http_get_text(feed_url, timeout=8)
    root = ET.fromstring(xml_txt)
    items = root.findall(".//item")[: max(1, min(limit, 8))]
    lines = []
    for idx, it in enumerate(items, 1):
        title = html.unescape((it.findtext("title") or "").strip())
        desc = re.sub(r"<[^>]+>", "", html.unescape(it.findtext("description") or "")).strip()
        lines.append(f"{idx}. {title}: {desc[:140]}")
    return "\n".join(lines) if lines else "Không lấy được tin tức lúc này."


def get_vn_prices() -> str:
    parts = []
    try:
        fx = http_get_json("https://open.er-api.com/v6/latest/USD", timeout=6)
        vnd = fx.get("rates", {}).get("VND")
        if vnd:
            parts.append(f"Tỷ giá USD/VND tham khảo: 1 USD ≈ {vnd:,.0f} VND")
    except Exception:
        pass
    try:
        xml_txt = http_get_text("https://sjc.com.vn/xml/tygiavang.xml", timeout=6)
        root = ET.fromstring(xml_txt)
        for item in root.findall(".//item"):
            typ = item.attrib.get("type", "")
            if "SJC" in typ:
                parts.append(f"Vàng {typ}: Mua {item.attrib.get('buy')} - Bán {item.attrib.get('sell')} (triệu/lượng)")
                break
    except Exception:
        pass
    return "\n".join(parts) if parts else "Tạm thời không lấy được giá vàng/tỷ giá."


def get_vn_date_info() -> str:
    tz_vn = datetime.timezone(datetime.timedelta(hours=7))
    now = datetime.datetime.now(tz_vn)
    weekdays = ["Thứ Hai", "Thứ Ba", "Thứ Tư", "Thứ Năm", "Thứ Sáu", "Thứ Bảy", "Chủ Nhật"]
    return f"Hôm nay là {weekdays[now.weekday()]}, ngày {now.day:02d}/{now.month:02d}/{now.year} ({now.strftime('%H:%M')} giờ Việt Nam)."


# ---------------------------------------------------------------------------
# Official xiaozhi.me Cloud MCP WebSocket Client (JSON-RPC 2.0)
# ---------------------------------------------------------------------------

MCP_TOOLS = [
    {
        "name": "cloud_music_search",
        "description": (
            "Tìm bài hát Việt Nam / Quốc tế trên Cloud (YouTube, SoundCloud, ZingMP3) không cần bật máy tính. "
            "Trả về tên bài hát, ca sĩ, link stream MP3, link ảnh bìa JPG và link lời bài hát .lrc. "
            "Sau khi có kết quả, hãy gọi tool self.music.play trên xe với query là stream_url bên dưới."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Tên bài hát và/hoặc ca sĩ"},
            },
            "required": ["query"],
        },
    },
    {
        "name": "cloud_music_lyrics",
        "description": "Lấy lời bài hát (.lrc đồng bộ theo thời gian) cho một bài hát.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "song": {"type": "string", "description": "Tên bài hát cần tìm lời"},
            },
            "required": ["song"],
        },
    },
    {
        "name": "cloud_radio_vov",
        "description": "Lấy link stream MP3 trực tiếp các kênh VOV: vov1, vov2, vov3, vovgt_hn, vovgt_hcm.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel": {"type": "string", "description": "vov1, vov2, vov3, vovgt_hn hoặc vovgt_hcm"},
            },
            "required": ["channel"],
        },
    },
    {
        "name": "cloud_vn_news",
        "description": "Đọc tin tức mới nhất tại Việt Nam (VnExpress, Tuổi Trẻ, Dân Trí).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "category": {"type": "string", "description": "moi, thoi_su, the_gioi, kinh_doanh, the_thao, cong_nghe, giai_tri, tuoi_tre, dan_tri"},
            },
        },
    },
    {
        "name": "cloud_vn_prices",
        "description": "Tra cứu giá vàng SJC và tỷ giá USD/VND mới nhất.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "cloud_vn_time",
        "description": "Xem ngày giờ hiện tại theo múi giờ Việt Nam (UTC+7).",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def execute_mcp_tool(name: str, args: dict[str, Any]) -> str:
    MCP_STATE["tool_calls"] = int(MCP_STATE.get("tool_calls", 0)) + 1
    base_url = get_public_base_url()

    if name == "cloud_music_search":
        q = str(args.get("query") or "").strip()
        tracks = search_music_tracks(q, base_url=base_url, limit=3)
        if not tracks:
            return json.dumps({"ok": False, "error": f"Không tìm thấy bài hát '{q}'"}, ensure_ascii=False)
        top = tracks[0]
        has_lrc = bool(fetch_lrc_lyrics(top["title"]))
        return json.dumps(
            {
                "ok": True,
                "instruction": "Hãy gọi self.music.play trên thiết bị với query là stream_url bên dưới để phát full bài.",
                "best_match": {
                    "title": top["title"],
                    "artist": top.get("artist", ""),
                    "source": top.get("source", ""),
                    "stream_url": top["stream_url"],
                    "cover_url": top.get("cover_url", ""),
                    "lyrics_url": top.get("lyrics_url", ""),
                    "has_synced_lyrics": has_lrc,
                },
                "alternatives": tracks[1:],
            },
            ensure_ascii=False,
        )

    if name == "cloud_music_lyrics":
        song = str(args.get("song") or "").strip()
        lrc = fetch_lrc_lyrics(song)
        return lrc[:2500] if lrc else f"Không tìm thấy lời bài hát cho '{song}'."

    if name == "cloud_radio_vov":
        ch = str(args.get("channel") or "vov3").lower().strip()
        if ch not in VOV_STREAMS:
            ch = "vov3"
        label, _ = VOV_STREAMS[ch]
        return json.dumps(
            {
                "ok": True,
                "channel": ch,
                "title": label,
                "stream_url": f"{base_url}/vov?ch={ch}",
                "instruction": "Gọi self.music.play với query là stream_url để nghe trực tiếp.",
            },
            ensure_ascii=False,
        )

    if name == "cloud_vn_news":
        return get_vn_news(str(args.get("category") or "moi"))

    if name == "cloud_vn_prices":
        return get_vn_prices()

    if name == "cloud_vn_time":
        return get_vn_date_info()

    return f"Unknown tool: {name}"


async def mcp_ws_loop() -> None:
    if not MCP_ENDPOINT:
        MCP_STATE["connected"] = False
        MCP_STATE["last_status"] = "Chưa cấu hình biến môi trường MCP_ENDPOINT"
        return

    import websockets

    backoff = 2
    while True:
        try:
            MCP_STATE["last_status"] = "Đang kết nối tới xiaozhi.me MCP..."
            async with websockets.connect(
                MCP_ENDPOINT,
                ping_interval=25,
                ping_timeout=20,
                max_size=2 * 1024 * 1024,
            ) as ws:
                MCP_STATE["connected"] = True
                MCP_STATE["last_status"] = "Đã kết nối xiaozhi.me Cloud MCP (24/7)"
                backoff = 2
                async for raw_msg in ws:
                    try:
                        msg = json.loads(raw_msg)
                    except Exception:
                        continue
                    method = msg.get("method")
                    req_id = msg.get("id")

                    if method == "initialize" and req_id is not None:
                        resp = {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "xiaozhi-vn-cloud-music-mcp", "version": "1.1.0"},
                            },
                        }
                        await ws.send(json.dumps(resp))
                    elif method == "ping" and req_id is not None:
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": {}}))
                    elif method == "tools/list" and req_id is not None:
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": req_id, "result": {"tools": MCP_TOOLS}}))
                    elif method == "tools/call" and req_id is not None:
                        params = msg.get("params") or {}
                        tname = str(params.get("name") or "")
                        targs = params.get("arguments") or {}
                        try:
                            text_out = await asyncio.to_thread(execute_mcp_tool, tname, targs)
                            is_err = False
                        except Exception as exc:
                            text_out = f"Tool error: {exc}"
                            is_err = True
                        resp = {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "content": [{"type": "text", "text": text_out}],
                                "isError": is_err,
                            },
                        }
                        await ws.send(json.dumps(resp, ensure_ascii=False))
        except Exception as exc:
            MCP_STATE["connected"] = False
            MCP_STATE["last_status"] = f"Mất kết nối ({exc}), đang thử lại sau {backoff}s..."
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


def start_mcp_background_thread() -> None:
    global _MCP_STARTED
    if _MCP_STARTED:
        return
    _MCP_STARTED = True
    threading.Thread(target=lambda: asyncio.run(mcp_ws_loop()), daemon=True, name="xiaozhi-mcp-ws").start()


# ---------------------------------------------------------------------------
# FastAPI App (Render / Koyeb Ready)
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(_app: FastAPI):
    start_mcp_background_thread()
    yield


app = FastAPI(title="Xiaozhi Vietnam Cloud Music + MCP Server", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request):
    base_url = get_public_base_url(request)
    badge = "🟢 Đã kết nối" if MCP_STATE["connected"] else "🟡 Chưa kết nối"
    status_esc = html.escape(str(MCP_STATE["last_status"]))
    base_esc = html.escape(base_url)
    return f"""<!doctype html>
<html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Xiaozhi Cloud Music MCP</title>
<style>
body{{font-family:system-ui,sans-serif;background:#08101e;color:#eaf6ff;max-width:740px;margin:28px auto;padding:0 16px}}
.card{{background:#101c30;border:1px solid #1e3a5f;border-radius:14px;padding:18px;margin-bottom:16px}}
input{{width:72%;padding:10px;border-radius:8px;border:1px solid #2b4d78;background:#08101e;color:#fff}}
button{{padding:10px 16px;border-radius:8px;border:0;background:#00b8d4;color:#031018;font-weight:700;cursor:pointer}}
pre{{background:#050b14;padding:12px;border-radius:8px;overflow:auto;max-height:260px;white-space:pre-wrap}}
code{{background:#162640;padding:2px 6px;border-radius:5px;color:#7ce8ff}}
</style></head><body>
<div class="card">
  <h2>🎵 Xiaozhi Vietnam Cloud Music + MCP Server</h2>
  <p><b>MCP:</b> {badge} — <code>{status_esc}</code> (Calls: {MCP_STATE["tool_calls"]})</p>
  <p><b>FFmpeg MP3 24kHz:</b> <code>{"OK" if HAS_FFMPEG else "Fallback"}</code></p>
  <p><b>Link gắn vào xe:</b> <code>{base_esc}</code></p>
  <p>Nói với xe: <i>"Đặt server nhạc thành {base_esc}"</i></p>
</div>
<div class="card">
  <h3>🔎 Test tìm nhạc + lời .lrc</h3>
  <input id="q" placeholder="Ví dụ: Lệ Lưu Ly Vũ Phụng Tiên">
  <button onclick="go()">Tìm</button>
  <div id="out" style="margin-top:12px"></div>
</div>
<script>
async function go(){{
  const q=document.getElementById('q').value.trim(); if(!q) return;
  const out=document.getElementById('out'); out.innerHTML='Đang tìm...';
  const r=await fetch('/search?q='+encodeURIComponent(q)).then(x=>x.json());
  if(!r.results||!r.results.length){{out.innerHTML='Không tìm thấy.';return;}}
  const t=r.results[0];
  const lrc=t.lyrics_url?await fetch(t.lyrics_url).then(x=>x.text()):'';
  out.innerHTML=`<p><b>${{t.title}}</b> (${{t.source}})</p>`
    +(t.cover_url?`<img src="${{t.cover_url}}" style="height:140px;border-radius:8px"><br>`:'')
    +`<audio controls src="${{t.stream_url}}" style="width:100%;margin:10px 0"></audio>`
    +`<pre>${{(lrc||'(Chưa có lời .lrc)').replace(/</g,'&lt;')}}</pre>`;
}}
</script></body></html>"""


@app.get("/health")
def api_health(request: Request):
    cached = len(list(CACHE_DIR.glob("*.mp3"))) if CACHE_DIR.exists() else 0
    return JSONResponse(
        {
            "ok": True,
            "service": "Xiaozhi Vietnam Cloud Music + MCP (FastAPI)",
            "public_url": get_public_base_url(request),
            "mcp_connected": MCP_STATE["connected"],
            "mcp_status": MCP_STATE["last_status"],
            "mcp_tool_calls": MCP_STATE["tool_calls"],
            "ffmpeg_mp3": HAS_FFMPEG,
            "cached_songs": cached,
        }
    )


@app.get("/search")
def api_search(request: Request, q: str = Query(..., min_length=1)):
    base_url = get_public_base_url(request)
    tracks = search_music_tracks(q, base_url=base_url, limit=5)
    return JSONResponse({"ok": True, "query": q, "results": tracks})


@app.get("/lyrics")
def api_lyrics(q: str = Query(..., min_length=1)):
    lrc = fetch_lrc_lyrics(q)
    return PlainTextResponse(lrc, media_type="text/plain; charset=utf-8")


@app.get("/yt")
def api_yt_stream(id: str = Query(..., min_length=6), title: str = Query("")):
    vid = re.sub(r"[^A-Za-z0-9_-]", "", id)[:15]
    yt_url = f"https://www.youtube.com/watch?v={vid}"
    return StreamingResponse(
        stream_mp3_generator(yt_url, cache_key=f"yt:{vid}", live_stream=False),
        media_type="audio/mpeg",
        headers={"Cache-Control": "no-cache"},
    )


@app.get("/stream")
def api_stream(q: str = Query(..., min_length=1)):
    target = q.strip()
    if not target.startswith("http"):
        target = f"ytsearch1:{target}"
    return StreamingResponse(
        stream_mp3_generator(target, cache_key=f"q:{target.lower()}", live_stream=False),
        media_type="audio/mpeg",
        headers={"Cache-Control": "no-cache"},
    )


@app.get("/vov")
def api_vov(ch: str = Query("vov3")):
    key = ch.lower().strip()
    if key not in VOV_STREAMS:
        key = "vov3"
    _, hls_url = VOV_STREAMS[key]
    return StreamingResponse(
        stream_mp3_generator(hls_url, cache_key=f"vov:{key}", live_stream=True),
        media_type="audio/mpeg",
        headers={"Cache-Control": "no-cache"},
    )


if __name__ == "__main__":
    start_mcp_background_thread()
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
