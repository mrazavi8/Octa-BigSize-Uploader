"""
میکروسرویس کمکی Octa-BigSize-Uploader (FastAPI + yt-dlp + Telethon/cryptg):
- مخصوص دانلود و آپلود ویدیوهای 720p و 1080p بالای ۵۰ مگابایت (تا سقف ۳۵۰ مگابایت) به کانال پل
- اتصال درخواستی (On-Demand) به تلگرام + قطع اتصال فوری پس از آپلود جهت فعال ماندن Serverless/Sleep در Railway
- کش دیسک Deno/EJS + دانلود IPv4 با چانک ۱۰ مگابایتی + قطع خودکار پروفایل کند (ضد-تراتلینگ)
- تفکیک هوشمند لینک‌های یوتیوب از سایر پلتفرم‌ها و تشخیص فوری عبور از سقف حجم (_SizeExceededError)
- اجرای ایمن و بدون باگ ffprobe/ffmpeg قابل لغو (تک‌تسک communicate بدون خطای Python 3.11)
- تایم‌اوت سخت ۲۶۵ ثانیه‌ای با مهلت خروج تمیز ترد پس‌زمینه جهت حفاظت از دیسک ۱ گیگابایتی و تضمین بازگشت کردیت
- پشتیبانی از پیشرفت زنده (/api/job/{job_id}) و لغو آنی حتی در صف انتظار (/api/job/{job_id}/cancel)
"""

from __future__ import annotations

import asyncio
import base64
import hmac
import json
import logging
import os
import shutil
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import uvicorn
import yt_dlp
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.functions.channels import GetChannelsRequest
from telethon.tl.types import DocumentAttributeVideo, InputChannel, InputPeerChannel, PeerChannel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logging.getLogger("telethon").setLevel(logging.WARNING)
log = logging.getLogger("octa.mtproto")


# =========================================================
# ۱. تنظیمات محیطی و محدوده‌های سخت حفاظت از سرور رایگان
# =========================================================

def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


UPLOADER_SECRET: str = (
    os.getenv("MTPROTO_UPLOADER_SECRET", "").strip()
    or os.getenv("UPLOADER_SECRET", "").strip()
)
TG_API_ID: int = _env_int("TG_API_ID", 0)
TG_API_HASH: str = os.getenv("TG_API_HASH", "").strip()
BOT_TOKEN: str = (
    os.getenv("MTPROTO_BOT_TOKEN", "").strip()
    or os.getenv("DOWNLOADER_BOT_TOKEN", "").strip()
)
MTPROTO_STRING_SESSION: str = os.getenv("MTPROTO_STRING_SESSION", "").strip()
YT_COOKIES_B64: str = os.getenv("YT_COOKIES_B64", "").strip()
EXTRACTOR_PROXY: str = os.getenv("EXTRACTOR_PROXY", "").strip()

WORK_DIR = Path(os.getenv("TEMP_MEDIA_DIR", "/tmp/octa_mtproto"))
WORK_DIR.mkdir(parents=True, exist_ok=True)
YTDLP_CACHE_DIR = WORK_DIR / "ytdlp_cache"
SESSION_PREFIX = str(WORK_DIR / "mtproto_bot_session")

DEFAULT_BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/132.0.0.0 Safari/537.36"
)

HARD_MAX_MB = 350
# تایم‌اوت سخت کمتر از Octa-Downloader (290s) و @AIOctabot (330s) برای تضمین پاسخ JSON و Refund کردیت
UPLOAD_HARD_TIMEOUT_SEC = float(max(120, min(_env_int("UPLOAD_HARD_TIMEOUT_SEC", 265), 275)))
THROTTLE_MIN_BPS = 150 * 1024  # حداقل سرعت مجاز (150 KB/s) پیش از سوییچ به پروفایل بعدی

START_TIME = time.time()
_upload_semaphore = asyncio.Semaphore(1)


# =========================================================
# ۲. مدیریت Jobهای زنده و استثناهای لغو / تراتلینگ / سقف حجم
# =========================================================

class UploadCancelledError(Exception):
    """پرتاب می‌شود زمانی که دستور لغو از سمت Octa-Downloader برسد یا تایم‌اوت شود."""


class _ThrottledDownloadError(Exception):
    """پرتاب می‌شود زمانی که سرعت دانلود یک پروفایل بیش از ۸ ثانیه زیر 150KB/s بماند."""


class _SizeExceededError(Exception):
    """پرتاب می‌شود زمانی که حجم واقعی فایل در حین دانلود از سقف مجاز عبور کند."""


@dataclass
class UploadJob:
    job_id: str
    stage: str = "analyzing"  # analyzing | downloading | merging | uploading | done | cancelled | error
    percent: float = 0.0
    downloaded_bytes: int = 0
    total_bytes: int = 0
    speed_bps: float = 0.0
    quality_label: str = ""
    cancelled: bool = False
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.job_id,
            "stage": self.stage,
            "percent": round(max(0.0, min(100.0, float(self.percent))), 1),
            "downloaded_bytes": int(self.downloaded_bytes or 0),
            "total_bytes": int(self.total_bytes or 0),
            "speed_bps": float(self.speed_bps or 0.0),
            "quality_label": self.quality_label,
            "cancelled": self.cancelled,
            "updated_at": self.updated_at,
        }


class JobStore:
    def __init__(self) -> None:
        self._jobs: Dict[str, UploadJob] = {}
        self._pre_cancelled: Dict[str, float] = {}

    def create(self, job_id: str, quality_label: str = "") -> UploadJob:
        self.cleanup()
        jid = job_id.strip() or uuid.uuid4().hex[:12]
        pre = jid in self._pre_cancelled
        job = UploadJob(
            job_id=jid,
            stage="cancelled" if pre else "analyzing",
            percent=0.0 if pre else 10.0,
            quality_label=quality_label,
            cancelled=pre,
        )
        self._jobs[jid] = job
        return job

    def get(self, job_id: str) -> Optional[UploadJob]:
        return self._jobs.get(job_id.strip())

    def update(self, job_id: str, **kwargs: Any) -> None:
        job = self._jobs.get(job_id.strip())
        if not job:
            return
        if job.cancelled and kwargs.get("stage") != "cancelled":
            return
        for k, v in kwargs.items():
            if hasattr(job, k) and v is not None:
                setattr(job, k, v)
        job.updated_at = time.time()

    def cancel(self, job_id: str) -> None:
        jid = job_id.strip()
        self._pre_cancelled[jid] = time.time()
        job = self._jobs.get(jid)
        if job:
            job.cancelled = True
            job.stage = "cancelled"
            job.updated_at = time.time()

    def is_cancelled(self, job_id: str) -> bool:
        jid = job_id.strip()
        if jid in self._pre_cancelled:
            return True
        job = self._jobs.get(jid)
        return bool(job and job.cancelled)

    def finish(self, job_id: str, stage: str = "done") -> None:
        job = self._jobs.get(job_id.strip())
        if job and not job.cancelled:
            job.stage = stage
            if stage == "done":
                job.percent = 100.0
            job.updated_at = time.time()

    def cleanup(self, max_age: int = 600) -> None:
        now = time.time()
        for k in list(self._jobs.keys()):
            if now - self._jobs[k].updated_at > max_age:
                self._jobs.pop(k, None)
        for k in list(self._pre_cancelled.keys()):
            if now - self._pre_cancelled[k] > max_age:
                self._pre_cancelled.pop(k, None)


jobs = JobStore()


# =========================================================
# ۳. دانلود مستقیم ویدیو با yt-dlp (تفکیک پلتفرم + ضد-تراتلینگ + تشخیص آنی سقف حجم)
# =========================================================

class _YtLogger:
    def debug(self, msg: str) -> None:
        pass

    def info(self, msg: str) -> None:
        pass

    def warning(self, msg: str) -> None:
        clean = str(msg).replace("\n", " ").strip()[:240]
        if clean:
            log.warning("yt-dlp warn: %s", clean)

    def error(self, msg: str) -> None:
        pass


def _is_youtube_url(url: str) -> bool:
    host = (urlparse(url or "").hostname or "").lower()
    return any(k in host for k in ("youtube.com", "youtu.be"))


def _write_yt_cookies() -> Optional[str]:
    """نوشتن اتمیک فایل کوکی یوتیوب برای جلوگیری از خواندن فایل ناقص."""
    if not YT_COOKIES_B64:
        return None
    target = WORK_DIR / "cookies_yt.txt"
    if target.exists() and target.stat().st_size > 20:
        return str(target)
    tmp_path = WORK_DIR / f"cookies_yt_{uuid.uuid4().hex[:8]}.tmp"
    try:
        tmp_path.write_bytes(base64.b64decode(YT_COOKIES_B64))
        os.replace(tmp_path, target)
        return str(target)
    except Exception as exc:
        tmp_path.unlink(missing_ok=True)
        log.warning("Invalid YT_COOKIES_B64: %s", exc)
        return None


def _youtube_profiles(has_cookies: bool) -> List[Tuple[str, Dict[str, Any], bool]]:
    if has_cookies:
        return [
            ("yt_cookie_default", {}, True),
            (
                "yt_cookie_web_safari",
                {"extractor_args": {"youtube": {"player_client": ["web_safari"]}}},
                True,
            ),
            (
                "yt_cookie_tv",
                {"extractor_args": {"youtube": {"player_client": ["tv", "web"]}}},
                True,
            ),
            (
                "yt_nocookie_android_vr",
                {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
                False,
            ),
            (
                "yt_nocookie_ios",
                {"extractor_args": {"youtube": {"player_client": ["ios"]}}},
                False,
            ),
        ]
    return [
        ("yt_default", {}, False),
        (
            "yt_android_vr",
            {"extractor_args": {"youtube": {"player_client": ["android_vr"]}}},
            False,
        ),
        (
            "yt_ios_tv",
            {"extractor_args": {"youtube": {"player_client": ["ios", "tv"]}}},
            False,
        ),
    ]


def _generic_quality_format(quality: str) -> str:
    q = (quality or "1080").strip().lower()
    if q == "720":
        return (
            "bestvideo[height<=720][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720]+bestaudio/best[height<=720]/best"
        )
    return (
        "bestvideo[height<=1080][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
        "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/"
        "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best"
    )


def _clear_dir_contents(directory: Path) -> None:
    if not directory.exists():
        return
    for item in directory.iterdir():
        try:
            if item.is_file() or item.is_symlink():
                item.unlink(missing_ok=True)
            elif item.is_dir():
                shutil.rmtree(item, ignore_errors=True)
        except Exception:
            pass


def _download_video_sync(
    url: str,
    job_dir: Path,
    quality: str,
    format_selector: str,
    max_bytes: int,
    job_id: str,
    quality_label: str,
) -> Tuple[Optional[Path], int, int, int]:
    is_yt = _is_youtube_url(url)
    cookie_path = _write_yt_cookies() if is_yt else None
    profiles = (
        _youtube_profiles(bool(cookie_path))
        if is_yt
        else [("generic_default", {"http_headers": {"User-Agent": DEFAULT_BROWSER_UA}}, False)]
    )
    generic_fmt = _generic_quality_format(quality)
    custom_fmt = (format_selector or "").strip()
    out_tmpl = str(job_dir / "video.%(ext)s")
    expected_mp4 = job_dir / "video.mp4"

    try:
        for prof_idx, (prof_name, extra_opts, use_cookies) in enumerate(profiles):
            if jobs.is_cancelled(job_id):
                raise UploadCancelledError("CANCELLED_BY_USER")

            job_dir.mkdir(parents=True, exist_ok=True)
            _clear_dir_contents(job_dir)

            has_more_profiles = prof_idx < len(profiles) - 1
            last_upd = 0.0
            slow_since = 0.0

            def _progress_hook(d: Dict[str, Any]) -> None:
                nonlocal last_upd, slow_since
                if jobs.is_cancelled(job_id):
                    raise UploadCancelledError("CANCELLED_BY_USER")
                st = d.get("status")
                now = time.monotonic()
                if st == "downloading":
                    dl = int(d.get("downloaded_bytes") or 0)
                    tot = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
                    spd = float(d.get("speed") or 0.0)

                    # قطع فوری در اولین چانک هنگام عبور استریم از سقف مجاز (بدون تکرار روی پروفایل‌های بعدی)
                    if dl > max_bytes or (tot > 0 and tot > max_bytes):
                        raise _SizeExceededError(f"SIZE_EXCEEDED:{max(dl, tot)}")

                    # قطع فوری پروفایل تراتل‌شده زیر 150KB/s پس از ۸ ثانیه و سوییچ به پروفایل بعدی
                    if (
                        is_yt
                        and has_more_profiles
                        and spd > 0
                        and spd < THROTTLE_MIN_BPS
                        and (tot == 0 or (tot - dl) > 3 * 1024 * 1024)
                    ):
                        if slow_since == 0.0:
                            slow_since = now
                        elif now - slow_since >= 8.0:
                            raise _ThrottledDownloadError(f"THROTTLED:{int(spd / 1024)}KB/s")
                    elif spd >= THROTTLE_MIN_BPS:
                        slow_since = 0.0

                    if now - last_upd < 0.3:
                        return
                    last_upd = now
                    pct = (dl / tot * 90.0) if tot > 0 else 35.0
                    jobs.update(
                        job_id,
                        stage="downloading",
                        percent=max(5.0, min(90.0, pct)),
                        downloaded_bytes=dl,
                        total_bytes=tot,
                        speed_bps=spd,
                        quality_label=quality_label,
                    )
                elif st == "finished":
                    slow_since = 0.0
                    jobs.update(
                        job_id,
                        stage="merging",
                        percent=93.0,
                        speed_bps=0.0,
                        quality_label=quality_label,
                    )

            def _pp_hook(d: Dict[str, Any]) -> None:
                if jobs.is_cancelled(job_id):
                    raise UploadCancelledError("CANCELLED_BY_USER")
                if d.get("status") == "started":
                    jobs.update(job_id, stage="merging", percent=96.0, speed_bps=0.0)

            active_fmt = (
                f"{custom_fmt}/{generic_fmt}"
                if (prof_idx == 0 and custom_fmt)
                else generic_fmt
            )

            opts: Dict[str, Any] = {
                "quiet": True,
                "no_warnings": False,
                "logger": _YtLogger(),
                "skip_download": False,
                "cachedir": str(YTDLP_CACHE_DIR),
                "noplaylist": True,
                "format": active_fmt,
                "merge_output_format": "mp4",
                "outtmpl": out_tmpl,
                "socket_timeout": 25,
                "retries": 3,
                "fragment_retries": 3,
                "extractor_retries": 2,
                "geo_bypass": True,
                "source_address": "0.0.0.0",
                "http_chunk_size": 10 * 1024 * 1024,
                "concurrent_fragment_downloads": 4,
                "throttledratelimit": 100 * 1024,
                "progress_hooks": [_progress_hook],
                "postprocessor_hooks": [_pp_hook],
            }
            if is_yt:
                opts["js_runtimes"] = {"deno": {}, "node": {}}
                opts["remote_components"] = ["ejs:github"]

            opts.update(extra_opts)
            if use_cookies and cookie_path:
                opts["cookiefile"] = cookie_path
            if EXTRACTOR_PROXY:
                opts["proxy"] = EXTRACTOR_PROXY

            try:
                with yt_dlp.YoutubeDL(opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    if not info:
                        continue
                    target: Optional[Path] = None
                    if expected_mp4.exists() and expected_mp4.stat().st_size > 2048:
                        target = expected_mp4
                    else:
                        fn = Path(ydl.prepare_filename(info))
                        if fn.exists() and fn.stat().st_size > 2048:
                            target = fn
                        elif fn.with_suffix(".mp4").exists():
                            target = fn.with_suffix(".mp4")

                    if target and target.exists():
                        if target.stat().st_size > max_bytes:
                            raise _SizeExceededError(f"FINAL_SIZE:{target.stat().st_size}")
                        w = int(info.get("width") or 0)
                        h = int(info.get("height") or 0)
                        dur = int(float(info.get("duration") or 0))
                        log.info(
                            "yt-dlp downloaded [%s] via %s (%.1fMB)",
                            quality_label,
                            prof_name,
                            target.stat().st_size / (1024 * 1024),
                        )
                        return target, w, h, dur
            except (UploadCancelledError, _SizeExceededError):
                _clear_dir_contents(job_dir)
                raise
            except _ThrottledDownloadError as th:
                _clear_dir_contents(job_dir)
                log.warning(
                    "yt-dlp slow profile aborted [%s] (%s); switching to next profile...",
                    prof_name,
                    th,
                )
                continue
            except Exception as exc:
                _clear_dir_contents(job_dir)
                log.warning(
                    "yt-dlp download failed [%s]: %s",
                    prof_name,
                    str(exc).replace("\n", " ")[:240],
                )
                continue

        return None, 0, 0, 0
    finally:
        # اگر جاب در حین اجرا لغو یا تایم‌اوت شده باشد، هنگام خروج واقعی ترد کل پوشه موقت پاک می‌شود
        if jobs.is_cancelled(job_id):
            shutil.rmtree(job_dir, ignore_errors=True)


# =========================================================
# ۴. استخراج متادیتای دقیق ویدیو (ffprobe) و ساخت کاور سبک (ffmpeg) با قابلیت لغو
# =========================================================

async def _run_cancellable_subprocess(
    cmd: List[str], job_id: str, timeout_sec: float = 18.0, capture_stdout: bool = False
) -> Tuple[int, bytes]:
    """اجرای ایمن subprocess با یک تسک واحد communicate (رفع کرش Python 3.11 روی تایم‌اوت‌های تکراری)."""
    if jobs.is_cancelled(job_id):
        raise UploadCancelledError("CANCELLED_BY_USER")

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE if capture_stdout else asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    comm_task = asyncio.create_task(proc.communicate())
    deadline = time.monotonic() + timeout_sec

    async def _kill_and_drain() -> None:
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        done_kill, _ = await asyncio.wait({comm_task}, timeout=2.0)
        if not done_kill:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await asyncio.wait({comm_task}, timeout=2.0)
        if not comm_task.done():
            comm_task.cancel()
            try:
                await comm_task
            except BaseException:
                pass
        else:
            try:
                comm_task.result()
            except BaseException:
                pass

    try:
        while not comm_task.done():
            if jobs.is_cancelled(job_id):
                await _kill_and_drain()
                raise UploadCancelledError("CANCELLED_BY_USER")

            rem = deadline - time.monotonic()
            if rem <= 0:
                await _kill_and_drain()
                return -1, b""

            done, _ = await asyncio.wait({comm_task}, timeout=min(0.5, rem))
            if done:
                break

        out_bytes, _ = comm_task.result()
        return int(proc.returncode or 0), out_bytes or b""
    except UploadCancelledError:
        raise
    except Exception:
        await _kill_and_drain()
        return -1, b""


async def _probe_video_meta(video_path: Path, job_id: str) -> Tuple[int, int, int]:
    """خواندن عرض، ارتفاع و مدت‌زمان دقیق فایل نهایی جهت پخش بدون نقص در تلگرام."""
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=width,height:format=duration",
        "-of",
        "json",
        str(video_path),
    ]
    rc, out_bytes = await _run_cancellable_subprocess(
        cmd, job_id=job_id, timeout_sec=15.0, capture_stdout=True
    )
    if rc == 0 and out_bytes:
        try:
            parsed = json.loads(out_bytes.decode("utf-8", "ignore"))
            streams = parsed.get("streams") or []
            s0 = streams[0] if streams and isinstance(streams[0], dict) else {}
            fmt = parsed.get("format") or {}
            w = int(s0.get("width") or 0)
            h = int(s0.get("height") or 0)
            dur = int(float(fmt.get("duration") or 0))
            return w, h, dur
        except Exception:
            pass
    return 0, 0, 0


async def _make_thumbnail(
    video_path: Path, thumb_path: Path, job_id: str, duration_sec: int = 0
) -> Optional[Path]:
    seek_sec = "2" if (duration_sec == 0 or duration_sec >= 4) else "0"
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-ss",
        seek_sec,
        "-i",
        str(video_path),
        "-vframes",
        "1",
        "-vf",
        "scale=320:-2",
        "-q:v",
        "5",
        str(thumb_path),
    ]
    rc, _ = await _run_cancellable_subprocess(cmd, job_id=job_id, timeout_sec=18.0)
    if rc == 0 and thumb_path.exists() and thumb_path.stat().st_size > 512:
        return thumb_path
    return None


# =========================================================
# ۵. آپلود فوق‌سریع و درخواستی با Telethon + cryptg (با Disconnect آنی)
# =========================================================

async def _resolve_bridge_entity(client: TelegramClient, channel_id: int) -> Any:
    """یافتن مطمئن کانال خصوصی پل حتی در اولین اجرای کانتینر جدید."""
    try:
        return await client.get_input_entity(channel_id)
    except Exception:
        pass

    s = str(channel_id)
    raw_id = int(s[4:]) if s.startswith("-100") else abs(int(channel_id))

    try:
        return await client.get_entity(PeerChannel(raw_id))
    except Exception:
        pass

    try:
        res = await client(GetChannelsRequest([InputChannel(raw_id, 0)]))
        if getattr(res, "chats", None):
            ch = res.chats[0]
            return InputPeerChannel(ch.id, ch.access_hash)
    except Exception as exc:
        log.warning("GetChannelsRequest fallback failed for %s: %s", channel_id, exc)

    return InputPeerChannel(raw_id, 0)


async def _upload_via_telethon(
    video_path: Path,
    thumb_path: Optional[Path],
    channel_id: int,
    width: int,
    height: int,
    duration: int,
    quality_label: str,
    job_id: str,
) -> Tuple[int, int]:
    """
    اتصال درخواستی به MTProto با receive_updates=False (بدون تداخل با Webhook و بدون مانع برای Serverless Sleep)،
    پشتیبانی از StringSession ثابت جهت جلوگیری از FloodWait در ری‌استارت‌ها،
    آپلود فایل تا ۳۵۰ مگابایت با گزارش پیشرفت زنده و قطع اتصال فوری در بلوک finally.
    """
    if not (TG_API_ID and TG_API_HASH and (BOT_TOKEN or MTPROTO_STRING_SESSION)):
        raise RuntimeError("متغیرهای TG_API_ID، TG_API_HASH یا BOT_TOKEN روی سرویس کمکی تنظیم نشده‌اند.")

    file_size = video_path.stat().st_size
    jobs.update(
        job_id,
        stage="uploading",
        percent=1.0,
        downloaded_bytes=0,
        total_bytes=file_size,
        speed_bps=0.0,
        quality_label=quality_label,
    )

    session_arg: Any = StringSession(MTPROTO_STRING_SESSION) if MTPROTO_STRING_SESSION else SESSION_PREFIX
    client = TelegramClient(
        session_arg,
        TG_API_ID,
        TG_API_HASH,
        receive_updates=False,
        connection_retries=3,
        retry_delay=2,
    )

    start_t = time.monotonic()
    last_upd = 0.0

    def _progress_cb(sent: int, total: int) -> None:
        nonlocal last_upd
        if jobs.is_cancelled(job_id):
            raise UploadCancelledError("CANCELLED_BY_USER")
        now = time.monotonic()
        if now - last_upd >= 0.35 or sent >= total:
            elapsed = max(0.05, now - start_t)
            pct = (sent / total * 100.0) if total > 0 else 50.0
            jobs.update(
                job_id,
                stage="uploading",
                percent=min(99.0, pct),
                downloaded_bytes=sent,
                total_bytes=total,
                speed_bps=sent / elapsed,
                quality_label=quality_label,
            )
            last_upd = now

    try:
        await client.connect()
        if not await client.is_user_authorized():
            if not BOT_TOKEN:
                raise RuntimeError("MTPROTO_STRING_SESSION نامعتبر است و BOT_TOKEN نیز تنظیم نشده است.")
            await client.sign_in(bot_token=BOT_TOKEN)

        entity = await _resolve_bridge_entity(client, channel_id)
        attrs = [
            DocumentAttributeVideo(
                duration=max(0, int(duration or 0)),
                w=max(0, int(width or 0)),
                h=max(0, int(height or 0)),
                supports_streaming=True,
            )
        ]

        size_mb = round(file_size / (1024 * 1024), 1)
        sent_msg = await client.send_file(
            entity=entity,
            file=str(video_path),
            caption=f"mtproto:{quality_label}:{size_mb}MB",
            thumb=str(thumb_path) if (thumb_path and thumb_path.exists()) else None,
            supports_streaming=True,
            attributes=attrs,
            part_size_kb=512,
            progress_callback=_progress_cb,
        )
        msg_id = int(getattr(sent_msg, "id", 0) or 0)
        if not msg_id:
            raise RuntimeError("آپلود به کانال پل شناسه پیام معتبر برنگرداند.")
        return msg_id, file_size
    finally:
        # قطع اتصال فوری برای اینکه کانتینر روی پلن رایگان Railway به خواب (Sleep) برود
        try:
            await client.disconnect()
        except Exception:
            pass


# =========================================================
# ۶. API سرویس FastAPI
# =========================================================

class UploadRequest(BaseModel):
    url: str
    quality: str = "1080"
    format_selector: str = ""
    max_mb: int = 250
    bridge_channel_id: int
    width: int = 0
    height: int = 0
    duration: int = 0
    job_id: str = ""
    quality_label: str = "1080p"


def _verify_secret(secret_header: Optional[str]) -> None:
    if not UPLOADER_SECRET:
        raise HTTPException(status_code=503, detail="MTPROTO_UPLOADER_SECRET is not configured")
    if not secret_header or not hmac.compare_digest(secret_header.strip(), UPLOADER_SECRET):
        raise HTTPException(status_code=401, detail="Invalid X-Uploader-Secret")


def _cleanup_stale_job_dirs() -> None:
    if not WORK_DIR.exists():
        return
    for item in WORK_DIR.glob("job_*"):
        if item.is_dir():
            shutil.rmtree(item, ignore_errors=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    YTDLP_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    _cleanup_stale_job_dirs()
    log.info(
        "Octa-BigSize-Uploader started (max=%dMB | timeout=%ds | string_session=%s)",
        HARD_MAX_MB,
        int(UPLOAD_HARD_TIMEOUT_SEC),
        bool(MTPROTO_STRING_SESSION),
    )
    yield


app = FastAPI(title="Octa-BigSize-Uploader", lifespan=lifespan)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "octa-mtproto-uploader",
        "uptime_sec": int(time.time() - START_TIME),
        "ready": bool(TG_API_ID and TG_API_HASH and (BOT_TOKEN or MTPROTO_STRING_SESSION) and UPLOADER_SECRET),
    }


@app.get("/api/job/{job_id}")
async def get_job_status(
    job_id: str,
    x_uploader_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_secret(x_uploader_secret)
    j = jobs.get(job_id)
    if not j:
        return {"ok": False, "found": False}
    return {"ok": True, "found": True, "job": j.to_dict()}


@app.post("/api/job/{job_id}/cancel")
async def cancel_job(
    job_id: str,
    x_uploader_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_secret(x_uploader_secret)
    jobs.cancel(job_id)
    return {"ok": True, "cancelled": True, "job_id": job_id}


async def _acquire_semaphore_cancellable(jid: str) -> None:
    """دریافت قفل تک‌کاره با قابلیت لغو فوری در صف انتظار."""
    while True:
        if jobs.is_cancelled(jid):
            raise UploadCancelledError("CANCELLED_BY_USER")
        try:
            await asyncio.wait_for(_upload_semaphore.acquire(), timeout=0.5)
            return
        except asyncio.TimeoutError:
            continue


async def _run_upload_pipeline(
    req: UploadRequest,
    jid: str,
    q_label: str,
    eff_max_mb: int,
    max_bytes: int,
    job_dir: Path,
) -> Dict[str, Any]:
    await _acquire_semaphore_cancellable(jid)
    try:
        if jobs.is_cancelled(jid):
            raise UploadCancelledError("CANCELLED_BY_USER")

        # ۱) دانلود و ادغام مستقیم (ضد-تراتلینگ + کش دیسک Deno + تشخیص فوری سقف حجم)
        video_path, dl_w, dl_h, dl_dur = await asyncio.to_thread(
            _download_video_sync,
            req.url,
            job_dir,
            req.quality,
            req.format_selector,
            max_bytes,
            jid,
            q_label,
        )

        if not video_path or not video_path.exists():
            jobs.finish(jid, "error")
            return {"ok": False, "error": "دانلود ویدیو روی سرویس کمکی ناموفق بود."}

        actual_size = video_path.stat().st_size
        if actual_size > max_bytes:
            jobs.finish(jid, "error")
            return {
                "ok": False,
                "error": f"حجم فایل نهایی ({round(actual_size / (1024 * 1024))} MB) بیش از سقف مجاز ({eff_max_mb} MB) است.",
            }

        if jobs.is_cancelled(jid):
            raise UploadCancelledError("CANCELLED_BY_USER")

        # ۲) استخراج ابعاد/مدت دقیق و ساخت کاور سبک
        p_w, p_h, p_dur = await _probe_video_meta(video_path, jid)
        final_w = p_w or dl_w or req.width
        final_h = p_h or dl_h or req.height
        final_dur = p_dur or dl_dur or req.duration
        thumb_path = await _make_thumbnail(video_path, job_dir / "thumb.jpg", jid, duration_sec=final_dur)

        # ۳) آپلود درخواستی به کانال پل با Telethon و قطع اتصال فوری
        msg_id, uploaded_bytes = await _upload_via_telethon(
            video_path=video_path,
            thumb_path=thumb_path,
            channel_id=int(req.bridge_channel_id),
            width=final_w,
            height=final_h,
            duration=final_dur,
            quality_label=q_label,
            job_id=jid,
        )

        jobs.finish(jid, "done")
        short_side = min(final_w, final_h) if (final_w > 0 and final_h > 0) else final_h
        q_height = 1080 if "1080" in req.quality else (720 if "720" in req.quality else short_side)
        log.info(
            "MTProto uploaded job=%s | %s | %.1fMB | msg_id=%d",
            jid,
            q_label,
            uploaded_bytes / (1024 * 1024),
            msg_id,
        )
        return {
            "ok": True,
            "channel_id": int(req.bridge_channel_id),
            "message_id": msg_id,
            "size_bytes": uploaded_bytes,
            "quality_height": q_height,
        }
    finally:
        # آزادسازی قفل و پاک‌سازی پوشه پس از خروج واقعی مراحل پایپ‌لاین
        _upload_semaphore.release()
        shutil.rmtree(job_dir, ignore_errors=True)


@app.post("/api/upload")
async def handle_upload(
    req: UploadRequest,
    x_uploader_secret: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    _verify_secret(x_uploader_secret)

    jid = (req.job_id or "").strip() or uuid.uuid4().hex[:12]
    q_label = (req.quality_label or f"{req.quality}p").strip()
    jobs.create(jid, quality_label=q_label)

    eff_max_mb = max(50, min(int(req.max_mb or 250), HARD_MAX_MB))
    max_bytes = eff_max_mb * 1024 * 1024
    job_dir = WORK_DIR / f"job_{jid}_{uuid.uuid4().hex[:6]}"
    job_dir.mkdir(parents=True, exist_ok=True)

    pipe_task = asyncio.create_task(
        _run_upload_pipeline(req, jid, q_label, eff_max_mb, max_bytes, job_dir)
    )

    try:
        done, _ = await asyncio.wait({pipe_task}, timeout=UPLOAD_HARD_TIMEOUT_SEC)
        if not done:
            # ابتدا سیگنال لغو را می‌فرستیم تا ترد yt-dlp یا آپلود Telethon تمیز خارج شود
            jobs.cancel(jid)
            log.warning(
                "MTProto hard timeout (%ds) reached for job=%s; waiting up to 6s for clean unwind...",
                int(UPLOAD_HARD_TIMEOUT_SEC),
                jid,
            )
            done_grace, _ = await asyncio.wait({pipe_task}, timeout=6.0)
            if not done_grace:
                pipe_task.cancel()
                pipe_task.add_done_callback(lambda t: t.exception() if not t.cancelled() and t.exception() else None)
            else:
                try:
                    pipe_task.result()
                except BaseException:
                    pass
            return {
                "ok": False,
                "error": "زمان دانلود یا آپلود این فایل سنگین بیش از سقف مجاز شد؛ لطفاً کیفیت 720p را امتحان کنید.",
            }

        return pipe_task.result()
    except UploadCancelledError:
        jobs.cancel(jid)
        return {"ok": False, "cancelled": True, "error": "عملیات توسط کاربر لغو شد."}
    except _SizeExceededError:
        jobs.finish(jid, "error")
        return {
            "ok": False,
            "error": f"حجم این ویدیو بیش از سقف مجاز ({eff_max_mb} MB) است.",
        }
    except FloodWaitError as fw:
        jobs.finish(jid, "error")
        wait_s = int(getattr(fw, "seconds", 60) or 60)
        log.warning("Telegram FloodWait (%ds) on job=%s", wait_s, jid)
        return {
            "ok": False,
            "error": f"محدودیت موقت تلگرام روی آپلود فایل سنگین فعال شده است؛ لطفاً {wait_s} ثانیه دیگر تلاش کنید.",
        }
    except Exception as exc:
        jobs.finish(jid, "error")
        log.exception("MTProto upload error for job=%s: %s", jid, exc)
        return {"ok": False, "error": f"خطا در آپلود فایل سنگین: {str(exc)[:180]}"}


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
