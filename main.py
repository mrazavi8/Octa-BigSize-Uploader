"""
میکروسرویس کمکی Octa-MTProto-Uploader (FastAPI + yt-dlp + Telethon/cryptg):
- مخصوص دانلود و آپلود ویدیوهای 720p و 1080p بالای ۵۰ مگابایت (تا سقف ۳۵۰ مگابایت) به کانال پل
- اتصال درخواستی (On-Demand) به تلگرام + قطع اتصال فوری پس از آپلود جهت فعال ماندن Auto-Sleep در Railway
- پشتیبانی از پیشرفت زنده (/api/job/{job_id}) و لغو آنی (/api/job/{job_id}/cancel) در تمام مراحل
- استفاده از قفل تک‌پردازشی (Semaphore=1) و پاکسازی قطعی /tmp جهت حفاظت از دیسک ۱ گیگابایتی و رم ۵۱۲ مگابایتی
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

import uvicorn
import yt_dlp
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel
from telethon import TelegramClient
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

UPLOADER_SECRET: str = (
    os.getenv("MTPROTO_UPLOADER_SECRET", "").strip()
    or os.getenv("UPLOADER_SECRET", "").strip()
)
TG_API_ID: int = int((os.getenv("TG_API_ID", "0").strip() or "0"))
TG_API_HASH: str = os.getenv("TG_API_HASH", "").strip()
# می‌توانید از همان DOWNLOADER_BOT_TOKEN یا یک توکن ربات کمکی مجزا استفاده کنید
BOT_TOKEN: str = (
    os.getenv("MTPROTO_BOT_TOKEN", "").strip()
    or os.getenv("DOWNLOADER_BOT_TOKEN", "").strip()
)
YT_COOKIES_B64: str = os.getenv("YT_COOKIES_B64", "").strip()
EXTRACTOR_PROXY: str = os.getenv("EXTRACTOR_PROXY", "").strip()

WORK_DIR = Path(os.getenv("TEMP_MEDIA_DIR", "/tmp/octa_mtproto"))
WORK_DIR.mkdir(parents=True, exist_ok=True)
SESSION_PREFIX = str(WORK_DIR / "mtproto_bot_session")
HARD_MAX_MB = 350

START_TIME = time.time()
_upload_semaphore = asyncio.Semaphore(1)


# =========================================================
# ۲. مدیریت Jobهای زنده و استثنای لغو عملیات
# =========================================================

class UploadCancelledError(Exception):
    """پرتاب می‌شود زمانی که دستور لغو از سمت Octa-Downloader برسد."""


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
# ۳. دانلود مستقیم ویدیو با yt-dlp (Deno/EJS + اولویت 30fps + لغو آنی)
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


def _write_yt_cookies() -> Optional[str]:
    if not YT_COOKIES_B64:
        return None
    target = WORK_DIR / "cookies_yt.txt"
    if target.exists() and target.stat().st_size > 20:
        return str(target)
    try:
        target.write_bytes(base64.b64decode(YT_COOKIES_B64))
        return str(target)
    except Exception as exc:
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


def _build_format_selector(quality: str, format_selector: str) -> str:
    if format_selector and format_selector.strip():
        return format_selector.strip()
    q = (quality or "1080").strip().lower()
    if q == "720":
        return (
            "bestvideo[height<=720][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
            "bestvideo[height<=720]+bestaudio/best[height<=720]"
        )
    return (
        "bestvideo[height<=1080][fps<=32][ext=mp4]+bestaudio[ext=m4a]/"
        "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/"
        "bestvideo[height<=1080]+bestaudio/best[height<=1080]"
    )


def _download_video_sync(
    url: str,
    job_dir: Path,
    quality: str,
    format_selector: str,
    max_bytes: int,
    job_id: str,
    quality_label: str,
) -> Tuple[Optional[Path], int, int, int]:
    cookie_path = _write_yt_cookies()
    profiles = _youtube_profiles(bool(cookie_path))
    fmt = _build_format_selector(quality, format_selector)
    out_tmpl = str(job_dir / "video.%(ext)s")
    expected_mp4 = job_dir / "video.mp4"
    last_upd = 0.0

    def _progress_hook(d: Dict[str, Any]) -> None:
        nonlocal last_upd
        if jobs.is_cancelled(job_id):
            raise UploadCancelledError("CANCELLED_BY_USER")
        st = d.get("status")
        now = time.monotonic()
        if st == "downloading":
            if now - last_upd < 0.3:
                return
            last_upd = now
            dl = int(d.get("downloaded_bytes") or 0)
            tot = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            spd = float(d.get("speed") or 0.0)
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

    for prof_name, extra_opts, use_cookies in profiles:
        if jobs.is_cancelled(job_id):
            raise UploadCancelledError("CANCELLED_BY_USER")

        opts: Dict[str, Any] = {
            "quiet": True,
            "no_warnings": False,
            "logger": _YtLogger(),
            "skip_download": False,
            "cachedir": False,
            "noplaylist": True,
            "format": fmt,
            "merge_output_format": "mp4",
            "outtmpl": out_tmpl,
            "max_filesize": max_bytes,
            "socket_timeout": 20,
            "retries": 2,
            "extractor_retries": 2,
            "geo_bypass": True,
            "js_runtimes": {"deno": {}, "node": {}},
            "remote_components": ["ejs:github"],
            "progress_hooks": [_progress_hook],
            "postprocessor_hooks": [_pp_hook],
        }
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
                    w = int(info.get("width") or 0)
                    h = int(info.get("height") or 0)
                    dur = int(float(info.get("duration") or 0))
                    return target, w, h, dur
        except UploadCancelledError:
            raise
        except Exception as exc:
            log.warning(
                "yt-dlp download failed [%s]: %s",
                prof_name,
                str(exc).replace("\n", " ")[:240],
            )
            continue

    return None, 0, 0, 0


# =========================================================
# ۴. استخراج متادیتای دقیق ویدیو (ffprobe) و ساخت کاور سبک (ffmpeg)
# =========================================================

async def _probe_video_meta(video_path: Path) -> Tuple[int, int, int]:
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
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        out_bytes, _ = await asyncio.wait_for(proc.communicate(), timeout=15.0)
        if proc.returncode == 0 and out_bytes:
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


async def _make_thumbnail(video_path: Path, thumb_path: Path) -> Optional[Path]:
    cmd = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-ss",
        "2",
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
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await asyncio.wait_for(proc.communicate(), timeout=15.0)
        if proc.returncode == 0 and thumb_path.exists() and thumb_path.stat().st_size > 512:
            return thumb_path
    except Exception:
        pass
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
    اتصال درخواستی به MTProto با receive_updates=False (بدون تداخل با Webhook و بدون مانع برای Sleep)،
    آپلود فایل تا ۳۵۰ مگابایت با گزارش پیشرفت زنده و قطع اتصال فوری در بلوک finally.
    """
    if not (TG_API_ID and TG_API_HASH and BOT_TOKEN):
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

    client = TelegramClient(
        SESSION_PREFIX,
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


@asynccontextmanager
async def lifespan(app: FastAPI):
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    log.info("Octa-MTProto-Uploader started (max=%dMB)", HARD_MAX_MB)
    yield


app = FastAPI(title="Octa-MTProto-Uploader", lifespan=lifespan)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "octa-mtproto-uploader",
        "uptime_sec": int(time.time() - START_TIME),
        "ready": bool(TG_API_ID and TG_API_HASH and BOT_TOKEN and UPLOADER_SECRET),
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

    try:
        async with _upload_semaphore:
            if jobs.is_cancelled(jid):
                raise UploadCancelledError("CANCELLED_BY_USER")

            # ۱) دانلود و ادغام مستقیم از یوتیوب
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
            p_w, p_h, p_dur = await _probe_video_meta(video_path)
            final_w = p_w or dl_w or req.width
            final_h = p_h or dl_h or req.height
            final_dur = p_dur or dl_dur or req.duration
            thumb_path = await _make_thumbnail(video_path, job_dir / "thumb.jpg")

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
            q_height = 1080 if "1080" in req.quality else (720 if "720" in req.quality else final_h)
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

    except UploadCancelledError:
        jobs.cancel(jid)
        return {"ok": False, "cancelled": True, "error": "عملیات توسط کاربر لغو شد."}
    except Exception as exc:
        jobs.finish(jid, "error")
        log.exception("MTProto upload error for job=%s: %s", jid, exc)
        return {"ok": False, "error": f"خطا در آپلود فایل سنگین: {str(exc)[:180]}"}
    finally:
        # پاکسازی فوری کل پوشه موقت برای خالی ماندن دیسک ۱ گیگابایتی Railway
        shutil.rmtree(job_dir, ignore_errors=True)


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8080"))
    uvicorn.run("main:app", host="0.0.0.0", port=port)
