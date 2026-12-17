import asyncio
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field

from app.recorder import (
    DEFAULT_DURATION_MINUTES,
    DEFAULT_GUEST_NAME,
    MAX_CODESPACE_RUNTIME_MINUTES,
    RECORDINGS_ROOT,
    SkyroomRecorderManager,
)
from app.telegram_bot import (
    TelegramBotController,
    clear_stop_flag,
    trigger_server_poweroff,
)
from app.telegram_uploader import (
    get_pending_uploads_count,
    send_file_manual_async,
    send_telegram_notification,
    wait_all_uploads,
)

SERVER_STARTED_AT = datetime.now()
SERVER_DEADLINE_AT = SERVER_STARTED_AT + timedelta(minutes=MAX_CODESPACE_RUNTIME_MINUTES)

manager = SkyroomRecorderManager()
_shutdown_lock = asyncio.Lock()
_shutdown_completed = False
_watchdog_task: Optional[asyncio.Task] = None


def get_runtime_info() -> dict:
    now = datetime.now()
    remaining_sec = max(0, int((SERVER_DEADLINE_AT - now).total_seconds()))
    return {
        "started_at": SERVER_STARTED_AT.isoformat(),
        "deadline_at": SERVER_DEADLINE_AT.isoformat(),
        "max_runtime_minutes": MAX_CODESPACE_RUNTIME_MINUTES,
        "remaining_seconds": remaining_sec,
    }


async def execute_graceful_shutdown(reason: str, poweroff: bool = True) -> dict:
    """توقف امن همه ضبط‌ها، صبر تا پایان کامل آپلودها، اطلاع در تلگرام و خاموش کردن Codespace."""
    global _shutdown_completed
    async with _shutdown_lock:
        if _shutdown_completed:
            return {"ok": True, "already_shutting_down": True}

        await asyncio.to_thread(
            send_telegram_notification,
            f"🛑 {reason}\n"
            "⏳ در حال توقف ضبط‌های فعال و ارسال کامل ویدیو (لینک آروان) و ویس به تلگرام...",
        )
        stopped = await manager.stop_all_sessions(reason=reason)
        uploaded = await asyncio.to_thread(wait_all_uploads)
        _shutdown_completed = True

        await asyncio.to_thread(
            send_telegram_notification,
            "✅ همه ویدیوها (لینک آروان) و ویس‌های در حال ضبط با موفقیت ارسال شدند.\n"
            + ("🔌 Codespace اکنون به‌صورت خودکار خاموش می‌شود." if poweroff else ""),
        )
        if poweroff:
            asyncio.get_running_loop().call_later(2.0, trigger_server_poweroff)

        return {
            "ok": True,
            "stopped_sessions": stopped,
            "completed_uploads": uploaded,
        }


async def _on_session_timer_finished(session_id: str, meta: dict) -> None:
    """وقتی تایمر تنظیم‌شده در لندینگ پیج تمام شود و جلسه فعال دیگری نباشد، فایل‌ها ارسال و Codespace خاموش می‌شود."""
    title = meta.get("title") or session_id
    dur = meta.get("duration_minutes") or DEFAULT_DURATION_MINUTES
    await execute_graceful_shutdown(
        reason=f"⏰ زمان ضبط کلاس «{title}» ({dur} دقیقه) به پایان رسید.",
        poweroff=True,
    )


async def _runtime_watchdog() -> None:
    """سقف سخت روشن ماندن Codespace (پیش‌فرض ۲ ساعت و نیم = ۱۵۰ دقیقه)."""
    warned_5m = False
    while True:
        try:
            rem = (SERVER_DEADLINE_AT - datetime.now()).total_seconds()
            if rem <= 0:
                await execute_graceful_shutdown(
                    reason=f"⏰ حداکثر زمان روشن ماندن Codespace ({MAX_CODESPACE_RUNTIME_MINUTES} دقیقه) به پایان رسید.",
                    poweroff=True,
                )
                return
            if not warned_5m and rem <= 300:
                warned_5m = True
                if manager.runtimes:
                    await asyncio.to_thread(
                        send_telegram_notification,
                        "⚠️ ۵ دقیقه تا پایان سقف ۲ ساعت و نیم Codespace باقی مانده است؛ "
                        "پس از آن ضبط به‌صورت خودکار متوقف، ارسال و سرور خاموش می‌شود.",
                    )
            await asyncio.sleep(min(20.0, max(1.0, rem)))
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(15.0)


manager.on_timer_finished = _on_session_timer_finished
telegram_bot = TelegramBotController(
    manager,
    shutdown_cb=lambda reason: execute_graceful_shutdown(reason=reason, poweroff=True),
    runtime_info_cb=get_runtime_info,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _watchdog_task
    clear_stop_flag()
    # بازیابی و آپلود خودکار فایل‌های نیمه‌کاره پس از کرش یا خاموشی ناگهانی
    asyncio.create_task(manager.recover_unfinished_recordings())
    telegram_bot.start()
    _watchdog_task = asyncio.create_task(_runtime_watchdog())
    try:
        yield
    finally:
        if _watchdog_task:
            _watchdog_task.cancel()
            try:
                await _watchdog_task
            except (asyncio.CancelledError, Exception):
                pass
        await telegram_bot.stop()
        # هنگام دریافت SIGTERM (مثلاً خاموش شدن ناگهانی Codespace): ذخیره و ارسال فوری قبل از خروج
        if not _shutdown_completed:
            has_active = bool(manager.runtimes) or get_pending_uploads_count() > 0
            if has_active:
                await asyncio.to_thread(
                    send_telegram_notification,
                    "⚠️ سیگنال خاموشی Codespace دریافت شد! در حال ذخیره و ارسال فوری فایل ضبط‌شده به تلگرام...",
                )
            await manager.stop_all_sessions(reason="خاموش شدن Codespace")
            await asyncio.to_thread(wait_all_uploads)
            if has_active:
                await asyncio.to_thread(
                    send_telegram_notification,
                    "✅ فایل در حال ضبط قبل از خاموشی Codespace با موفقیت ارسال شد.",
                )


app = FastAPI(title="Skyroom Auto Recorder", lifespan=lifespan)
security = HTTPBasic(auto_error=False)

PANEL_PASSWORD = os.getenv("PANEL_PASSWORD", "").strip()
STATIC_DIR = Path(__file__).parent / "static"


def verify_auth(credentials: HTTPBasicCredentials = Depends(security)) -> None:
    if not PANEL_PASSWORD:
        return
    if not credentials or not secrets.compare_digest(credentials.password, PANEL_PASSWORD):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="نیاز به ورود رمز عبور پنل",
            headers={"WWW-Authenticate": "Basic"},
        )


class StartRequest(BaseModel):
    url: str = Field(..., min_length=5)
    title: str = Field(default="")
    guest_name: str = Field(default=DEFAULT_GUEST_NAME)
    duration_minutes: Optional[int] = Field(default=None, ge=1, le=240)
    segment_minutes: int = Field(default=0, ge=0, le=240)
    auto_shutdown: bool = Field(default=True)
    hide_chat: bool = Field(default=True)


@app.get("/health")
async def health():
    return {
        "ok": True,
        "active_sessions": len(manager.runtimes),
        "pending_uploads": get_pending_uploads_count(),
        "runtime": get_runtime_info(),
    }


@app.get("/", response_class=HTMLResponse, dependencies=[Depends(verify_auth)])
async def index():
    html_file = STATIC_DIR / "index.html"
    return HTMLResponse(html_file.read_text(encoding="utf-8"))


@app.get("/api/sessions", dependencies=[Depends(verify_auth)])
async def list_sessions():
    return {
        "sessions": manager.get_sessions(),
        "pending_uploads": get_pending_uploads_count(),
        "runtime": get_runtime_info(),
    }


@app.post("/api/sessions/start", dependencies=[Depends(verify_auth)])
async def start_session(req: StartRequest):
    meta = await manager.start_session(
        url=req.url,
        title=req.title,
        guest_name=req.guest_name,
        segment_minutes=req.segment_minutes,
        duration_minutes=req.duration_minutes,
        auto_shutdown=req.auto_shutdown,
        hide_chat=req.hide_chat,
    )
    return {"session": meta}


@app.post("/api/sessions/{session_id}/stop", dependencies=[Depends(verify_auth)])
async def stop_session(session_id: str):
    try:
        meta = await manager.stop_session(session_id)
        return {"session": meta}
    except KeyError:
        raise HTTPException(status_code=404, detail="جلسه پیدا نشد")


@app.post("/api/flush", dependencies=[Depends(verify_auth)])
async def flush_and_upload_all():
    """همه ضبط‌های فعال را متوقف کرده و تا پایان کامل ارسال همه ویدیوها و ویس‌ها صبر می‌کند."""
    stopped = await manager.stop_all_sessions(reason="آماده‌سازی برای خاموشی سرور")
    uploaded = await asyncio.to_thread(wait_all_uploads)
    return {
        "ok": True,
        "stopped_sessions": stopped,
        "completed_uploads": uploaded,
        "pending_uploads": get_pending_uploads_count(),
    }


@app.post("/api/shutdown", dependencies=[Depends(verify_auth)])
async def graceful_shutdown():
    """همه ضبط‌های فعال را متوقف، همه فایل‌ها را ارسال و سپس سرور را خاموش می‌کند."""
    return await execute_graceful_shutdown(
        reason="دستور خاموشی از پنل وب",
        poweroff=True,
    )


@app.delete("/api/sessions/{session_id}", dependencies=[Depends(verify_auth)])
async def delete_session(session_id: str):
    await manager.delete_session(session_id)
    return {"ok": True}


@app.get("/api/sessions/{session_id}/preview", dependencies=[Depends(verify_auth)])
async def get_preview(session_id: str):
    preview_path = RECORDINGS_ROOT / session_id / "preview.jpg"
    if not preview_path.exists():
        raise HTTPException(status_code=404, detail="پیش‌نمایش موجود نیست")
    return FileResponse(preview_path, media_type="image/jpeg")


@app.get("/api/files/{session_id}/{filename}", dependencies=[Depends(verify_auth)])
async def download_file(session_id: str, filename: str):
    safe_name = Path(filename).name
    file_path = RECORDINGS_ROOT / session_id / safe_name
    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(status_code=404, detail="فایل پیدا نشد")
    return FileResponse(
        path=file_path,
        filename=f"{session_id}_{safe_name}",
        media_type="application/octet-stream",
    )


@app.post("/api/files/{session_id}/{filename}/send-telegram", dependencies=[Depends(verify_auth)])
async def send_file_manual(session_id: str, filename: str):
    safe_name = Path(filename).name
    file_path = RECORDINGS_ROOT / session_id / safe_name
    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(status_code=404, detail="فایل پیدا نشد")
    meta = manager.sessions.get(session_id, {})
    title = meta.get("title") or session_id
    kind = "صوت" if file_path.suffix.lower() in (".mp3", ".m4a", ".ogg", ".wav") else "ویدیو"
    try:
        fut = send_file_manual_async(
            file_path=file_path,
            caption_prefix=f"{title} ({file_path.stem}) - {kind}",
            log_cb=lambda msg: print(f"[manual:{session_id}] {msg}", flush=True),
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if fut is None:
        return {"ok": True, "status": "already_uploading", "message": "این فایل همین الان در حال ارسال به تلگرام است."}
    return {"ok": True, "status": "queued", "message": "فایل در صف ارسال به تلگرام قرار گرفت."}
