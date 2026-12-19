import asyncio
import json
import os
import re
import shutil
import signal
import subprocess
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

from playwright.async_api import async_playwright

from app.telegram_uploader import (
    is_file_already_uploaded,
    send_telegram_notification,
    upload_part_async,
)

RECORDINGS_ROOT = Path(os.getenv("RECORDINGS_DIR", "/app/recordings"))
SESSIONS_META_FILE = RECORDINGS_ROOT / "sessions.json"

VIDEO_WIDTH = int(os.getenv("VIDEO_WIDTH", "1920"))
VIDEO_HEIGHT = int(os.getenv("VIDEO_HEIGHT", "1080"))
VIDEO_FPS = int(os.getenv("VIDEO_FPS", "12"))
BROWSER_ZOOM = float(os.getenv("BROWSER_ZOOM", "0.9"))
VIDEO_CRF = os.getenv("VIDEO_CRF", "22")
VIDEO_PRESET = os.getenv("VIDEO_PRESET", "ultrafast")
DEFAULT_SEGMENT_SECONDS = int(os.getenv("DEFAULT_SEGMENT_SECONDS", "0"))
DEFAULT_DURATION_MINUTES = int(os.getenv("DEFAULT_DURATION_MINUTES", "135"))
MAX_CODESPACE_RUNTIME_MINUTES = int(os.getenv("MAX_CODESPACE_RUNTIME_MINUTES", "150"))
DEFAULT_GUEST_NAME = os.getenv("DEFAULT_GUEST_NAME", "متین ضبط کلاس")

# حداقل زمان بدون تغییر حجم فایل MKV برای تشخیص فریز شدن FFmpeg (ثانیه)
FFMPEG_STALL_SECONDS = int(os.getenv("FFMPEG_STALL_SECONDS", "75"))
# حداکثر فاصله بین تلاش‌های اتصال مجدد (ثانیه)
MAX_RECONNECT_BACKOFF = int(os.getenv("MAX_RECONNECT_BACKOFF", "30"))


@dataclass
class ActiveRuntime:
    display_num: int
    sink_name: str
    sink_module_id: Optional[str] = None
    xvfb_proc: Optional[subprocess.Popen] = None
    ffmpeg_proc: Optional[subprocess.Popen] = None
    ffmpeg_log_handle: Optional[object] = None
    playwright_obj: Optional[object] = None
    browser: Optional[object] = None
    page: Optional[object] = None
    monitor_task: Optional[asyncio.Task] = None
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)


class SkyroomRecorderManager:
    def __init__(self) -> None:
        RECORDINGS_ROOT.mkdir(parents=True, exist_ok=True)
        self.sessions: Dict[str, dict] = self._load_metadata()
        self.runtimes: Dict[str, ActiveRuntime] = {}
        self._lock = asyncio.Lock()
        self._next_display = 99
        self.on_timer_finished: Optional[Callable[[str, dict], Awaitable[None]]] = None

        changed = False
        for s in self.sessions.values():
            if s.get("status") in ("starting", "recording", "reconnecting", "stopping"):
                s["status"] = "stopped"
                s["stopped_at"] = s.get("stopped_at") or datetime.now().isoformat()
                s["status_message"] = "متوقف شده (ری‌استارت سرور - فایل‌ها بازیابی شدند)"
                changed = True
        if changed:
            self._save_metadata()

    def _load_metadata(self) -> Dict[str, dict]:
        if SESSIONS_META_FILE.exists():
            try:
                return json.loads(SESSIONS_META_FILE.read_text(encoding="utf-8"))
            except Exception:
                return {}
        return {}

    def _save_metadata(self) -> None:
        tmp = SESSIONS_META_FILE.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(self.sessions, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(SESSIONS_META_FILE)

    def _allocate_display(self) -> int:
        used = {rt.display_num for rt in self.runtimes.values()}
        d = self._next_display
        while d in used or Path(f"/tmp/.X{d}-lock").exists():
            d += 1
            if d > 250:
                d = 99
        self._next_display = d + 1 if d < 250 else 99
        return d

    def _ensure_pulseaudio(self) -> bool:
        import shutil
        import time

        os.environ.setdefault("XDG_RUNTIME_DIR", "/tmp/runtime-root")
        runtime_dir = Path(os.environ["XDG_RUNTIME_DIR"])
        runtime_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(runtime_dir, 0o700)
        except OSError:
            pass

        if subprocess.run(["pactl", "info"], capture_output=True).returncode == 0:
            return True

        subprocess.run(["pulseaudio", "--kill"], capture_output=True)
        shutil.rmtree(runtime_dir / "pulse", ignore_errors=True)
        shutil.rmtree(Path("/root/.config/pulse"), ignore_errors=True)
        subprocess.run(
            ["pulseaudio", "--start", "--exit-idle-time=-1", "--disallow-exit", "--log-target=stderr"],
            capture_output=True,
        )
        for _ in range(12):
            if subprocess.run(["pactl", "info"], capture_output=True).returncode == 0:
                return True
            time.sleep(0.5)
        return False

    def _create_pulse_sink(self, sink_name: str) -> Optional[str]:
        import time

        if not self._ensure_pulseaudio():
            print("[pulse] ERROR: PulseAudio failed to start", flush=True)
            return None

        existing = subprocess.run(["pactl", "list", "short", "sinks"], capture_output=True, text=True)
        if existing.returncode == 0 and any(sink_name in line for line in existing.stdout.splitlines()):
            return None

        res = subprocess.run(
            [
                "pactl",
                "load-module",
                "module-null-sink",
                f"sink_name={sink_name}",
                f"sink_properties=device.description={sink_name}",
            ],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            print(f"[pulse] ERROR creating sink {sink_name}: {res.stderr.strip()}", flush=True)
            return None

        module_id = res.stdout.strip()
        for _ in range(10):
            srcs = subprocess.run(["pactl", "list", "short", "sources"], capture_output=True, text=True)
            if srcs.returncode == 0 and f"{sink_name}.monitor" in srcs.stdout:
                break
            time.sleep(0.2)
        return module_id

    def _remove_pulse_sink(self, module_id: Optional[str]) -> None:
        if not module_id:
            return
        subprocess.run(
            ["pactl", "unload-module", str(module_id)],
            capture_output=True,
            text=True,
        )

    def _finalize_part(self, mkv_path: Path) -> Tuple[Optional[Path], Optional[Path]]:
        """از هر پارت MKV تکمیل‌شده (حتی اگر ناگهانی قطع شده باشد) MP4 و MP3 می‌سازد."""
        if not mkv_path.exists() or mkv_path.stat().st_size < 1024:
            return None, None

        audio_out: Optional[Path] = None
        video_out: Optional[Path] = None

        # 1) استخراج فایل صوتی (MP3 با fallback به M4A) با فلگ‌های ترمیم فایل ناقص
        mp3_path = mkv_path.with_suffix(".mp3")
        m4a_path = mkv_path.with_suffix(".m4a")
        if mp3_path.exists() and mp3_path.stat().st_size > 1024:
            audio_out = mp3_path
        elif m4a_path.exists() and m4a_path.stat().st_size > 1024:
            audio_out = m4a_path
        else:
            tmp_mp3 = mkv_path.with_suffix(".tmp.mp3")
            res_audio = subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-fflags", "+genpts+igndts",
                    "-err_detect", "ignore_err",
                    "-i", str(mkv_path),
                    "-vn",
                    "-c:a", "libmp3lame",
                    "-b:a", "96k",
                    "-ac", "1",
                    str(tmp_mp3),
                ],
                capture_output=True,
                text=True,
            )
            if res_audio.returncode == 0 and tmp_mp3.exists() and tmp_mp3.stat().st_size > 1024:
                tmp_mp3.replace(mp3_path)
                audio_out = mp3_path
            else:
                tmp_mp3.unlink(missing_ok=True)
                tmp_m4a = mkv_path.with_suffix(".tmp.m4a")
                res_m4a = subprocess.run(
                    [
                        "ffmpeg",
                        "-y",
                        "-fflags", "+genpts+igndts",
                        "-err_detect", "ignore_err",
                        "-i", str(mkv_path),
                        "-vn",
                        "-c:a", "copy",
                        str(tmp_m4a),
                    ],
                    capture_output=True,
                    text=True,
                )
                if res_m4a.returncode == 0 and tmp_m4a.exists() and tmp_m4a.stat().st_size > 1024:
                    tmp_m4a.replace(m4a_path)
                    audio_out = m4a_path
                else:
                    tmp_m4a.unlink(missing_ok=True)

        # 2) تبدیل سریع MKV به MP4 بدون ری‌انکود (با ترمیم تایم‌استمپ برای فایل‌های قطع‌شده)
        mp4_path = mkv_path.with_suffix(".mp4")
        if mp4_path.exists() and mp4_path.stat().st_size > 1024:
            video_out = mp4_path
            mkv_path.unlink(missing_ok=True)
        else:
            tmp_mp4 = mkv_path.with_suffix(".tmp.mp4")
            res_vid = subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-fflags", "+genpts+igndts",
                    "-err_detect", "ignore_err",
                    "-i", str(mkv_path),
                    "-c", "copy",
                    "-movflags", "+faststart",
                    str(tmp_mp4),
                ],
                capture_output=True,
                text=True,
            )
            if res_vid.returncode == 0 and tmp_mp4.exists() and tmp_mp4.stat().st_size > 1024:
                tmp_mp4.replace(mp4_path)
                video_out = mp4_path
                mkv_path.unlink(missing_ok=True)
            else:
                tmp_mp4.unlink(missing_ok=True)
                # اگر تبدیل به MP4 شکست خورد، خود MKV را نگه می‌داریم تا ویدیو از دست نرود
                video_out = mkv_path

        return video_out, audio_out

    def _finalize_and_enqueue_upload(
        self,
        session_id: str,
        mkv_path: Path,
        part_label: str,
    ) -> None:
        meta = self.sessions.get(session_id, {})
        title = meta.get("title") or session_id
        video_path, audio_path = self._finalize_part(mkv_path)
        if not video_path and not audio_path:
            return

        def _log(msg: str) -> None:
            print(f"[{session_id}] {msg}", flush=True)

        caption = f"{title} ({part_label})" if part_label else title
        upload_part_async(
            video_path=video_path,
            audio_path=audio_path,
            caption_prefix=caption,
            log_cb=_log,
        )

    async def recover_unfinished_recordings(self) -> None:
        """پس از ری‌استارت یا کرش ناگهانی سرور، تمام فایل‌های باقی‌مانده را بازیابی و آپلود می‌کند."""
        if not RECORDINGS_ROOT.exists():
            return
        for session_dir in sorted(RECORDINGS_ROOT.iterdir()):
            if not session_dir.is_dir():
                continue
            sid = session_dir.name
            if sid in self.runtimes:
                continue
            meta = self.sessions.get(sid, {})
            title = meta.get("title") or sid

            # 1) تبدیل هر MKV نیمه‌کاره به MP4 + MP3
            for mkv in sorted(session_dir.glob("part_*.mkv")):
                if mkv.stat().st_size >= 1024:
                    await asyncio.to_thread(
                        self._finalize_and_enqueue_upload,
                        sid,
                        mkv,
                        f"بازیابی خودکار {mkv.stem}",
                    )

            # 2) آپلود فایل‌های MP4/MP3 که قبلاً تبدیل شده ولی قبل از ارسال سرور خاموش شده بود
            stems: Dict[str, dict] = {}
            for p in sorted(session_dir.iterdir()):
                if not p.is_file() or ".tmp." in p.name:
                    continue
                if p.suffix.lower() not in (".mp4", ".mp3", ".m4a"):
                    continue
                if p.stat().st_size < 1024 or is_file_already_uploaded(p):
                    continue
                entry = stems.setdefault(p.stem, {"video": None, "audio": None})
                if p.suffix.lower() == ".mp4":
                    entry["video"] = p
                else:
                    entry["audio"] = p

            for stem, files in stems.items():
                if files["video"] or files["audio"]:
                    upload_part_async(
                        video_path=files["video"],
                        audio_path=files["audio"],
                        caption_prefix=f"{title} (بازیابی {stem})",
                        log_cb=lambda m, _sid=sid: print(f"[{_sid}] {m}", flush=True),
                    )

    def _list_session_parts(self, session_id: str, is_active: bool) -> List[dict]:
        """فایل‌های هر پارت را (ویدیو + صوت خالی) دسته‌بندی‌شده برمی‌گرداند."""
        session_dir = RECORDINGS_ROOT / session_id
        if not session_dir.exists():
            return []

        media_files = sorted(
            [
                p
                for p in session_dir.iterdir()
                if p.is_file()
                and p.suffix.lower() in (".mp4", ".mkv", ".mp3", ".m4a")
                and ".tmp." not in p.name
            ],
            key=lambda p: p.name,
        )

        last_mkv_stem = None
        if is_active:
            mkvs = [p for p in media_files if p.suffix.lower() == ".mkv"]
            if mkvs:
                last_mkv_stem = mkvs[-1].stem

        parts_map: Dict[str, dict] = {}
        for f in media_files:
            stem = f.stem
            m = re.search(r"part_(\d+)", stem)
            part_num = int(m.group(1)) if m else len(parts_map) + 1
            if stem not in parts_map:
                parts_map[stem] = {
                    "part_number": part_num,
                    "stem": stem,
                    "in_progress": is_active and (stem == last_mkv_stem),
                    "video": None,
                    "audio": None,
                }
            size_mb = round(f.stat().st_size / (1024 * 1024), 2)
            file_info = {
                "filename": f.name,
                "size_mb": size_mb,
                "download_url": f"/api/files/{session_id}/{f.name}",
            }
            if f.suffix.lower() in (".mp4", ".mkv"):
                if parts_map[stem]["video"] is None or f.suffix.lower() == ".mp4":
                    parts_map[stem]["video"] = file_info
            elif f.suffix.lower() in (".mp3", ".m4a"):
                parts_map[stem]["audio"] = file_info

        parts = list(parts_map.values())
        parts.sort(key=lambda x: x["part_number"])
        return parts

    def get_sessions(self) -> List[dict]:
        items = []
        for sid, meta in self.sessions.items():
            is_active = sid in self.runtimes and meta.get("status") in (
                "starting",
                "recording",
                "reconnecting",
            )
            entry = dict(meta)
            entry["parts"] = self._list_session_parts(sid, is_active=is_active)
            entry["has_preview"] = (RECORDINGS_ROOT / sid / "preview.jpg").exists()
            items.append(entry)
        items.sort(key=lambda x: x.get("started_at", ""), reverse=True)
        return items

    async def start_session(
        self,
        url: str,
        title: str = "",
        guest_name: str = DEFAULT_GUEST_NAME,
        segment_minutes: int = 0,
        duration_minutes: Optional[int] = None,
        auto_shutdown: bool = True,
        hide_chat: bool = True,
    ) -> dict:
        url = url.strip()
        if not (url.startswith("http://") or url.startswith("https://")):
            url = "https://" + url

        # محاسبه مدت زمان مجاز ضبط (حداکثر برابر با سقف روشن ماندن Codespace: پیش‌فرض ۱۵۰ دقیقه)
        if duration_minutes is None:
            eff_duration = int(segment_minutes) if int(segment_minutes) > 0 else DEFAULT_DURATION_MINUTES
        else:
            eff_duration = int(duration_minutes)
        if eff_duration <= 0 or eff_duration > MAX_CODESPACE_RUNTIME_MINUTES:
            eff_duration = MAX_CODESPACE_RUNTIME_MINUTES

        now_dt = datetime.now()
        ends_dt = now_dt + timedelta(minutes=eff_duration)

        session_id = now_dt.strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
        session_dir = RECORDINGS_ROOT / session_id
        session_dir.mkdir(parents=True, exist_ok=True)

        async with self._lock:
            display_num = self._allocate_display()
            sink_name = f"skyroom_{session_id}"
            rt = ActiveRuntime(display_num=display_num, sink_name=sink_name)
            self.runtimes[session_id] = rt

            meta = {
                "id": session_id,
                "title": title.strip() or f"کلاس اسکایروم ({now_dt.strftime('%H:%M')})",
                "url": url,
                "guest_name": guest_name.strip() or DEFAULT_GUEST_NAME,
                "segment_minutes": int(segment_minutes),
                "duration_minutes": eff_duration,
                "auto_shutdown": bool(auto_shutdown),
                "ends_at": ends_dt.isoformat(),
                "hide_chat": bool(hide_chat),
                "status": "starting",
                "status_message": "در حال راه‌اندازی مرورگر و ورود به اتاق...",
                "reconnect_count": 0,
                "started_at": now_dt.isoformat(),
                "stopped_at": None,
                "error": None,
            }
            self.sessions[session_id] = meta
            self._save_metadata()

        rt.monitor_task = asyncio.create_task(
            self._run_session(
                session_id,
                rt,
                url,
                meta["guest_name"],
                session_dir,
                meta["hide_chat"],
                ends_dt,
            )
        )
        return meta

    async def _fill_guest_nickname_if_prompted(self, page, guest_name: str) -> bool:
        """فیلد نام مستعار / یوزرنیم مهمان را پیدا کرده، پر می‌کند و تایید می‌زند."""
        name_input_selectors = [
            'input[name="nickname"]',
            'input[name="username"]',
            'input[name="name"]',
            'input[placeholder*="نام"]',
            'input[placeholder*="نام کاربری"]',
            'input[placeholder*="مستعار"]',
            'input[placeholder*="Name"]',
            '.dlg-nickname input',
            '.modal input[type="text"]',
            '.dialog input[type="text"]',
            'input[type="text"]:visible',
        ]
        for sel in name_input_selectors:
            try:
                inp = page.locator(sel).first
                if await inp.is_visible(timeout=800) and await inp.is_enabled(timeout=500):
                    await inp.click()
                    await inp.fill("")
                    await inp.fill(guest_name)
                    await page.wait_for_timeout(400)

                    confirm_selectors = [
                        'button:has-text("ورود")',
                        'button:has-text("ادامه")',
                        'button:has-text("تایید")',
                        'button:has-text("تأیید")',
                        'button:has-text("ثبت")',
                        'button:has-text("Enter")',
                        'button:has-text("Join")',
                        'button:has-text("OK")',
                        'button[type="submit"]',
                        '.dlg-nickname button',
                    ]
                    clicked = False
                    for csel in confirm_selectors:
                        try:
                            cbtn = page.locator(csel).first
                            if await cbtn.is_visible(timeout=600) and await cbtn.is_enabled(timeout=400):
                                await cbtn.click()
                                clicked = True
                                break
                        except Exception:
                            continue
                    if not clicked:
                        await inp.press("Enter")
                    return True
            except Exception:
                continue
        return False

    async def _hide_chat_and_popups(self, page) -> None:
        """بستن پنل پیام/چت و مخفی کردن پاپ‌آپ‌ها و بیلبیلک‌های مزاحم روی تصویر کلاس."""
        dismiss_selectors = [
            'button:has-text("متوجه شدم")',
            'button:has-text("باشه")',
            'button:has-text("بستن")',
            '.toast .close',
            '.modal .close',
        ]
        for sel in dismiss_selectors:
            try:
                btn = page.locator(sel).first
                if await btn.is_visible(timeout=500):
                    await btn.click()
                    await page.wait_for_timeout(300)
            except Exception:
                continue

        chat_close_selectors = [
            '[title*="بستن گفتگو"]',
            '[title*="مخفی کردن گفتگو"]',
            '[title*="بستن پیام"]',
            '[title*="گفتگو"] .close',
            '[aria-label*="بستن"]',
            '.chat-panel .close',
            '.sidebar-close',
            '#btn_chat.active',
            'button.active[title*="گفتگو"]',
            'button.active[title*="چت"]',
            'button.active[title*="پیام"]',
        ]
        for sel in chat_close_selectors:
            try:
                btn = page.locator(sel).first
                if await btn.is_visible(timeout=500):
                    await btn.click()
                    await page.wait_for_timeout(400)
            except Exception:
                continue

        try:
            await page.add_style_tag(
                content="""
                .toast, .toasts, .snackbar, .notification, .notifications,
                .chat-toast, .msg-toast, .message-toast, .chat-notification,
                .unread-badge, .chat-badge, .badge-chat,
                [class*="toast"], [class*="snackbar"], [class*="notif"],
                [class*="chat-popup"], [class*="msg-popup"], [class*="floating-chat"],
                .chat-box, .chat-container, .chat-drawer, #chat_panel, #chatPanel {
                    display: none !important;
                    visibility: hidden !important;
                    opacity: 0 !important;
                    pointer-events: none !important;
                }
                """
            )
        except Exception:
            pass

    async def _detect_skyroom_disconnect(self, page) -> Optional[str]:
        """بررسی می‌کند آیا ارتباط با اتاق اسکایروم قطع شده یا کاربر به صفحه ورود برگشته است."""
        try:
            if page.is_closed():
                return "صفحه مرورگر بسته شد"

            # اگر دکمه ورود میهمان دوباره ظاهر شده، از اتاق خارج شده‌ایم
            for sel in ('#btn_guest', 'button:has-text("میهمان")', 'button:has-text("مهمان")'):
                try:
                    if await page.locator(sel).first.is_visible(timeout=400):
                        return "خروج از اتاق (بازگشت به صفحه ورود میهمان)"
                except Exception:
                    continue

            status_reason = await page.evaluate(
                """() => {
                    if (navigator && navigator.onLine === false) {
                        return "اتصال اینترنت مرورگر قطع شد";
                    }
                    const text = (document.body && document.body.innerText) ? document.body.innerText : "";
                    const patterns = [
                        "ارتباط با سرور قطع",
                        "اتصال شما قطع",
                        "اتصال به سرور قطع",
                        "قطع ارتباط",
                        "از اتاق خارج شدید",
                        "شما از اتاق اخراج",
                        "اتاق بسته شد",
                        "تلاش برای اتصال مجدد",
                        "دوباره وارد شوید",
                        "Connection lost",
                        "Disconnected from server",
                        "ERR_INTERNET_DISCONNECTED",
                        "ERR_CONNECTION_RESET",
                        "ERR_NAME_NOT_RESOLVED",
                        "Aw, Snap"
                    ];
                    for (const p of patterns) {
                        if (text.includes(p)) {
                            return "قطعی اسکایروم: " + p;
                        }
                    }
                    return null;
                }"""
            )
            return status_reason
        except Exception as exc:
            return f"خطا در ارتباط با مرورگر: {exc}"

    async def _join_skyroom_as_guest(
        self, page, url: str, guest_name: str, session_dir: Path, hide_chat: bool
    ) -> None:
        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(3000)

        try:
            await page.screenshot(path=str(session_dir / "preview.jpg"), type="jpeg", quality=65)
        except Exception:
            pass

        guest_btn_selectors = [
            'button:has-text("میهمان")',
            'button:has-text("مهمان")',
            'button:has-text("Guest")',
            '#btn_guest',
            'a:has-text("میهمان")',
            'a:has-text("مهمان")',
            '.btn-guest',
        ]
        for sel in guest_btn_selectors:
            try:
                loc = page.locator(sel).first
                if await loc.is_visible(timeout=1500):
                    await loc.click()
                    await page.wait_for_timeout(1500)
                    break
            except Exception:
                continue

        for _ in range(4):
            filled = await self._fill_guest_nickname_if_prompted(page, guest_name)
            if filled:
                await page.wait_for_timeout(2500)
                break
            await page.wait_for_timeout(1200)

        await page.wait_for_timeout(3000)
        await self._fill_guest_nickname_if_prompted(page, guest_name)
        await page.wait_for_timeout(1500)

        if hide_chat:
            await self._hide_chat_and_popups(page)

        try:
            await page.mouse.click(VIDEO_WIDTH // 2, VIDEO_HEIGHT // 2)
        except Exception:
            pass

        try:
            await page.screenshot(path=str(session_dir / "preview.jpg"), type="jpeg", quality=65)
        except Exception:
            pass

    async def _stop_attempt_processes(self, rt: ActiveRuntime) -> None:
        """پروسس‌های یک نوبت ضبط (FFmpeg، مرورگر، Xvfb، PulseAudio) را تمیز متوقف می‌کند."""
        if rt.ffmpeg_proc and rt.ffmpeg_proc.poll() is None:
            try:
                rt.ffmpeg_proc.send_signal(signal.SIGINT)
                await asyncio.to_thread(rt.ffmpeg_proc.wait, 15)
            except Exception:
                try:
                    rt.ffmpeg_proc.terminate()
                    await asyncio.to_thread(rt.ffmpeg_proc.wait, 5)
                except Exception:
                    rt.ffmpeg_proc.kill()
        rt.ffmpeg_proc = None

        if rt.ffmpeg_log_handle:
            try:
                rt.ffmpeg_log_handle.close()
            except Exception:
                pass
            rt.ffmpeg_log_handle = None

        try:
            if rt.browser:
                await rt.browser.close()
        except Exception:
            pass
        rt.browser = None
        rt.page = None

        try:
            if rt.playwright_obj:
                await rt.playwright_obj.stop()
        except Exception:
            pass
        rt.playwright_obj = None

        if rt.xvfb_proc and rt.xvfb_proc.poll() is None:
            try:
                rt.xvfb_proc.terminate()
                rt.xvfb_proc.wait(timeout=5)
            except Exception:
                rt.xvfb_proc.kill()
        rt.xvfb_proc = None

        self._remove_pulse_sink(rt.sink_module_id)
        rt.sink_module_id = None

    async def _run_session(
        self,
        session_id: str,
        rt: ActiveRuntime,
        url: str,
        guest_name: str,
        session_dir: Path,
        hide_chat: bool,
        ends_dt: Optional[datetime] = None,
    ) -> None:
        """حلقه مقاوم در برابر قطعی و زمان‌بندی‌شده: با اتمام تایمر، ویدیو را ذخیره و ارسال کرده و در صورت تنظیم، Codespace را خاموش می‌کند."""
        meta = self.sessions[session_id]
        part_index = 0
        consecutive_failures = 0
        timer_expired = False

        try:
            while not rt.stop_event.is_set():
                if ends_dt and datetime.now() >= ends_dt:
                    timer_expired = True
                    rt.stop_event.set()
                    break
                part_index += 1
                current_mkv = session_dir / f"part_{part_index:03d}.mkv"
                disconnect_reason: Optional[str] = None

                try:
                    meta["status"] = "starting" if part_index == 1 else "reconnecting"
                    meta["status_message"] = (
                        f"در حال ورود به کلاس با نام «{guest_name}»..."
                        if part_index == 1
                        else f"تلاش مجدد برای ورود به کلاس (بخش {part_index})..."
                    )
                    self._save_metadata()

                    rt.xvfb_proc = subprocess.Popen(
                        [
                            "Xvfb",
                            f":{rt.display_num}",
                            "-screen",
                            "0",
                            f"{VIDEO_WIDTH}x{VIDEO_HEIGHT}x24",
                            "-ac",
                            "+extension",
                            "RANDR",
                        ],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
                    await asyncio.sleep(1.0)

                    rt.sink_module_id = self._create_pulse_sink(rt.sink_name)

                    browser_env = dict(os.environ)
                    browser_env["DISPLAY"] = f":{rt.display_num}"
                    browser_env["PULSE_SINK"] = rt.sink_name

                    rt.playwright_obj = await async_playwright().start()
                    rt.browser = await rt.playwright_obj.chromium.launch(
                        headless=False,
                        env=browser_env,
                        ignore_default_args=["--enable-automation"],
                        args=[
                            "--no-sandbox",
                            "--disable-setuid-sandbox",
                            "--disable-dev-shm-usage",
                            "--autoplay-policy=no-user-gesture-required",
                            f"--window-size={VIDEO_WIDTH},{VIDEO_HEIGHT}",
                            "--window-position=0,0",
                            "--kiosk",
                            f"--force-device-scale-factor={BROWSER_ZOOM}",
                            "--disable-infobars",
                            "--use-fake-ui-for-media-stream",
                        ],
                    )
                    context = await rt.browser.new_context(
                        no_viewport=True,
                        locale="fa-IR",
                    )
                    rt.page = await context.new_page()

                    await self._join_skyroom_as_guest(
                        rt.page, url, guest_name, session_dir, hide_chat
                    )

                    if rt.stop_event.is_set():
                        break

                    # ضبط پیوسته در MKV مقاوم به کرش (هر ۵ ثانیه یک کلاستر روی دیسک ذخیره می‌شود)
                    rt.ffmpeg_log_handle = open(
                        session_dir / f"ffmpeg_part_{part_index:03d}.log",
                        "w",
                        encoding="utf-8",
                    )
                    ffmpeg_cmd = [
                        "ffmpeg",
                        "-y",
                        "-thread_queue_size", "512",
                        "-f", "x11grab",
                        "-draw_mouse", "0",
                        "-framerate", str(VIDEO_FPS),
                        "-video_size", f"{VIDEO_WIDTH}x{VIDEO_HEIGHT}",
                        "-i", f":{rt.display_num}.0",
                        "-thread_queue_size", "512",
                        "-f", "pulse",
                        "-i", f"{rt.sink_name}.monitor",
                        "-c:v", "libx264",
                        "-preset", VIDEO_PRESET,
                        "-crf", VIDEO_CRF,
                        "-pix_fmt", "yuv420p",
                        "-c:a", "aac",
                        "-b:a", "96k",
                        "-ac", "1",
                        "-ar", "44100",
                        "-f", "matroska",
                        "-cluster_time_limit", "5000",
                        "-flush_packets", "1",
                        str(current_mkv),
                    ]
                    rt.ffmpeg_proc = subprocess.Popen(
                        ffmpeg_cmd,
                        stdout=rt.ffmpeg_log_handle,
                        stderr=subprocess.STDOUT,
                        stdin=subprocess.PIPE,
                    )

                    consecutive_failures = 0
                    meta["status"] = "recording"
                    meta["error"] = None
                    meta["status_message"] = (
                        "در حال ضبط ویدیو و صدای کلاس"
                        if part_index == 1
                        else f"در حال ادامه ضبط کلاس (بخش {part_index})"
                    )
                    self._save_metadata()

                    if part_index > 1:
                        await asyncio.to_thread(
                            send_telegram_notification,
                            f"🔄 اتصال مجدد به کلاس «{meta['title']}» برقرار شد و ضبط بخش {part_index} ادامه دارد.",
                        )

                    last_size = -1
                    stall_elapsed = 0
                    soft_disconnect_hits = 0

                    while not rt.stop_event.is_set():
                        # 0) بررسی اتمام زمان تنظیم‌شده در لندینگ پیج
                        if ends_dt and datetime.now() >= ends_dt:
                            timer_expired = True
                            meta["status_message"] = "⏰ زمان ضبط به پایان رسید. در حال ذخیره و ارسال ویدیو..."
                            self._save_metadata()
                            rt.stop_event.set()
                            break

                        # 1) بررسی زنده بودن FFmpeg
                        if rt.ffmpeg_proc.poll() is not None:
                            disconnect_reason = "پروسس ضبط FFmpeg متوقف شد"
                            break

                        # 2) بررسی فریز نشدن فایل خروجی MKV
                        if current_mkv.exists():
                            cur_size = current_mkv.stat().st_size
                            if cur_size == last_size and cur_size > 0:
                                stall_elapsed += 10
                                if stall_elapsed >= FFMPEG_STALL_SECONDS:
                                    disconnect_reason = "توقف نوشتن فایل ضبط (فریز FFmpeg)"
                                    break
                            else:
                                last_size = cur_size
                                stall_elapsed = 0

                        # 3) بررسی قطعی صفحه اسکایروم یا کرش مرورگر
                        page_issue = await self._detect_skyroom_disconnect(rt.page)
                        if page_issue:
                            is_hard = (
                                "بسته شد" in page_issue
                                or "صفحه ورود" in page_issue
                                or "خطا در ارتباط با مرورگر" in page_issue
                            )
                            soft_disconnect_hits += 2 if is_hard else 1
                            if soft_disconnect_hits >= 2:
                                disconnect_reason = page_issue
                                break
                        else:
                            soft_disconnect_hits = 0

                        # 4) مخفی نگه داشتن چت و گرفتن پیش‌نمایش
                        if hide_chat:
                            try:
                                await self._hide_chat_and_popups(rt.page)
                            except Exception:
                                pass
                        try:
                            await rt.page.screenshot(
                                path=str(session_dir / "preview.jpg"),
                                type="jpeg",
                                quality=60,
                                timeout=5000,
                            )
                        except Exception:
                            pass

                        try:
                            await asyncio.wait_for(rt.stop_event.wait(), timeout=10.0)
                        except asyncio.TimeoutError:
                            pass

                except Exception as exc:
                    disconnect_reason = f"خطای غیرمنتظره: {exc}"
                finally:
                    # توقف تمیز پروسس‌های این نوبت تا فایل MKV تا آخرین لحظه سالم بسته شود
                    await self._stop_attempt_processes(rt)

                    # اگر فایل MKV با محتوای معتبر ضبط شده، فوری تبدیل و وارد صف آپلود کن تا هیچ ویدیویی از دست نرود
                    if current_mkv.exists() and current_mkv.stat().st_size >= 1024:
                        label = "" if (part_index == 1 and rt.stop_event.is_set()) else f"بخش {part_index}"
                        if disconnect_reason and not rt.stop_event.is_set():
                            label = f"بخش {part_index} - ذخیره خودکار قبل از قطعی"
                        await asyncio.to_thread(
                            self._finalize_and_enqueue_upload,
                            session_id,
                            current_mkv,
                            label,
                        )

                # اگر کاربر خودش دستور توقف داده، از حلقه بیرون برو
                if rt.stop_event.is_set():
                    break

                # در غیر این صورت (قطعی/خطا): اطلاع‌رسانی + صبر کوتاه + تلاش مجدد برای ورود به کلاس
                consecutive_failures += 1
                meta["reconnect_count"] = meta.get("reconnect_count", 0) + 1
                meta["status"] = "reconnecting"
                meta["error"] = disconnect_reason
                backoff = min(MAX_RECONNECT_BACKOFF, 5 * consecutive_failures)
                meta["status_message"] = (
                    f"قطعی ({disconnect_reason}) — ویدیو تا این لحظه در صف آپلود است. "
                    f"تلاش مجدد تا {backoff} ثانیه دیگر..."
                )
                self._save_metadata()

                if consecutive_failures == 1 or consecutive_failures % 5 == 0:
                    await asyncio.to_thread(
                        send_telegram_notification,
                        f"⚠️ کلاس «{meta['title']}» دچار قطعی شد ({disconnect_reason}).\n"
                        f"💾 ویدیو و ویس تا این لحظه ذخیره و برای ارسال آماده شد.\n"
                        f"🔄 در حال تلاش مجدد برای ورود به کلاس و ادامه ضبط...",
                    )

                try:
                    await asyncio.wait_for(rt.stop_event.wait(), timeout=float(backoff))
                except asyncio.TimeoutError:
                    pass

        finally:
            await self._stop_attempt_processes(rt)
            # اطمینان از اینکه هیچ فایل MKV باقی‌مانده‌ای جا نمانده باشد
            for mkv in sorted(session_dir.glob("part_*.mkv")):
                if mkv.stat().st_size >= 1024:
                    await asyncio.to_thread(
                        self._finalize_and_enqueue_upload,
                        session_id,
                        mkv,
                        mkv.stem,
                    )

            remaining_active = 0
            async with self._lock:
                self.runtimes.pop(session_id, None)
                remaining_active = len(self.runtimes)
                if meta:
                    meta["status"] = "stopped"
                    meta["status_message"] = (
                        "⏰ زمان ضبط تمام شد و فایل‌ها برای ارسال آماده شدند"
                        if timer_expired
                        else "ضبط پایان یافت و فایل‌ها برای ارسال آماده شدند"
                    )
                    meta["stopped_at"] = datetime.now().isoformat()
                    self._save_metadata()

            if (
                timer_expired
                and meta
                and meta.get("auto_shutdown", True)
                and remaining_active == 0
                and self.on_timer_finished is not None
            ):
                asyncio.create_task(self.on_timer_finished(session_id, dict(meta)))

    async def stop_session(self, session_id: str) -> dict:
        if session_id not in self.sessions:
            raise KeyError("جلسه پیدا نشد")

        rt = self.runtimes.get(session_id)
        if rt:
            self.sessions[session_id]["status"] = "stopping"
            self.sessions[session_id]["status_message"] = "در حال ذخیره نهایی ویدیو و صدا و خروج از اتاق..."
            self._save_metadata()
            rt.stop_event.set()
            if rt.monitor_task:
                try:
                    await asyncio.wait_for(rt.monitor_task, timeout=120.0)
                except asyncio.TimeoutError:
                    pass
        return self.sessions[session_id]

    async def stop_all_sessions(self, reason: str = "") -> int:
        """تمام جلسات فعال را به‌صورت امن متوقف و نهایی می‌کند تا قبل از خاموشی سرور آپلود شوند."""
        active_ids = list(self.runtimes.keys())
        if not active_ids:
            return 0
        for sid in active_ids:
            if sid in self.sessions and reason:
                self.sessions[sid]["status_message"] = f"در حال توقف ({reason})..."
        self._save_metadata()
        await asyncio.gather(
            *(self.stop_session(sid) for sid in active_ids),
            return_exceptions=True,
        )
        return len(active_ids)

    async def delete_session(self, session_id: str) -> None:
        if session_id in self.runtimes:
            await self.stop_session(session_id)
        async with self._lock:
            self.sessions.pop(session_id, None)
            self._save_metadata()
        session_dir = RECORDINGS_ROOT / session_id
        if session_dir.exists():
            shutil.rmtree(session_dir, ignore_errors=True)
