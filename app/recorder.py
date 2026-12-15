import asyncio
import json
import os
import re
import shutil
import signal
import subprocess
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

from playwright.async_api import async_playwright

RECORDINGS_ROOT = Path(os.getenv("RECORDINGS_DIR", "/app/recordings"))
SESSIONS_META_FILE = RECORDINGS_ROOT / "sessions.json"

VIDEO_WIDTH = int(os.getenv("VIDEO_WIDTH", "1280"))
VIDEO_HEIGHT = int(os.getenv("VIDEO_HEIGHT", "720"))
VIDEO_FPS = int(os.getenv("VIDEO_FPS", "15"))
DEFAULT_SEGMENT_SECONDS = int(os.getenv("DEFAULT_SEGMENT_SECONDS", "3600"))
DEFAULT_GUEST_NAME = os.getenv("DEFAULT_GUEST_NAME", "متین ضبط کلاس")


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

        changed = False
        for s in self.sessions.values():
            if s.get("status") in ("starting", "recording", "stopping"):
                s["status"] = "stopped"
                s["stopped_at"] = s.get("stopped_at") or datetime.now().isoformat()
                s["status_message"] = "متوقف شده (ری‌استارت سرور)"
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

    def _create_pulse_sink(self, sink_name: str) -> Optional[str]:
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
        if res.returncode == 0:
            return res.stdout.strip()
        return None

    def _remove_pulse_sink(self, module_id: Optional[str]) -> None:
        if not module_id:
            return
        subprocess.run(
            ["pactl", "unload-module", str(module_id)],
            capture_output=True,
            text=True,
        )

    def _finalize_part(self, mkv_path: Path) -> None:
        """از هر پارت MKV تکمیل‌شده هم ویدیو MP4 و هم فایل صوتی خالی MP3 می‌سازد."""
        if not mkv_path.exists() or mkv_path.stat().st_size < 1024:
            return

        # 1) استخراج فایل صوتی خالی (MP3 با fallback به M4A)
        mp3_path = mkv_path.with_suffix(".mp3")
        tmp_mp3 = mkv_path.with_suffix(".tmp.mp3")
        if not mp3_path.exists():
            res_audio = subprocess.run(
                [
                    "ffmpeg",
                    "-y",
                    "-i",
                    str(mkv_path),
                    "-vn",
                    "-c:a",
                    "libmp3lame",
                    "-b:a",
                    "96k",
                    "-ac",
                    "1",
                    str(tmp_mp3),
                ],
                capture_output=True,
                text=True,
            )
            if res_audio.returncode == 0 and tmp_mp3.exists() and tmp_mp3.stat().st_size > 0:
                tmp_mp3.replace(mp3_path)
            else:
                if tmp_mp3.exists():
                    tmp_mp3.unlink(missing_ok=True)
                # fallback به m4a بدون ری‌انکود
                m4a_path = mkv_path.with_suffix(".m4a")
                tmp_m4a = mkv_path.with_suffix(".tmp.m4a")
                res_m4a = subprocess.run(
                    [
                        "ffmpeg",
                        "-y",
                        "-i",
                        str(mkv_path),
                        "-vn",
                        "-c:a",
                        "copy",
                        str(tmp_m4a),
                    ],
                    capture_output=True,
                    text=True,
                )
                if res_m4a.returncode == 0 and tmp_m4a.exists() and tmp_m4a.stat().st_size > 0:
                    tmp_m4a.replace(m4a_path)
                elif tmp_m4a.exists():
                    tmp_m4a.unlink(missing_ok=True)

        # 2) تبدیل سریع MKV به MP4 بدون ری‌انکود
        mp4_path = mkv_path.with_suffix(".mp4")
        tmp_mp4 = mkv_path.with_suffix(".tmp.mp4")
        res_vid = subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-i",
                str(mkv_path),
                "-c",
                "copy",
                "-movflags",
                "+faststart",
                str(tmp_mp4),
            ],
            capture_output=True,
            text=True,
        )
        if res_vid.returncode == 0 and tmp_mp4.exists() and tmp_mp4.stat().st_size > 0:
            tmp_mp4.replace(mp4_path)
            mkv_path.unlink(missing_ok=True)
        elif tmp_mp4.exists():
            tmp_mp4.unlink(missing_ok=True)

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
                # اگر هم mp4 بود و هم mkv، mp4 اولویت دارد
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
            is_active = sid in self.runtimes and meta.get("status") in ("starting", "recording")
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
        segment_minutes: int = 60,
        hide_chat: bool = True,
    ) -> dict:
        url = url.strip()
        if not (url.startswith("http://") or url.startswith("https://")):
            url = "https://" + url

        segment_seconds = max(60, int(segment_minutes) * 60)
        session_id = datetime.now().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
        session_dir = RECORDINGS_ROOT / session_id
        session_dir.mkdir(parents=True, exist_ok=True)

        async with self._lock:
            display_num = self._allocate_display()
            sink_name = f"skyroom_{session_id}"
            rt = ActiveRuntime(display_num=display_num, sink_name=sink_name)
            self.runtimes[session_id] = rt

            meta = {
                "id": session_id,
                "title": title.strip() or f"کلاس اسکایروم ({datetime.now().strftime('%H:%M')})",
                "url": url,
                "guest_name": guest_name.strip() or DEFAULT_GUEST_NAME,
                "segment_minutes": int(segment_minutes),
                "hide_chat": bool(hide_chat),
                "status": "starting",
                "status_message": "در حال راه‌اندازی مرورگر و ورود به اتاق...",
                "started_at": datetime.now().isoformat(),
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
                segment_seconds,
                session_dir,
                meta["hide_chat"],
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
        # 1) بستن پاپ‌آپ‌های خوش‌آمدگویی یا اعلان‌ها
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

        # 2) اگر پنل گفتگو/چت اسکایروم باز است، دکمه بستن یا جمع کردن آن را بزن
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

        # 3) تزریق CSS امن برای مخفی کردن نوتیفیکیشن‌های شناور پیام، بج‌ها و پنجره چت مزاحم
        try:
            await page.add_style_tag(
                content="""
                /* مخفی کردن پاپ‌آپ‌ها و بیلبیلک‌های پیام و اعلان در اسکایروم */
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

    async def _join_skyroom_as_guest(
        self, page, url: str, guest_name: str, session_dir: Path, hide_chat: bool
    ) -> None:
        await page.goto(url, wait_until="domcontentloaded", timeout=60000)
        await page.wait_for_timeout(3000)

        try:
            await page.screenshot(path=str(session_dir / "preview.jpg"), type="jpeg", quality=65)
        except Exception:
            pass

        # 1) کلیک روی دکمه ورود میهمان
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

        # 2) صبر و تلاش چندمرحله‌ای برای پر کردن یوزرنیم/نام مستعار مهمان (بار اول ورود)
        for _ in range(4):
            filled = await self._fill_guest_nickname_if_prompted(page, guest_name)
            if filled:
                await page.wait_for_timeout(2500)
                break
            await page.wait_for_timeout(1200)

        # صبر کوتاه برای لود شدن کامل محیط کلاس
        await page.wait_for_timeout(3000)

        # اگر بعد از لود اتاق دوباره پنجره نام مهمان ظاهر شد، مجدد پر کن
        await self._fill_guest_nickname_if_prompted(page, guest_name)
        await page.wait_for_timeout(1500)

        # 3) مخفی کردن بیلبیلک پیام و پنل چت مزاحم
        if hide_chat:
            await self._hide_chat_and_popups(page)

        # 4) یک کلیک خنثی در مرکز برای اطمینان از فعال شدن صدای مرورگر
        try:
            await page.mouse.click(VIDEO_WIDTH // 2, VIDEO_HEIGHT // 2)
        except Exception:
            pass

        try:
            await page.screenshot(path=str(session_dir / "preview.jpg"), type="jpeg", quality=65)
        except Exception:
            pass

    async def _run_session(
        self,
        session_id: str,
        rt: ActiveRuntime,
        url: str,
        guest_name: str,
        segment_seconds: int,
        session_dir: Path,
        hide_chat: bool,
    ) -> None:
        meta = self.sessions[session_id]
        try:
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
                    "--disable-infobars",
                    "--use-fake-ui-for-media-stream",
                ],
            )
            context = await rt.browser.new_context(
                viewport={"width": VIDEO_WIDTH, "height": VIDEO_HEIGHT},
                locale="fa-IR",
            )
            rt.page = await context.new_page()

            meta["status_message"] = f"در حال ورود به کلاس با نام «{guest_name}»..."
            self._save_metadata()

            await self._join_skyroom_as_guest(rt.page, url, guest_name, session_dir, hide_chat)

            if rt.stop_event.is_set():
                return

            rt.ffmpeg_log_handle = open(session_dir / "ffmpeg.log", "w", encoding="utf-8")
            ffmpeg_cmd = [
                "ffmpeg",
                "-y",
                "-thread_queue_size",
                "512",
                "-f",
                "x11grab",
                "-draw_mouse",
                "0",
                "-framerate",
                str(VIDEO_FPS),
                "-video_size",
                f"{VIDEO_WIDTH}x{VIDEO_HEIGHT}",
                "-i",
                f":{rt.display_num}.0",
                "-thread_queue_size",
                "512",
                "-f",
                "pulse",
                "-i",
                f"{rt.sink_name}.monitor",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "28",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                "96k",
                "-ac",
                "1",
                "-ar",
                "44100",
                "-f",
                "segment",
                "-segment_time",
                str(segment_seconds),
                "-reset_timestamps",
                "1",
                "-segment_start_number",
                "1",
                str(session_dir / "part_%03d.mkv"),
            ]
            rt.ffmpeg_proc = subprocess.Popen(
                ffmpeg_cmd,
                stdout=rt.ffmpeg_log_handle,
                stderr=subprocess.STDOUT,
                stdin=subprocess.PIPE,
            )

            meta["status"] = "recording"
            meta["status_message"] = "در حال ضبط ویدیو و صدای کلاس"
            self._save_metadata()

            finalized_set = set()
            while not rt.stop_event.is_set():
                if rt.ffmpeg_proc.poll() is not None:
                    meta["error"] = "پروسس ضبط FFmpeg متوقف شد."
                    break

                # اگر پاپ‌آپ یا پیام جدیدی وسط کلاس آمد، مجدد مخفی کن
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

                # پارت‌های تکمیل‌شده (به‌جز آخرین پارت در حال ضبط) را به MP4 + MP3 تبدیل کن
                mkvs = sorted(session_dir.glob("part_*.mkv"))
                if len(mkvs) > 1:
                    for finished_mkv in mkvs[:-1]:
                        if finished_mkv.name not in finalized_set:
                            await asyncio.to_thread(self._finalize_part, finished_mkv)
                            finalized_set.add(finished_mkv.name)

                try:
                    await asyncio.wait_for(rt.stop_event.wait(), timeout=15.0)
                except asyncio.TimeoutError:
                    pass

        except Exception as exc:
            meta["status"] = "error"
            meta["error"] = str(exc)
            meta["status_message"] = f"خطا: {exc}"
            self._save_metadata()
        finally:
            await self._cleanup_runtime(session_id, rt, session_dir)

    async def _cleanup_runtime(
        self, session_id: str, rt: ActiveRuntime, session_dir: Path
    ) -> None:
        meta = self.sessions.get(session_id)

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

        if rt.ffmpeg_log_handle:
            try:
                rt.ffmpeg_log_handle.close()
            except Exception:
                pass

        try:
            if rt.browser:
                await rt.browser.close()
        except Exception:
            pass
        try:
            if rt.playwright_obj:
                await rt.playwright_obj.stop()
        except Exception:
            pass

        if rt.xvfb_proc and rt.xvfb_proc.poll() is None:
            try:
                rt.xvfb_proc.terminate()
                rt.xvfb_proc.wait(timeout=5)
            except Exception:
                rt.xvfb_proc.kill()

        self._remove_pulse_sink(rt.sink_module_id)

        # تبدیل پارت آخر (و هر پارت MKV باقی‌مانده) به MP4 + MP3
        for mkv in sorted(session_dir.glob("part_*.mkv")):
            await asyncio.to_thread(self._finalize_part, mkv)

        async with self._lock:
            self.runtimes.pop(session_id, None)
            if meta:
                if meta.get("status") != "error":
                    meta["status"] = "stopped"
                    meta["status_message"] = "ضبط پایان یافت و از اتاق خارج شد"
                meta["stopped_at"] = datetime.now().isoformat()
                self._save_metadata()

    async def stop_session(self, session_id: str) -> dict:
        if session_id not in self.sessions:
            raise KeyError("جلسه پیدا نشد")

        rt = self.runtimes.get(session_id)
        if rt:
            self.sessions[session_id]["status"] = "stopping"
            self.sessions[session_id]["status_message"] = "در حال ذخیره ویدیو و صدای پارت آخر و خروج از اتاق..."
            self._save_metadata()
            rt.stop_event.set()
            if rt.monitor_task:
                try:
                    await asyncio.wait_for(rt.monitor_task, timeout=45.0)
                except asyncio.TimeoutError:
                    pass
        return self.sessions[session_id]

    async def delete_session(self, session_id: str) -> None:
        if session_id in self.runtimes:
            await self.stop_session(session_id)
        async with self._lock:
            self.sessions.pop(session_id, None)
            self._save_metadata()
        session_dir = RECORDINGS_ROOT / session_id
        if session_dir.exists():
            shutil.rmtree(session_dir, ignore_errors=True)
