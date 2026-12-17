import asyncio
import http.client
import json
import os
import signal
import subprocess
import urllib.request
from pathlib import Path
from typing import Awaitable, Callable, Optional

from app.telegram_uploader import (
    get_pending_uploads_count,
    is_telegram_configured,
    send_telegram_notification,
    wait_all_uploads,
)

STOP_FLAG_FILE = Path(os.getenv("RECORDINGS_DIR", "/app/recordings")) / ".stop_codespace_now"


def _parse_allowed_chat_ids() -> set:
    allowed = set()
    main_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if main_chat:
        allowed.add(main_chat)
    extra = os.getenv("TELEGRAM_ADMIN_IDS", "").strip()
    if extra:
        for item in extra.split(","):
            item = item.strip()
            if item:
                allowed.add(item)
    return allowed


def clear_stop_flag() -> None:
    try:
        STOP_FLAG_FILE.unlink(missing_ok=True)
    except Exception:
        pass


def trigger_server_poweroff() -> None:
    """خاموش کردن سرور یا GitHub Codespace پس از اتمام کامل همه آپلودها."""
    # 0) ایجاد فایل پرچم برای اسکریپت میزبان Codespace (.devcontainer/codespace-host-daemon.sh)
    # که بیرون از داکر با `gh codespace stop` ماشین را به شکل مطمئن خاموش می‌کند
    try:
        STOP_FLAG_FILE.parent.mkdir(parents=True, exist_ok=True)
        STOP_FLAG_FILE.write_text("stop\n", encoding="utf-8")
    except Exception:
        pass

    custom_cmd = os.getenv("SHUTDOWN_COMMAND", "").strip()
    if custom_cmd:
        try:
            subprocess.Popen(custom_cmd, shell=True)
            return
        except Exception:
            pass

    codespace_name = os.getenv("CODESPACE_NAME", "").strip()
    gh_token = (
        os.getenv("CODESPACE_GH_TOKEN")
        or os.getenv("GH_PAT")
        or os.getenv("GITHUB_TOKEN")
        or os.getenv("GH_TOKEN")
        or ""
    ).strip()

    if codespace_name:
        # 1) تلاش با GitHub CLI در صورت وجود داخل محیط
        try:
            subprocess.run(
                ["gh", "codespace", "stop", "-c", codespace_name],
                timeout=30,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=True,
            )
            return
        except Exception:
            pass

        # 2) تلاش مستقیم با GitHub REST API برای توقف Codespace
        if gh_token:
            try:
                req = urllib.request.Request(
                    f"https://api.github.com/user/codespaces/{codespace_name}/stop",
                    method="POST",
                    headers={
                        "Authorization": f"Bearer {gh_token}",
                        "Accept": "application/vnd.github+json",
                        "User-Agent": "skyroom-recorder",
                    },
                )
                with urllib.request.urlopen(req, timeout=20):
                    return
            except Exception:
                pass

    # 3) خروج تمیز از سرویس (در داکر یا سرور محلی)
    try:
        os.kill(os.getpid(), signal.SIGTERM)
    except Exception:
        os._exit(0)


class TelegramBotController:
    """ربات تلگرام داخلی برای کنترل امن سرور (/off, /stop, /status)."""

    def __init__(
        self,
        manager,
        shutdown_cb: Optional[Callable[[str], Awaitable[dict]]] = None,
        runtime_info_cb: Optional[Callable[[], dict]] = None,
    ) -> None:
        self.manager = manager
        self.shutdown_cb = shutdown_cb
        self.runtime_info_cb = runtime_info_cb
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._offset: int = 0
        self._shutting_down: bool = False

    def start(self) -> None:
        if not is_telegram_configured():
            return
        if os.getenv("TELEGRAM_BOT_POLLING", "true").lower() in ("0", "false", "no"):
            return
        self._task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass

    def _fetch_updates_sync(self, token: str, offset: int) -> list:
        conn = http.client.HTTPSConnection("api.telegram.org", timeout=35)
        try:
            path = f"/bot{token}/getUpdates?timeout=25&allowed_updates=%5B%22message%22%5D"
            if offset > 0:
                path += f"&offset={offset}"
            conn.request("GET", path)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="ignore")
            if resp.status != 200 or not raw:
                return []
            data = json.loads(raw)
            if not data.get("ok"):
                return []
            return data.get("result", [])
        finally:
            conn.close()

    async def _poll_loop(self) -> None:
        token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        allowed_ids = _parse_allowed_chat_ids()

        # رد کردن پیام‌های قدیمی قبل از بالا آمدن سرور
        try:
            initial = await asyncio.to_thread(self._fetch_updates_sync, token, 0)
            if initial:
                self._offset = initial[-1]["update_id"] + 1
        except Exception:
            pass

        while not self._stop_event.is_set():
            try:
                updates = await asyncio.to_thread(
                    self._fetch_updates_sync, token, self._offset
                )
                for upd in updates:
                    self._offset = max(self._offset, upd.get("update_id", 0) + 1)
                    msg = upd.get("message") or {}
                    chat_id = str((msg.get("chat") or {}).get("id", ""))
                    from_id = str((msg.get("from") or {}).get("id", ""))
                    if allowed_ids and chat_id not in allowed_ids and from_id not in allowed_ids:
                        continue
                    text = (msg.get("text") or "").strip()
                    if not text:
                        continue
                    await self._handle_command(text)
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5)

    async def _handle_command(self, text: str) -> None:
        cmd = text.split()[0].lower().split("@")[0]

        if cmd in ("/status", "وضعیت", "status"):
            active = [
                s for s in self.manager.get_sessions()
                if s.get("status") in ("starting", "recording", "reconnecting", "stopping")
            ]
            pending = get_pending_uploads_count()
            lines = [
                "📊 وضعیت سرور ضبط اسکایروم:",
                f"• جلسات فعال: {len(active)}",
                f"• آپلودهای در صف/در حال ارسال: {pending}",
            ]
            if self.runtime_info_cb:
                rt_info = self.runtime_info_cb()
                rem_min = max(0, int(rt_info.get("remaining_seconds", 0) // 60))
                lines.append(f"• ⏱ باقی‌مانده تا خاموشی خودکار Codespace: حدود {rem_min} دقیقه")
            for s in active:
                dur = s.get("duration_minutes")
                dur_txt = f" | تایمر: {dur} دقیقه" if dur else ""
                lines.append(f"  - {s.get('title')}{dur_txt} ({s.get('status_message', s.get('status'))})")
            await asyncio.to_thread(send_telegram_notification, "\n".join(lines))
            return

        if cmd in ("/stop", "توقف"):
            await asyncio.to_thread(
                send_telegram_notification,
                "⏳ در حال توقف همه ضبط‌های فعال و ارسال کامل فایل‌ها...",
            )
            stopped_count = await self.manager.stop_all_sessions(
                reason="توقف از طریق ربات تلگرام"
            )
            await asyncio.to_thread(wait_all_uploads)
            await asyncio.to_thread(
                send_telegram_notification,
                f"✅ {stopped_count} جلسه متوقف شد و همه ویدیوها (آروان) و ویس‌ها ارسال شدند.",
            )
            return

        if cmd in ("/off", "off", "خاموش", "/shutdown"):
            if self._shutting_down:
                await asyncio.to_thread(
                    send_telegram_notification,
                    "⏳ فرآیند توقف ضبط‌ها و ارسال فایل‌ها قبل از خاموشی از قبل در حال اجراست...",
                )
                return
            self._shutting_down = True
            try:
                if self.shutdown_cb is not None:
                    await self.shutdown_cb("دستور /off از تلگرام")
                else:
                    await asyncio.to_thread(
                        send_telegram_notification,
                        "🛑 دستور خاموش کردن سرور دریافت شد.\n"
                        "⏳ ابتدا همه ضبط‌های در حال اجرا متوقف، ذخیره و به‌طور کامل ارسال می‌شوند؛ سپس سرور خاموش خواهد شد...",
                    )
                    await self.manager.stop_all_sessions(
                        reason="خاموش کردن امن سرور از تلگرام"
                    )
                    await asyncio.to_thread(wait_all_uploads)
                    await asyncio.to_thread(
                        send_telegram_notification,
                        "✅ همه ویدیوها (لینک آروان) و ویس‌های در حال ضبط با موفقیت ارسال شدند.\n"
                        "🔌 سرور اکنون خاموش می‌شود.",
                    )
                    await asyncio.sleep(1.5)
                    await asyncio.to_thread(trigger_server_poweroff)
            finally:
                self._shutting_down = False
