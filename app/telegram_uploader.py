import http.client
import json
import math
import os
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.parse
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Callable, List, Optional, Set

# محدودیت حجم تلگرام (فقط برای ویس/صوت؛ ویدیوها بدون محدودیت روی ابر آروان آپلود می‌شوند)
MAX_VOICE_BYTES = 48 * 1024 * 1024
AUDIO_EXTENSIONS = {".mp3", ".m4a", ".ogg", ".wav"}

_UPLOAD_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="uploader")
_ACTIVE_FUTURES_LOCK = threading.Lock()
_ACTIVE_FUTURES: Set[Future] = set()
_UPLOAD_STATE_LOCK = threading.Lock()
_IN_FLIGHT_FILES: Set[str] = set()


def is_telegram_configured() -> bool:
    return bool(
        os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        and os.getenv("TELEGRAM_CHAT_ID", "").strip()
    )


def _is_arvan_configured() -> bool:
    return bool(
        os.getenv("ARVAN_ENDPOINT", "").strip()
        and os.getenv("ARVAN_BUCKET", "").strip()
        and os.getenv("ARVAN_ACCESS_KEY", "").strip()
        and os.getenv("ARVAN_SECRET_KEY", "").strip()
    )


def _load_uploaded_marker(session_dir: Path) -> Set[str]:
    marker_file = session_dir / ".uploaded.json"
    if not marker_file.exists():
        return set()
    try:
        data = json.loads(marker_file.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return set(str(x) for x in data)
    except Exception:
        pass
    return set()


def _mark_file_uploaded(file_path: Path) -> None:
    session_dir = file_path.parent
    marker_file = session_dir / ".uploaded.json"
    with _UPLOAD_STATE_LOCK:
        uploaded = _load_uploaded_marker(session_dir)
        uploaded.add(file_path.name)
        tmp = marker_file.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(sorted(uploaded), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(marker_file)


def is_file_already_uploaded(file_path: Path) -> bool:
    with _UPLOAD_STATE_LOCK:
        return file_path.name in _load_uploaded_marker(file_path.parent)


def _send_telegram_text(text: str, retries: int = 3) -> dict:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    thread_id = os.getenv("TELEGRAM_THREAD_ID", "").strip()

    payload = {
        "chat_id": chat_id,
        "text": text[:4000],
        "disable_web_page_preview": False,
    }
    if thread_id:
        payload["message_thread_id"] = int(thread_id)

    body_bytes = json.dumps(payload).encode("utf-8")
    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        conn = http.client.HTTPSConnection("api.telegram.org", timeout=60)
        try:
            conn.request(
                "POST",
                f"/bot{token}/sendMessage",
                body=body_bytes,
                headers={"Content-Type": "application/json"},
            )
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", errors="ignore")
            data = json.loads(raw) if raw else {}
            if resp.status == 200 and data.get("ok"):
                return data
            last_err = RuntimeError(data.get("description") or f"HTTP {resp.status}")
        except Exception as exc:
            last_err = exc
        finally:
            conn.close()
        if attempt < retries:
            time.sleep(2 * attempt)
    raise last_err or RuntimeError("Failed to send Telegram message")


def send_telegram_notification(
    text: str, log_cb: Optional[Callable[[str], None]] = None
) -> bool:
    if not is_telegram_configured():
        return False
    try:
        _send_telegram_text(text)
        return True
    except Exception as exc:
        if log_cb:
            log_cb(f"⚠️ خطا در ارسال پیام تلگرام: {exc}")
        return False


def _upload_video_to_arvan_and_notify(
    file_path: Path,
    caption_prefix: str = "",
    log_cb: Optional[Callable[[str], None]] = None,
) -> bool:
    raw_ep = os.getenv("ARVAN_ENDPOINT", "").strip()
    endpoint_host = raw_ep.replace("https://", "").replace("http://", "").strip("/")
    bucket = os.getenv("ARVAN_BUCKET", "").strip().strip("/")
    access_key = os.getenv("ARVAN_ACCESS_KEY", "").strip()
    secret_key = os.getenv("ARVAN_SECRET_KEY", "").strip()

    size_mb = round(file_path.stat().st_size / (1024 * 1024), 1)
    if log_cb:
        log_cb(f"☁️ در حال آپلود ویدیو روی ابر آروان ({file_path.name} - {size_mb} MB)...")

    # نام یکتا با پیشوند شناسه جلسه تا فایل‌های جلسات مختلف روی آروان روی هم بازنویسی نشوند
    remote_filename = f"{file_path.parent.name}_{file_path.name}"

    tmp_conf = Path(tempfile.mkstemp(prefix="arvan_rclone_", suffix=".conf")[1])
    try:
        tmp_conf.write_text(
            "[arvan]\n"
            "type = s3\n"
            "provider = Other\n"
            "env_auth = false\n"
            f"access_key_id = {access_key}\n"
            f"secret_access_key = {secret_key}\n"
            f"endpoint = https://{endpoint_host}\n"
            "acl = public-read\n",
            encoding="utf-8",
        )
        remote_target = f"arvan:{bucket}/{remote_filename}"
        subprocess.run(
            [
                "rclone",
                "--config", str(tmp_conf),
                "copyto",
                "--s3-acl", "public-read",
                "--retries", "5",
                "--low-level-retries", "10",
                "--retries-sleep", "5s",
                "--s3-upload-concurrency", "4",
                "--s3-chunk-size", "16M",
                str(file_path),
                remote_target,
            ],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=3600,
        )

        quoted_name = urllib.parse.quote(remote_filename)
        direct_url = f"https://{bucket}.{endpoint_host}/{quoted_name}"
        label = caption_prefix or file_path.stem
        msg = (
            f"🎬 ویدیوی کلاس: {label}\n"
            f"📦 حجم فایل: {size_mb} MB\n"
            f"🇮🇷 لینک مستقیم تماشا و دانلود (ابر آروان):\n{direct_url}"
        )
        _send_telegram_text(msg)
        if log_cb:
            log_cb(f"✅ ویدیو روی ابر آروان آپلود شد و لینکش به تلگرام ارسال شد: {file_path.name}")
        return True
    except subprocess.CalledProcessError as exc:
        err = (exc.stderr or exc.stdout or str(exc))[-300:].strip()
        if log_cb:
            log_cb(f"❌ خطا در آپلود ابر آروان ({file_path.name}): {err}")
        return False
    except Exception as exc:
        if log_cb:
            log_cb(f"❌ خطا در آپلود ابر آروان ({file_path.name}): {exc}")
        return False
    finally:
        tmp_conf.unlink(missing_ok=True)


def _get_duration_seconds(file_path: Path) -> float:
    try:
        out = subprocess.check_output(
            [
                "ffprobe",
                "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                str(file_path),
            ],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=20,
        ).strip()
        return float(out)
    except Exception:
        return 0.0


def _split_media_strict(
    file_path: Path,
    tmp_dir: Path,
    max_bytes: int = MAX_VOICE_BYTES,
    depth: int = 0,
) -> List[Path]:
    """فایل صوتی (یا ویدیوی fallback) را طوری تقسیم می‌کند که هر تکه قطعا <= max_bytes باشد."""
    size = file_path.stat().st_size
    if size <= max_bytes or depth >= 4:
        return [file_path]

    duration = _get_duration_seconds(file_path)
    # هدف‌گذاری ~44 مگابایت برای هر تکه تا حاشیه امن زیر 48 مگابایت حفظ شود
    target_chunk_bytes = int(max_bytes * 0.90)
    num_chunks = max(2, math.ceil(size / target_chunk_bytes))
    seg_time = max(15, int(duration / num_chunks)) if duration > 0 else 600

    ext = file_path.suffix.lower()
    sub_dir = tmp_dir / f"d{depth}_{uuid.uuid4().hex[:6]}"
    sub_dir.mkdir(parents=True, exist_ok=True)
    pattern = str(sub_dir / f"{file_path.stem}_p%03d{ext}")

    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel", "error",
        "-i", str(file_path),
        "-c", "copy",
        "-map", "0",
        "-f", "segment",
        "-segment_time", str(seg_time),
        "-reset_timestamps", "1",
    ]
    if ext == ".mp4":
        cmd += ["-segment_format_options", "movflags=+faststart"]
    cmd.append(pattern)

    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    raw_chunks = sorted(sub_dir.glob(f"{file_path.stem}_p*{ext}"))
    if not raw_chunks:
        return [file_path]

    # بررسی تک‌تک تکه‌ها؛ اگر تکه‌ای به دلیل VBR هنوز بالای 48MB بود، مجدد نصفش کن
    verified_chunks: List[Path] = []
    for chunk in raw_chunks:
        if chunk.stat().st_size > max_bytes and len(raw_chunks) > 1:
            verified_chunks.extend(
                _split_media_strict(chunk, tmp_dir, max_bytes=max_bytes, depth=depth + 1)
            )
        else:
            verified_chunks.append(chunk)
    return verified_chunks


def _post_multipart_file(
    token: str,
    method: str,
    field_name: str,
    file_path: Path,
    chat_id: str,
    caption: str,
    retries: int = 3,
) -> dict:
    boundary = f"----SkyroomRec{uuid.uuid4().hex}"
    fields = {
        "chat_id": chat_id,
        "caption": caption[:1000],
    }
    if method == "sendVideo":
        fields["supports_streaming"] = "true"
    tid = os.getenv("TELEGRAM_THREAD_ID", "").strip()
    if tid:
        fields["message_thread_id"] = tid

    parts_prefix = bytearray()
    for k, v in fields.items():
        parts_prefix.extend(f"--{boundary}\r\n".encode("utf-8"))
        parts_prefix.extend(
            f'Content-Disposition: form-data; name="{k}"\r\n\r\n'.encode("utf-8")
        )
        parts_prefix.extend(str(v).encode("utf-8"))
        parts_prefix.extend(b"\r\n")

    filename = file_path.name.replace('"', "")
    parts_prefix.extend(f"--{boundary}\r\n".encode("utf-8"))
    parts_prefix.extend(
        f'Content-Disposition: form-data; name="{field_name}"; filename="{filename}"\r\n'.encode(
            "utf-8"
        )
    )
    parts_prefix.extend(b"Content-Type: application/octet-stream\r\n\r\n")

    suffix = f"\r\n--{boundary}--\r\n".encode("utf-8")
    file_size = file_path.stat().st_size
    content_length = len(parts_prefix) + file_size + len(suffix)

    last_err: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        conn = http.client.HTTPSConnection("api.telegram.org", timeout=600)
        try:
            conn.putrequest("POST", f"/bot{token}/{method}")
            conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
            conn.putheader("Content-Length", str(content_length))
            conn.endheaders()

            conn.send(parts_prefix)
            with open(file_path, "rb") as fh:
                while True:
                    chunk = fh.read(256 * 1024)
                    if not chunk:
                        break
                    conn.send(chunk)
            conn.send(suffix)

            resp = conn.getresponse()
            body = resp.read().decode("utf-8", errors="ignore")
            data = json.loads(body) if body else {}
            if resp.status == 200 and data.get("ok"):
                return data
            last_err = RuntimeError(
                data.get("description") or f"HTTP {resp.status}: {body[:200]}"
            )
        except Exception as exc:
            last_err = exc
        finally:
            conn.close()
        if attempt < retries:
            time.sleep(3 * attempt)
    raise last_err or RuntimeError("Failed to upload file to Telegram")


def send_file_to_telegram(
    file_path: Path,
    caption_prefix: str = "",
    log_cb: Optional[Callable[[str], None]] = None,
) -> bool:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        if log_cb:
            log_cb("تلگرام تنظیم نشده (TELEGRAM_BOT_TOKEN یا TELEGRAM_CHAT_ID خالی است).")
        return False

    if not file_path.exists() or file_path.stat().st_size < 1024:
        return False

    is_audio = file_path.suffix.lower() in AUDIO_EXTENSIONS

    # ویدیو بدون هیچ محدودیت حجمی یکجا روی ابر آروان آپلود می‌شود و یک لینک در تلگرام ارسال می‌گردد
    if not is_audio:
        if _is_arvan_configured():
            return _upload_video_to_arvan_and_notify(file_path, caption_prefix, log_cb)
        if log_cb:
            log_cb("⚠️ تنظیمات ابر آروان کامل نیست؛ ویدیو با محدودیت تلگرام ارسال می‌شود.")

    # برای ویس (صوت): محدودیت حداکثر 48 مگابایت و ارسال پارت‌پارت در تلگرام
    method = "sendAudio" if is_audio else "sendVideo"
    field_name = "audio" if is_audio else "video"
    icon = "🎧" if is_audio else "🎬"
    label = caption_prefix or file_path.stem

    tmp_dir = Path(tempfile.mkdtemp(prefix="tg_split_"))
    try:
        chunks = _split_media_strict(file_path, tmp_dir, max_bytes=MAX_VOICE_BYTES)
        total = len(chunks)
        for idx, chunk in enumerate(chunks, start=1):
            chunk_size = chunk.stat().st_size
            if chunk_size > 49 * 1024 * 1024:
                if log_cb:
                    log_cb(
                        f"⚠️ حجم تکه {chunk.name} ({round(chunk_size / (1024*1024), 1)} MB) "
                        "از سقف تلگرام بیشتر است و ارسال نشد."
                    )
                return False
            cap = f"{icon} {label}" + (f" (پارت {idx} از {total})" if total > 1 else "")
            if log_cb:
                size_mb = round(chunk_size / (1024 * 1024), 1)
                log_cb(f"✈️ در حال ارسال به تلگرام: {chunk.name} ({size_mb} MB)...")
            _post_multipart_file(token, method, field_name, chunk, chat_id, cap)
        if log_cb:
            log_cb(f"✅ ارسال به تلگرام با موفقیت انجام شد: {file_path.name}")
        return True
    except Exception as exc:
        if log_cb:
            log_cb(f"❌ خطا در ارسال به تلگرام ({file_path.name}): {exc}")
        return False
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def upload_part_async(
    video_path: Optional[Path],
    audio_path: Optional[Path],
    caption_prefix: str,
    log_cb: Optional[Callable[[str], None]] = None,
) -> Optional[Future]:
    """آپلود ویس (حداکثر ۴۸ مگ پارت‌پارت در تلگرام) و ویدیو (یک لینک آروان) در صف قابل‌انتظار."""
    if not is_telegram_configured():
        return None
    if os.getenv("TELEGRAM_AUTO_SEND", "true").lower() in ("0", "false", "no"):
        return None

    delete_after = os.getenv("TELEGRAM_DELETE_AFTER_SEND", "false").lower() in (
        "1",
        "true",
        "yes",
    )

    def _try_claim(path: Path, force: bool = False) -> bool:
        key = str(path.resolve())
        with _UPLOAD_STATE_LOCK:
            if key in _IN_FLIGHT_FILES:
                return False
            if not force and path.name in _load_uploaded_marker(path.parent):
                return False
            _IN_FLIGHT_FILES.add(key)
            return True

    def _release(path: Path) -> None:
        key = str(path.resolve())
        with _UPLOAD_STATE_LOCK:
            _IN_FLIGHT_FILES.discard(key)

    def _worker() -> dict:
        result = {"audio_ok": False, "video_ok": False}
        if audio_path and audio_path.exists() and _try_claim(audio_path):
            try:
                ok_audio = send_file_to_telegram(audio_path, f"{caption_prefix} - صوت", log_cb)
                result["audio_ok"] = ok_audio
                if ok_audio:
                    _mark_file_uploaded(audio_path)
                    if delete_after:
                        audio_path.unlink(missing_ok=True)
            finally:
                _release(audio_path)
        if video_path and video_path.exists() and _try_claim(video_path):
            try:
                ok_video = send_file_to_telegram(video_path, f"{caption_prefix} - ویدیو", log_cb)
                result["video_ok"] = ok_video
                if ok_video:
                    _mark_file_uploaded(video_path)
                    if delete_after:
                        video_path.unlink(missing_ok=True)
            finally:
                _release(video_path)
        return result

    fut = _UPLOAD_EXECUTOR.submit(_worker)
    with _ACTIVE_FUTURES_LOCK:
        _ACTIVE_FUTURES.add(fut)

    def _on_done(f: Future) -> None:
        with _ACTIVE_FUTURES_LOCK:
            _ACTIVE_FUTURES.discard(f)

    fut.add_done_callback(_on_done)
    return fut


def get_pending_uploads_count() -> int:
    with _ACTIVE_FUTURES_LOCK:
        return sum(1 for f in _ACTIVE_FUTURES if not f.done())


def wait_all_uploads(timeout: Optional[float] = None) -> int:
    """تا پایان کامل همه آپلودهای در حال انجام یا داخل صف صبر می‌کند (برای خاموشی امن سرور)."""
    deadline = (time.monotonic() + timeout) if timeout is not None else None
    completed = 0
    while True:
        with _ACTIVE_FUTURES_LOCK:
            pending = [f for f in _ACTIVE_FUTURES if not f.done()]
        if not pending:
            return completed
        for f in pending:
            remaining = None
            if deadline is not None:
                remaining = max(0.1, deadline - time.monotonic())
                if remaining <= 0.1 and not f.done():
                    return completed
            try:
                f.result(timeout=remaining)
                completed += 1
            except Exception:
                completed += 1


def send_file_manual_async(
    file_path: Path,
    caption_prefix: str = "",
    log_cb: Optional[Callable[[str], None]] = None,
) -> Optional[Future]:
    """ارسال دستی فایل (ویدیو یا ویس) از پنل وب به تلگرام؛ همزمان از ارسال تکراری جلوگیری می‌کند."""
    if not is_telegram_configured():
        raise RuntimeError("تنظیمات تلگرام (TELEGRAM_BOT_TOKEN یا TELEGRAM_CHAT_ID) انجام نشده است.")
    key = str(file_path.resolve())
    with _UPLOAD_STATE_LOCK:
        if key in _IN_FLIGHT_FILES:
            return None
        _IN_FLIGHT_FILES.add(key)

    def _worker() -> bool:
        try:
            ok = send_file_to_telegram(file_path, caption_prefix, log_cb)
            if ok:
                _mark_file_uploaded(file_path)
            return ok
        finally:
            with _UPLOAD_STATE_LOCK:
                _IN_FLIGHT_FILES.discard(key)

    fut = _UPLOAD_EXECUTOR.submit(_worker)
    with _ACTIVE_FUTURES_LOCK:
        _ACTIVE_FUTURES.add(fut)

    def _on_done(f: Future) -> None:
        with _ACTIVE_FUTURES_LOCK:
            _ACTIVE_FUTURES.discard(f)

    fut.add_done_callback(_on_done)
    return fut
