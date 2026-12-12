import asyncio
from datetime import datetime, timezone
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import logging
import os
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import parse_qs, unquote, urlparse
import zipfile
from pathlib import Path, PurePosixPath
from zoneinfo import ZoneInfo

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ChatType
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

try:
    import psutil  # type: ignore
except ImportError:
    psutil = None

IST = ZoneInfo("Asia/Kolkata")

TOKEN = os.environ["BOT_TOKEN"]
ADMIN_ID = int(os.environ["ADMIN_ID"])
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data")).resolve()
PROJECTS_DIR = DATA_DIR / "projects"
DB_PATH = DATA_DIR / "manager.sqlite3"
LOG_DIR = DATA_DIR / "logs"

# Web & Child Bot URL / Proxy settings
WEB_HOST = os.environ.get("WEB_HOST", "0.0.0.0")
WEB_PORT = int(os.environ.get("PORT", os.environ.get("WEB_PORT", "8000")))
_RAW_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "http://Xenopias.railway.internal").strip().rstrip("/")
if _RAW_BASE_URL and not _RAW_BASE_URL.startswith(("http://", "https://")):
    _RAW_BASE_URL = "https://" + _RAW_BASE_URL
PUBLIC_BASE_URL = _RAW_BASE_URL

_ENV_PANEL_TOKEN = os.environ.get("PANEL_TOKEN", "").strip()
PANEL_TOKEN = _ENV_PANEL_TOKEN if _ENV_PANEL_TOKEN else secrets.token_urlsafe(24)
CHILD_PORT_START = int(os.environ.get("CHILD_PORT_START", "18100"))

# Alert & monitoring settings
MEM_ALERT_PERCENT = float(os.environ.get("MEM_ALERT_PERCENT", "85.0"))
MEM_ALERT_COOLDOWN_SEC = int(os.environ.get("MEM_ALERT_COOLDOWN_SEC", "900"))
MONITOR_INTERVAL_SEC = int(os.environ.get("MONITOR_INTERVAL_SEC", "30"))
RAILWAY_CYCLE_DAYS = int(os.environ.get("RAILWAY_CYCLE_DAYS", "30"))

for folder in (DATA_DIR, PROJECTS_DIR, LOG_DIR):
    folder.mkdir(parents=True, exist_ok=True)

MAX_UPLOAD = 20 * 1024 * 1024
MAX_TG_SEND_BYTES = 48 * 1024 * 1024
MAX_ZIP_TOTAL = 120 * 1024 * 1024
MAX_ZIP_FILES = 1000
MAX_LOG_BYTES = 2 * 1024 * 1024
MAX_LOG_LINES = 1000
MAX_EDIT_BYTES = 512 * 1024
PIP_TIMEOUT = 600
RESTART_DELAY = 5

SKIP_EXPORT_DIRS = {".venv", "venv", "__pycache__", ".git", ".pytest_cache", ".mypy_cache"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("host-manager")

if not _ENV_PANEL_TOKEN:
    logger.warning(
        "PANEL_TOKEN env var was not set; generated a random session token for web panel security."
    )

processes: dict[str, asyncio.subprocess.Process] = {}
child_ports: dict[str, int] = {}
watchers: dict[str, asyncio.Task] = {}
restart_counts: dict[str, int] = {}
stopping: set[str] = set()
upload_target: dict[int, str] = {}
restore_mode: set[int] = set()
monitor_task: asyncio.Task | None = None
web_server: ThreadingHTTPServer | None = None
MAIN_LOOP: asyncio.AbstractEventLoop | None = None
MAIN_APP: Application | None = None
last_mem_alert_ts: float = 0.0
MANAGER_BOOT_TS: float = time.time()


def db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    now = int(time.time())
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS bots (
                name TEXT PRIMARY KEY,
                entrypoint TEXT NOT NULL DEFAULT 'main.py',
                desired_state INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_name TEXT NOT NULL,
                event TEXT NOT NULL,
                created_at INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES('cycle_start_ts', ?)",
            (str(now),),
        )
        conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('reminded_day_25', '0')")
        conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('reminded_day_29', '0')")


def get_meta(key: str, default: str = "") -> str:
    with db() as conn:
        row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default


def set_meta(key: str, value: str):
    with db() as conn:
        conn.execute(
            """
            INSERT INTO meta(key, value) VALUES(?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, value),
        )


def get_cycle_info() -> dict:
    now = int(time.time())
    start_ts = int(get_meta("cycle_start_ts", str(now)))
    elapsed_seconds = max(0, now - start_ts)
    elapsed_days = elapsed_seconds // 86400
    current_day = elapsed_days + 1
    days_left = max(0, RAILWAY_CYCLE_DAYS - elapsed_days)
    start_dt = datetime.fromtimestamp(start_ts, tz=timezone.utc).astimezone(IST)
    start_str = start_dt.strftime("%d %b %Y, %I:%M %p IST")
    return {
        "start_ts": start_ts,
        "start_str": start_str,
        "elapsed_days": elapsed_days,
        "current_day": current_day,
        "days_left": days_left,
    }


def format_duration(seconds: float) -> str:
    sec = max(0, int(seconds))
    days, rem = divmod(sec, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if mins:
        parts.append(f"{mins}m")
    parts.append(f"{secs}s")
    return " ".join(parts)


def format_bytes(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024.0 or unit == "GB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024.0
    return f"{num_bytes} B"


def _read_int_file(path: Path) -> int | None:
    try:
        raw = path.read_text(encoding="utf-8", errors="replace").strip()
        if not raw or raw == "max":
            return None
        return int(raw)
    except (OSError, ValueError):
        return None


def _get_cgroup_memory_mb() -> tuple[float | None, float | None]:
    v2_current = _read_int_file(Path("/sys/fs/cgroup/memory.current"))
    v2_max = _read_int_file(Path("/sys/fs/cgroup/memory.max"))
    if v2_current is not None:
        used_mb = v2_current / (1024 * 1024)
        if v2_max is not None and 0 < v2_max < (1024**4):
            return used_mb, v2_max / (1024 * 1024)
        return used_mb, None

    v1_current = _read_int_file(Path("/sys/fs/cgroup/memory/memory.usage_in_bytes"))
    v1_limit = _read_int_file(Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
    if v1_current is not None:
        used_mb = v1_current / (1024 * 1024)
        if v1_limit is not None and 0 < v1_limit < (1024**4):
            return used_mb, v1_limit / (1024 * 1024)
        return used_mb, None

    return None, None


def get_system_metrics() -> dict:
    disk = shutil.disk_usage(DATA_DIR)
    disk_used_mb = (disk.total - disk.free) / (1024 * 1024)
    disk_total_mb = disk.total / (1024 * 1024)
    disk_pct = ((disk.total - disk.free) / disk.total * 100) if disk.total else 0.0

    cpu_pct = None
    ram_used_mb = None
    ram_total_mb = None
    ram_pct = None

    if psutil is not None:
        cpu_pct = float(psutil.cpu_percent(interval=None))
    else:
        try:
            load1, _, _ = os.getloadavg()
            cores = os.cpu_count() or 1
            cpu_pct = min(100.0, round((load1 / cores) * 100, 1))
        except OSError:
            pass

    cg_used_mb, cg_limit_mb = _get_cgroup_memory_mb()
    if cg_used_mb is not None and cg_limit_mb is not None and cg_limit_mb > 0:
        ram_used_mb = cg_used_mb
        ram_total_mb = cg_limit_mb
        ram_pct = (ram_used_mb / ram_total_mb) * 100
    else:
        meminfo_path = Path("/proc/meminfo")
        if meminfo_path.exists():
            info: dict[str, int] = {}
            for line in meminfo_path.read_text(encoding="utf-8", errors="replace").splitlines():
                parts = line.split(":", 1)
                if len(parts) == 2:
                    key = parts[0].strip()
                    val_kb = "".join(ch for ch in parts[1] if ch.isdigit())
                    if val_kb:
                        info[key] = int(val_kb)
            total_kb = info.get("MemTotal", 0)
            avail_kb = info.get("MemAvailable", info.get("MemFree", 0))
            if total_kb > 0:
                ram_total_mb = total_kb / 1024
                ram_used_mb = max(0, total_kb - avail_kb) / 1024
                ram_pct = (ram_used_mb / ram_total_mb) * 100
        elif psutil is not None:
            vm = psutil.virtual_memory()
            ram_total_mb = vm.total / (1024 * 1024)
            ram_used_mb = (vm.total - vm.available) / (1024 * 1024)
            ram_pct = float(vm.percent)

        if cg_used_mb is not None and ram_used_mb is None:
            ram_used_mb = cg_used_mb

    return {
        "cpu_pct": cpu_pct,
        "ram_used_mb": ram_used_mb,
        "ram_total_mb": ram_total_mb,
        "ram_pct": ram_pct,
        "disk_used_mb": disk_used_mb,
        "disk_total_mb": disk_total_mb,
        "disk_pct": disk_pct,
    }


def build_metrics_text() -> str:
    m = get_system_metrics()
    c = get_cycle_info()
    rows = all_bots()
    active = sum(1 for _, p in processes.items() if p.returncode is None)

    cpu_line = f"⚡ **CPU:** `{m['cpu_pct']:.1f}%`" if m["cpu_pct"] is not None else "⚡ **CPU:** `N/A (install psutil)`"
    if m["ram_pct"] is not None and m["ram_used_mb"] is not None and m["ram_total_mb"] is not None:
        ram_line = (
            f"🧠 **RAM / Memory:** `{m['ram_used_mb']:.0f} MB / {m['ram_total_mb']:.0f} MB` "
            f"(`{m['ram_pct']:.1f}%`)"
        )
    elif m["ram_used_mb"] is not None:
        ram_line = f"🧠 **RAM / Memory Used:** `{m['ram_used_mb']:.0f} MB`"
    else:
        ram_line = "🧠 **RAM / Memory:** `N/A`"

    disk_line = (
        f"💾 **Disk ({DATA_DIR}):** `{m['disk_used_mb']:.0f} MB / {m['disk_total_mb']:.0f} MB` "
        f"(`{m['disk_pct']:.1f}%`)"
    )

    return (
        "📈 **System & Hosting Metrics**\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"{cpu_line}\n"
        f"{ram_line}\n"
        f"{disk_line}\n"
        f"🤖 **Bots:** `{active}` running / `{len(rows)}` total\n"
        f"⏱️ **Manager Uptime:** `{format_duration(time.time() - MANAGER_BOOT_TS)}`\n"
        f"📅 **Start Date:** `{c['start_str']}`\n"
        f"⏳ **Cycle Progress:** Day `{c['current_day']}` (`{c['elapsed_days']}`d passed, `{c['days_left']}`d left in {RAILWAY_CYCLE_DAYS}d cycle)\n"
        f"🚨 **Memory Alert Threshold:** `{MEM_ALERT_PERCENT:.0f}%`"
    )


def main_menu_keyboard() -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton("📊 Status & Metrics", callback_data="menu:metrics"),
            InlineKeyboardButton("🤖 My Bots", callback_data="menu:list"),
        ],
        [
            InlineKeyboardButton("📦 Export All Data", callback_data="action:alldata"),
            InlineKeyboardButton("📥 Restore DB / ZIP", callback_data="action:restore_prompt"),
        ],
        [
            InlineKeyboardButton("📅 Start Date & Expiry", callback_data="menu:cycle"),
            InlineKeyboardButton("🔄 Reset Cycle Date", callback_data="action:reset_cycle"),
        ],
        [
            InlineKeyboardButton("📖 Help & Commands", callback_data="menu:help"),
        ],
    ]
    if PUBLIC_BASE_URL.startswith(("http://", "https://")) and ".railway.internal" not in PUBLIC_BASE_URL:
        rows.insert(0, [InlineKeyboardButton("🌐 Visit Web Panel", url=PUBLIC_BASE_URL)])
    return InlineKeyboardMarkup(rows)


def event(name: str, message: str):
    with db() as conn:
        conn.execute(
            "INSERT INTO events(bot_name,event,created_at) VALUES(?,?,?)",
            (name, message[:500], int(time.time())),
        )


def get_bot(name: str):
    with db() as conn:
        return conn.execute("SELECT * FROM bots WHERE name=?", (name,)).fetchone()


def all_bots():
    with db() as conn:
        return conn.execute("SELECT * FROM bots ORDER BY name").fetchall()


def recent_events(limit: int = 30):
    with db() as conn:
        return conn.execute(
            "SELECT id, bot_name, event, created_at FROM events ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()


def valid_name(name: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9_-]{1,32}", name))


def bot_dir(name: str) -> Path:
    if not valid_name(name):
        raise ValueError("Invalid project name. Use letters, numbers, _ or - (max 32).")
    path = (PROJECTS_DIR / name).resolve()
    if path.parent != PROJECTS_DIR:
        raise ValueError("Invalid project path.")
    return path


def project_file(name: str, relative: str) -> Path:
    base = bot_dir(name)
    rel = PurePosixPath(relative.strip().lstrip("/"))
    if not rel.parts or any(p in ("..", "") for p in rel.parts):
        raise ValueError("Invalid file path.")
    result = (base / Path(*rel.parts)).resolve()
    if base not in result.parents:
        raise ValueError("Path escapes project directory.")
    return result


def list_project_files(name: str) -> list[dict]:
    base = bot_dir(name)
    if not base.exists():
        return []
    items = []
    for root, dirs, files in os.walk(base):
        dirs[:] = sorted([d for d in dirs if d not in SKIP_EXPORT_DIRS])
        root_path = Path(root)
        for d in dirs:
            dpath = root_path / d
            rel = dpath.relative_to(base).as_posix()
            items.append({"path": rel, "type": "dir", "size": 0, "size_str": "-"})
        for f in sorted(files):
            fpath = root_path / f
            if not fpath.is_file():
                continue
            rel = fpath.relative_to(base).as_posix()
            sz = fpath.stat().st_size
            items.append({"path": rel, "type": "file", "size": sz, "size_str": format_bytes(sz)})
    return items


def delete_project_item(name: str, relative: str) -> tuple[bool, str]:
    target = project_file(name, relative)
    if not target.exists() and not target.is_symlink():
        return False, f"Not found: {relative}"
    if target.is_dir() and not target.is_symlink():
        shutil.rmtree(target)
        event(name, f"deleted folder {relative}")
        return True, f"🗑️ Folder deleted: `{relative}`"
    target.unlink()
    event(name, f"deleted file {relative}")
    return True, f"🗑️ File deleted: `{relative}`"


def wipe_project_contents(name: str) -> int:
    base = bot_dir(name)
    base.mkdir(parents=True, exist_ok=True)
    removed = 0
    for item in base.iterdir():
        if item.is_dir() and not item.is_symlink():
            shutil.rmtree(item, ignore_errors=True)
        else:
            item.unlink(missing_ok=True)
        removed += 1
    event(name, f"wiped project folder ({removed} entries)")
    return removed


def child_bot_url(name: str) -> str:
    return f"{PUBLIC_BASE_URL}/proxy/{name}/"


def allocate_child_port(name: str) -> int:
    used = {p for k, p in child_ports.items() if k != name}
    port = CHILD_PORT_START
    while port < 65000:
        if port not in used and port != WEB_PORT:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                try:
                    s.bind(("127.0.0.1", port))
                    child_ports[name] = port
                    return port
                except OSError:
                    pass
        port += 1
    raise RuntimeError("No free local port available for child bot.")


def read_log_tail(name: str, lines: int = 80) -> str:
    if not valid_name(name):
        return "Invalid project name."
    path = LOG_DIR / f"{name}.log"
    if not path.exists():
        return "(no logs yet)"
    data = path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:]
    return "\n".join(data) or "(empty log)"


async def reply(update: Update, text: str, reply_markup=None, parse_mode="Markdown"):
    if update.effective_message:
        await update.effective_message.reply_text(
            text, reply_markup=reply_markup, parse_mode=parse_mode
        )


async def admin_only(update: Update) -> bool:
    user = update.effective_user
    chat = update.effective_chat
    if not user or user.id != ADMIN_ID or not chat or chat.type != ChatType.PRIVATE:
        if update.effective_message:
            await update.effective_message.reply_text("⛔ Admin-only private command.")
        return False
    return True


async def notify(app: Application, text: str):
    for offset in range(0, len(text), 3500):
        try:
            await app.bot.send_message(ADMIN_ID, text[offset : offset + 3500])
        except Exception:
            logger.exception("Could not send Telegram notification")


def append_log(name: str, text: str):
    path = LOG_DIR / f"{name}.log"
    with path.open("a", encoding="utf-8", errors="replace") as f:
        f.write(text)
        if not text.endswith("\n"):
            f.write("\n")
    try:
        if path.stat().st_size > MAX_LOG_BYTES:
            data = path.read_bytes()[-MAX_LOG_BYTES // 2 :]
            path.write_bytes(data)
    except OSError:
        pass


async def pip_install(name: str, directory: Path):
    """Install requirements directly into the main Python environment (shared across bots)."""
    req = directory / "requirements.txt"
    if not req.exists():
        return True, "No requirements.txt found; using main environment packages."

    legacy_venv = directory / ".venv"
    if legacy_venv.exists():
        shutil.rmtree(legacy_venv, ignore_errors=True)

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "pip",
        "install",
        "--no-cache-dir",
        "--disable-pip-version-check",
        "--upgrade-strategy",
        "only-if-needed",
        "-r",
        str(req),
        cwd=str(directory),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=PIP_TIMEOUT)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return False, "pip install timed out after 10 minutes."
    output = out.decode(errors="replace")
    append_log(name, "\n[main-env dependency installation]\n" + output)
    return proc.returncode == 0, output[-5000:]


def load_env_file(name: str) -> dict[str, str]:
    path = bot_dir(name) / ".env"
    result = {}
    if not path.exists():
        return result
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            result[key] = value
    return result


async def launch_process(app: Application, name: str, announce=True):
    row = get_bot(name)
    if not row:
        return False, f"Project '{name}' does not exist."
    if name in processes and processes[name].returncode is None:
        return True, f"'{name}' is already running."

    directory = bot_dir(name)
    entry = row["entrypoint"]
    try:
        script = project_file(name, entry)
    except ValueError as exc:
        return False, str(exc)
    if not script.is_file() or script.suffix.lower() != ".py":
        return False, f"Entrypoint not found or not a .py file: {entry}"

    ok, pip_output = await pip_install(name, directory)
    if not ok:
        event(name, "dependency installation failed")
        return False, "❌ Dependency installation failed:\n" + pip_output

    try:
        assigned_port = allocate_child_port(name)
    except RuntimeError as exc:
        return False, f"❌ Port allocation failed: {exc}"

    bot_proxy_url = child_bot_url(name)
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(directory),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": str(directory),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "BOT_NAME": name,
        "BOT_PORT": str(assigned_port),
        "PORT": str(assigned_port),
        "BOT_URL": bot_proxy_url,
        "WEBHOOK_URL": bot_proxy_url,
    }
    env.update(load_env_file(name))
    log_path = LOG_DIR / f"{name}.log"
    log_handle = log_path.open("a", encoding="utf-8", errors="replace")
    log_handle.write(
        f"\n\n===== START {time.strftime('%Y-%m-%d %H:%M:%S')} (port={assigned_port}, url={bot_proxy_url}) =====\n"
    )
    log_handle.flush()
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-B",
            str(script),
            cwd=str(directory),
            env=env,
            stdout=log_handle,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
    except Exception as exc:
        log_handle.close()
        return False, f"Could not start process: {exc}"
    processes[name] = proc
    event(name, f"started pid={proc.pid} port={assigned_port}")
    watchers[name] = asyncio.create_task(watch_process(app, name, proc, log_handle))
    if announce:
        await notify(
            app,
            f"🟢 '{name}' started (PID {proc.pid}, port {assigned_port}).\n🌐 URL: {bot_proxy_url}",
        )
    return True, f"🟢 Started '{name}' (PID {proc.pid}). URL: {bot_proxy_url}"


async def watch_process(app: Application, name: str, proc, log_handle):
    try:
        code = await proc.wait()
    finally:
        try:
            log_handle.close()
        except Exception:
            pass

    if processes.get(name) is proc:
        processes.pop(name, None)
    if name in stopping:
        return

    event(name, f"process exited code={code}")
    await notify(app, f"⚠️ '{name}' stopped (exit code {code}).")

    row = get_bot(name)
    if row and row["desired_state"] == 1:
        count = restart_counts.get(name, 0) + 1
        restart_counts[name] = count
        if count <= 5:
            delay = min(RESTART_DELAY * count, 60)
            await notify(app, f"♻️ Restarting '{name}' in {delay}s (attempt {count}/5).")
            await asyncio.sleep(delay)
            if get_bot(name) and get_bot(name)["desired_state"] == 1 and name not in stopping:
                await launch_process(app, name)
        else:
            with db() as conn:
                conn.execute(
                    "UPDATE bots SET desired_state=0, updated_at=? WHERE name=?",
                    (int(time.time()), name),
                )
            await notify(
                app,
                f"🛑 Auto-restart limit reached for '{name}'. Disabled until manually started.",
            )


async def stop_process(name: str, preserve_desired: bool = False):
    proc = processes.get(name)
    stopping.add(name)
    if not preserve_desired:
        with db() as conn:
            conn.execute(
                "UPDATE bots SET desired_state=0, updated_at=? WHERE name=?",
                (int(time.time()), name),
            )
    if not proc or proc.returncode is not None:
        processes.pop(name, None)
        stopping.discard(name)
        return "Project is not currently running."
    try:
        if os.name != "nt":
            os.killpg(proc.pid, signal.SIGTERM)
        else:
            proc.terminate()
        await asyncio.wait_for(proc.wait(), timeout=10)
    except asyncio.TimeoutError:
        try:
            if os.name != "nt":
                os.killpg(proc.pid, signal.SIGKILL)
            else:
                proc.kill()
        except ProcessLookupError:
            pass
        await proc.wait()
    except ProcessLookupError:
        pass
    processes.pop(name, None)
    task = watchers.pop(name, None)
    if task and task is not asyncio.current_task():
        task.cancel()
    stopping.discard(name)
    event(name, "stopped by admin")
    return f"🛑 '{name}' stopped."


async def start_bot_action(name: str) -> tuple[bool, str]:
    if not MAIN_APP or not valid_name(name) or not get_bot(name):
        return False, "Project not found."
    with db() as conn:
        conn.execute(
            "UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
            (int(time.time()), name),
        )
    restart_counts[name] = 0
    return await launch_process(MAIN_APP, name)


async def restart_bot_action(name: str) -> tuple[bool, str]:
    if not MAIN_APP or not valid_name(name) or not get_bot(name):
        return False, "Project not found."
    await stop_process(name)
    with db() as conn:
        conn.execute(
            "UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
            (int(time.time()), name),
        )
    restart_counts[name] = 0
    return await launch_process(MAIN_APP, name)


def run_coro_sync(coro, timeout: float = 120.0):
    if MAIN_LOOP is None or MAIN_LOOP.is_closed():
        raise RuntimeError("Event loop is not ready.")
    fut = asyncio.run_coroutine_threadsafe(coro, MAIN_LOOP)
    return fut.result(timeout=timeout)


def get_dashboard_snapshot() -> dict:
    m = get_system_metrics()
    c = get_cycle_info()
    bots_list = []
    for row in all_bots():
        bname = row["name"]
        proc = processes.get(bname)
        running = bool(proc and proc.returncode is None)
        files = list_project_files(bname)
        bots_list.append(
            {
                "name": bname,
                "entrypoint": row["entrypoint"],
                "desired_state": int(row["desired_state"]),
                "running": running,
                "pid": proc.pid if running and proc else None,
                "port": child_ports.get(bname),
                "url": child_bot_url(bname),
                "file_count": sum(1 for x in files if x["type"] == "file"),
            }
        )
    ev_list = [
        {
            "id": r["id"],
            "bot_name": r["bot_name"],
            "event": r["event"],
            "created_at": datetime.fromtimestamp(r["created_at"], tz=timezone.utc)
            .astimezone(IST)
            .strftime("%d %b %I:%M:%S %p"),
        }
        for r in recent_events(30)
    ]
    return {
        "metrics": m,
        "cycle": c,
        "uptime": format_duration(time.time() - MANAGER_BOOT_TS),
        "public_base_url": PUBLIC_BASE_URL,
        "auth_required": True,
        "bots": bots_list,
        "events": ev_list,
    }


LOGIN_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Panel Login — Xenopias</title>
<style>
  body {
    margin: 0; font-family: Inter, system-ui, sans-serif;
    background: radial-gradient(circle at top, #162044 0%, #090d1a 70%); color: #eef2ff;
    display: flex; align-items: center; justify-content: center; min-height: 100vh; padding: 16px;
  }
  .box {
    width: 100%; max-width: 390px; background: rgba(18, 25, 49, 0.92);
    border: 1px solid #2b3a6e; border-radius: 16px; padding: 28px;
    box-shadow: 0 20px 50px rgba(0, 0, 0, 0.5);
  }
  h2 { margin: 0 0 8px; font-size: 1.3rem; }
  p { margin: 0 0 18px; color: #94a3b8; font-size: 0.88rem; }
  input {
    width: 100%; padding: 11px 13px; border-radius: 10px; border: 1px solid #2b3a6e;
    background: #070b16; color: #eef2ff; font-size: 0.95rem; margin-bottom: 14px;
    box-sizing: border-box; outline: none;
  }
  input:focus { border-color: #38bdf8; }
  button {
    width: 100%; padding: 11px 14px; border-radius: 10px; border: none;
    background: linear-gradient(135deg, #38bdf8, #6366f1); color: #040914;
    font-weight: 700; cursor: pointer; font-size: 0.95rem;
  }
  .err { color: #f87171; font-size: 0.84rem; margin-bottom: 10px; }
</style>
</head>
<body>
  <form class="box" method="POST" action="/login">
    <h2>🔒 Xenopias Control Panel</h2>
    <p>Panel access karne ke liye apna <code>PANEL_TOKEN</code> daalein.</p>
    __ERR_BLOCK__
    <input type="password" name="token" placeholder="Enter PANEL_TOKEN" required autofocus>
    <button type="submit">Unlock Panel</button>
  </form>
</body>
</html>
"""

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Xenopias Hosting Control Panel</title>
<style>
  :root {
    --bg: #080c18;
    --card: #10172c;
    --card2: #17213e;
    --text: #f1f5f9;
    --muted: #94a3b8;
    --accent: #38bdf8;
    --indigo: #818cf8;
    --green: #22c55e;
    --red: #ef4444;
    --amber: #f59e0b;
    --border: #222f58;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: Inter, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
    background: radial-gradient(circle at top right, #131e3f 0%, var(--bg) 55%);
    color: var(--text);
    padding: 20px;
  }
  .wrap { max-width: 1180px; margin: 0 auto; }
  .header {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 12px; margin-bottom: 20px; padding: 16px 20px;
    background: var(--card); border: 1px solid var(--border); border-radius: 14px;
  }
  .title {
    font-size: 1.4rem; font-weight: 800;
    background: linear-gradient(90deg, #38bdf8, #a5b4fc);
    -webkit-background-clip: text; -webkit-text-fill-color: transparent;
  }
  .sub { color: var(--muted); font-size: 0.85rem; margin-top: 3px; }
  .grid {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 14px; margin-bottom: 20px;
  }
  .card {
    background: var(--card); border: 1px solid var(--border);
    border-radius: 14px; padding: 16px; margin-bottom: 16px;
  }
  .kpi-label { color: var(--muted); font-size: 0.76rem; text-transform: uppercase; letter-spacing: .05em; }
  .kpi-val { font-size: 1.4rem; font-weight: 800; margin-top: 6px; }
  .kpi-sub { color: var(--muted); font-size: 0.82rem; margin-top: 4px; }
  table { width: 100%; border-collapse: collapse; margin-top: 10px; }
  th, td { text-align: left; padding: 10px 8px; border-bottom: 1px solid var(--border); font-size: 0.86rem; }
  th { color: var(--muted); font-weight: 600; }
  .badge {
    display: inline-block; padding: 3px 10px; border-radius: 999px;
    font-size: 0.74rem; font-weight: 700;
  }
  .on { background: rgba(34,197,94,.16); color: #4ade80; border: 1px solid rgba(34,197,94,.3); }
  .off { background: rgba(148,163,184,.14); color: #cbd5e1; border: 1px solid rgba(148,163,184,.25); }
  button, .btn-link {
    display: inline-flex; align-items: center; gap: 5px;
    background: var(--card2); color: var(--text); border: 1px solid var(--border);
    padding: 6px 11px; border-radius: 8px; cursor: pointer; font-size: 0.8rem;
    margin-right: 4px; margin-bottom: 3px; text-decoration: none; font-weight: 500;
  }
  button:hover, .btn-link:hover { border-color: var(--accent); color: #fff; }
  button.run { border-color: rgba(34,197,94,.5); color: #86efac; }
  button.stop { border-color: rgba(239,68,68,.5); color: #fca5a5; }
  button.warn { border-color: rgba(245,158,11,.5); color: #fcd34d; }
  .btn-visit { border-color: rgba(56,189,248,.55); color: #7dd3fc; background: rgba(56,189,248,.08); }
  pre {
    background: #060913; border: 1px solid var(--border); border-radius: 10px;
    padding: 12px; max-height: 300px; overflow: auto; font-size: 0.8rem; color: #cbd5e1;
    white-space: pre-wrap; word-break: break-word;
  }
  textarea, input[type="text"] {
    width: 100%; background: #060913; color: #e2e8f0; border: 1px solid var(--border);
    border-radius: 10px; padding: 10px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.83rem; outline: none;
  }
  textarea:focus, input[type="text"]:focus { border-color: var(--accent); }
  .row-2 { display: grid; grid-template-columns: 1.3fr 1fr; gap: 16px; }
  @media (max-width: 900px) { .row-2 { grid-template-columns: 1fr; } }
  .toolbar { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin: 10px 0; }
</style>
</head>
<body>
<div class="wrap">
  <div class="header">
    <div>
      <div class="title">⚡ Xenopias Hosting Control Panel</div>
      <div class="sub" id="cycleInfo">Loading...</div>
    </div>
    <div>
      <input type="file" id="restoreUploadInput" accept=".sqlite3,.sqlite,.db,.zip" style="display:none" onchange="uploadRestoreFile()">
      <button class="run" onclick="document.getElementById('restoreUploadInput').click()">📥 Restore DB / ZIP</button>
      <a id="visitPanelLink" class="btn-link btn-visit" href="#" target="_blank">🌐 Visit Base URL</a>
      <button onclick="refreshAll()">🔄 Refresh</button>
      <button onclick="logoutPanel()">🚪 Lock</button>
    </div>
  </div>

  <div class="grid" id="kpis"></div>

  <div class="card">
    <div style="font-weight:700;font-size:1.05rem;">🤖 Hosted Bots & Live Visit Links</div>
    <div class="sub">Har bot ko <code>BOT_URL</code> aur <code>BOT_PORT</code> milta hai. Kisi bhi bot ko open karne ke liye <b>Visit</b> dabayein.</div>
    <div style="overflow-x:auto;">
      <table>
        <thead>
          <tr>
            <th>Bot</th>
            <th>Status</th>
            <th>Entrypoint</th>
            <th>Files</th>
            <th>Visit Link</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody id="botsBody"></tbody>
      </table>
    </div>
  </div>

  <div class="card">
    <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px;">
      <div>
        <div style="font-weight:700;font-size:1.05rem;">🗂️ Terminal File Manager & Replacer: <span id="fmBotName" style="color:var(--accent)">-</span></div>
        <div class="sub">Files delete, upload/replace, edit ya poora folder wipe karein.</div>
      </div>
      <div class="toolbar" style="margin:0;">
        <input type="file" id="fileUploadInput" style="display:none" onchange="uploadSelectedFile()">
        <button class="run" onclick="document.getElementById('fileUploadInput').click()">⬆️ Upload / Replace File</button>
        <button class="warn" onclick="wipeSelectedBot()">🧹 Wipe All Files</button>
        <button onclick="refreshFiles()">🔄 Reload Files</button>
      </div>
    </div>

    <div class="row-2" style="margin-top:12px;">
      <div style="overflow-x:auto;max-height:360px;overflow-y:auto;">
        <table>
          <thead>
            <tr>
              <th>Path</th>
              <th>Size</th>
              <th>File Actions</th>
            </tr>
          </thead>
          <tbody id="filesBody"></tbody>
        </table>
      </div>
      <div>
        <div style="display:flex;gap:8px;margin-bottom:8px;">
          <input type="text" id="editorPath" placeholder="e.g. main.py or requirements.txt">
          <button class="run" onclick="saveEditorFile()">💾 Save / Replace</button>
        </div>
        <textarea id="editorContent" rows="13" placeholder="Left side se kisi file par Edit dabayein ya naya path likh kar code paste karein..."></textarea>
      </div>
    </div>
  </div>

  <div class="row-2">
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;">
        <div style="font-weight:700;">📜 Live Logs: <span id="logBotName" style="color:var(--accent)">-</span></div>
        <button onclick="refreshLogs()">Reload Logs</button>
      </div>
      <pre id="logBox">Select a bot to view logs...</pre>
    </div>
    <div class="card">
      <div style="font-weight:700;">⚡ Recent Events</div>
      <div id="eventsBox" style="margin-top:8px;max-height:300px;overflow:auto;"></div>
    </div>
  </div>
</div>
<script>
let selectedBot = null;

function logoutPanel() {
  window.location.href = "/logout";
}

function selectBot(name) {
  selectedBot = name;
  document.getElementById("logBotName").textContent = name;
  document.getElementById("fmBotName").textContent = name;
  refreshLogs();
  refreshFiles();
}

async function refreshAll() {
  const res = await fetch("/api/status", {cache: "no-store"});
  if (res.status === 401) {
    window.location.href = "/";
    return;
  }
  const data = await res.json();
  const m = data.metrics;
  const c = data.cycle;

  const baseLink = document.getElementById("visitPanelLink");
  baseLink.href = data.public_base_url || window.location.origin;

  document.getElementById("cycleInfo").textContent =
    `Started: ${c.start_str} • Day ${c.current_day} (${c.days_left}d left) • Uptime: ${data.uptime}`;

  const cpu = m.cpu_pct !== null ? m.cpu_pct.toFixed(1) + "%" : "N/A";
  const ram = m.ram_pct !== null
    ? `${m.ram_used_mb.toFixed(0)} / ${m.ram_total_mb.toFixed(0)} MB (${m.ram_pct.toFixed(1)}%)`
    : (m.ram_used_mb !== null ? m.ram_used_mb.toFixed(0) + " MB" : "N/A");
  const disk = `${m.disk_used_mb.toFixed(0)} / ${m.disk_total_mb.toFixed(0)} MB (${m.disk_pct.toFixed(1)}%)`;
  const runningCount = data.bots.filter(b => b.running).length;

  document.getElementById("kpis").innerHTML = `
    <div class="card" style="margin:0"><div class="kpi-label">CPU Usage</div><div class="kpi-val">${cpu}</div><div class="kpi-sub">Container Load</div></div>
    <div class="card" style="margin:0"><div class="kpi-label">Memory / RAM</div><div class="kpi-val">${m.ram_pct !== null ? m.ram_pct.toFixed(1) + "%" : "N/A"}</div><div class="kpi-sub">${ram}</div></div>
    <div class="card" style="margin:0"><div class="kpi-label">Disk Storage</div><div class="kpi-val">${m.disk_pct.toFixed(1)}%</div><div class="kpi-sub">${disk}</div></div>
    <div class="card" style="margin:0"><div class="kpi-label">Active Bots</div><div class="kpi-val">${runningCount} / ${data.bots.length}</div><div class="kpi-sub">Shared Main Env</div></div>
  `;

  const tbody = document.getElementById("botsBody");
  if (!data.bots.length) {
    tbody.innerHTML = `<tr><td colspan="6" style="color:var(--muted)">No bots created yet. Use /newbot or /restore in Telegram.</td></tr>`;
  } else {
    if (!selectedBot || !data.bots.some(b => b.name === selectedBot)) {
      selectedBot = data.bots[0].name;
    }
    tbody.innerHTML = data.bots.map(b => `
      <tr>
        <td><b>${b.name}</b></td>
        <td><span class="badge ${b.running ? "on" : "off"}">${b.running ? "RUNNING" : "STOPPED"}</span></td>
        <td><code>${b.entrypoint}</code></td>
        <td>${b.file_count} files</td>
        <td><a class="btn-link btn-visit" href="${b.url}" target="_blank">↗ Visit</a></td>
        <td>
          <button class="run" onclick="botAction('${b.name}','run')">Run</button>
          <button class="stop" onclick="botAction('${b.name}','stop')">Stop</button>
          <button onclick="botAction('${b.name}','restart')">Restart</button>
          <button onclick="selectBot('${b.name}')">Manage</button>
        </td>
      </tr>
    `).join("");
  }

  document.getElementById("eventsBox").innerHTML = data.events.map(e =>
    `<div style="padding:6px 0;border-bottom:1px solid var(--border);font-size:0.82rem;">
      <b>${e.bot_name}</b>: ${e.event} <span style="color:var(--muted)">(${e.created_at})</span>
    </div>`
  ).join("") || `<div style="color:var(--muted)">No events yet.</div>`;

  if (selectedBot) {
    document.getElementById("logBotName").textContent = selectedBot;
    document.getElementById("fmBotName").textContent = selectedBot;
    refreshLogs();
    refreshFiles();
  }
}

async function botAction(name, action) {
  const res = await fetch(`/api/bots/${encodeURIComponent(name)}/${action}`, {
    method: "POST",
    cache: "no-store"
  });
  const out = await res.json();
  alert(out.message || (out.ok ? "Done" : "Failed"));
  refreshAll();
}

async function refreshLogs() {
  if (!selectedBot) return;
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/logs?lines=100`, {cache: "no-store"});
  if (!res.ok) return;
  const out = await res.json();
  document.getElementById("logBox").textContent = out.logs || "(empty)";
}

async function refreshFiles() {
  if (!selectedBot) return;
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/files`, {cache: "no-store"});
  if (!res.ok) return;
  const out = await res.json();
  const tbody = document.getElementById("filesBody");
  if (!out.files || !out.files.length) {
    tbody.innerHTML = `<tr><td colspan="3" style="color:var(--muted)">Folder empty hai.</td></tr>`;
    return;
  }
  tbody.innerHTML = out.files.map(f => `
    <tr>
      <td><code>${f.type === "dir" ? "📁 " : "📄 "}${f.path}</code></td>
      <td>${f.size_str}</td>
      <td>
        ${f.type === "file" ? `<button onclick="openEditorFile('${encodeURIComponent(f.path)}')">Edit</button>` : ""}
        <button class="stop" onclick="deleteFileItem('${encodeURIComponent(f.path)}')">Delete</button>
      </td>
    </tr>
  `).join("");
}

async function openEditorFile(encodedPath) {
  if (!selectedBot) return;
  const path = decodeURIComponent(encodedPath);
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/file?path=${encodedPath}`, {cache: "no-store"});
  const out = await res.json();
  if (!out.ok) {
    alert(out.error || "Cannot read file");
    return;
  }
  document.getElementById("editorPath").value = path;
  document.getElementById("editorContent").value = out.content;
}

async function saveEditorFile() {
  if (!selectedBot) return;
  const path = document.getElementById("editorPath").value.trim();
  const content = document.getElementById("editorContent").value;
  if (!path) {
    alert("File path likhein (e.g. main.py)");
    return;
  }
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/file`, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({path, content})
  });
  const out = await res.json();
  alert(out.message || (out.ok ? "Saved" : "Error"));
  refreshFiles();
  refreshAll();
}

async function uploadSelectedFile() {
  if (!selectedBot) return;
  const input = document.getElementById("fileUploadInput");
  if (!input.files || !input.files.length) return;
  const file = input.files[0];
  const buf = await file.arrayBuffer();
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/upload?filename=${encodeURIComponent(file.name)}`, {
    method: "POST",
    headers: {"Content-Type": "application/octet-stream"},
    body: buf
  });
  const out = await res.json();
  input.value = "";
  alert(out.message || (out.ok ? "Uploaded" : "Error"));
  refreshFiles();
  refreshAll();
}

async function deleteFileItem(encodedPath) {
  if (!selectedBot) return;
  const path = decodeURIComponent(encodedPath);
  if (!confirm(`Delete '${path}' from ${selectedBot}?`)) return;
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/delete-file`, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({path})
  });
  const out = await res.json();
  alert(out.message || (out.ok ? "Deleted" : "Error"));
  refreshFiles();
  refreshAll();
}

async function wipeSelectedBot() {
  if (!selectedBot) return;
  if (!confirm(`⚠️ '${selectedBot}' ke andar ki SAARI files delete karein?`)) return;
  const res = await fetch(`/api/bots/${encodeURIComponent(selectedBot)}/wipe`, {method: "POST"});
  const out = await res.json();
  alert(out.message || "Wiped");
  refreshFiles();
  refreshAll();
}

async function uploadRestoreFile() {
  const input = document.getElementById("restoreUploadInput");
  if (!input.files || !input.files.length) return;
  const file = input.files[0];
  if (!confirm(`Restore '${file.name}'? Purana manager.sqlite3 replace hoga aur active bots wahin se start honge.`)) {
    input.value = "";
    return;
  }
  const buf = await file.arrayBuffer();
  const res = await fetch(`/api/restore?filename=${encodeURIComponent(file.name)}`, {
    method: "POST",
    headers: {"Content-Type": "application/octet-stream"},
    body: buf
  });
  const out = await res.json();
  input.value = "";
  alert(out.message || (out.ok ? "Restored" : "Restore failed"));
  refreshAll();
}

refreshAll();
setInterval(refreshAll, 15000);
</script>
</body>
</html>
"""


def _token_matches(candidate: str) -> bool:
    if not candidate or not PANEL_TOKEN:
        return False
    return hmac.compare_digest(candidate.strip(), PANEL_TOKEN)


def _web_authorized(req_headers, query_token: str = "") -> bool:
    auth = req_headers.get("Authorization", "")
    if auth.startswith("Bearer ") and _token_matches(auth[7:]):
        return True
    if _token_matches(req_headers.get("X-Panel-Token", "")):
        return True
    if _token_matches(query_token):
        return True
    cookie_hdr = req_headers.get("Cookie", "")
    if cookie_hdr:
        c = cookies.SimpleCookie()
        try:
            c.load(cookie_hdr)
            if "panel_token" in c and _token_matches(c["panel_token"].value):
                return True
        except Exception:
            pass
    return False


def _render_login_html(error_msg: str = "") -> str:
    err_block = f'<div class="err">{error_msg}</div>' if error_msg else ""
    return LOGIN_HTML.replace("__ERR_BLOCK__", err_block)


class ManagerWebHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        logger.debug("Web: " + format, *args)

    def _read_json_body(self) -> dict:
        content_len = int(self.headers.get("Content-Length", "0") or "0")
        if content_len <= 0:
            return {}
        raw = self.rfile.read(min(content_len, MAX_EDIT_BYTES + 4096)).decode("utf-8", errors="replace")
        return json.loads(raw)

    def _send_json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _send_html(
        self,
        code: int,
        html: str,
        set_token: str | None = None,
        clear_cookie: bool = False,
    ):
        body = html.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        if clear_cookie:
            self.send_header("Set-Cookie", "panel_token=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax")
        elif set_token and _token_matches(set_token):
            self.send_header(
                "Set-Cookie",
                f"panel_token={set_token.strip()}; Path=/; Max-Age=2592000; HttpOnly; SameSite=Lax",
            )
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _redirect(
        self,
        location: str,
        set_token: str | None = None,
        clear_cookie: bool = False,
    ):
        self.send_response(302)
        self.send_header("Location", location)
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        if clear_cookie:
            self.send_header("Set-Cookie", "panel_token=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax")
        elif set_token and _token_matches(set_token):
            self.send_header(
                "Set-Cookie",
                f"panel_token={set_token.strip()}; Path=/; Max-Age=2592000; HttpOnly; SameSite=Lax",
            )
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self.end_headers()

    def _proxy_to_child(self, bot_name: str, sub_path: str, raw_query: str):
        if not valid_name(bot_name) or not get_bot(bot_name):
            self._send_json(404, {"ok": False, "error": f"Bot '{bot_name}' not found."})
            return
        proc = processes.get(bot_name)
        port = child_ports.get(bot_name)
        if not proc or proc.returncode is not None or not port:
            self._send_json(503, {"ok": False, "error": f"Bot '{bot_name}' is not running."})
            return

        target_path = "/" + sub_path.lstrip("/")
        if raw_query:
            target_path += "?" + raw_query

        content_len = int(self.headers.get("Content-Length", "0") or "0")
        req_body = self.rfile.read(content_len) if content_len > 0 else b""

        hop_by_hop = {
            "host",
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailers",
            "transfer-encoding",
            "upgrade",
            "content-length",
        }
        req_lines = [f"{self.command} {target_path} HTTP/1.1", f"Host: 127.0.0.1:{port}"]
        for k, v in self.headers.items():
            if k.lower() not in hop_by_hop:
                req_lines.append(f"{k}: {v}")
        req_lines.append(f"Content-Length: {len(req_body)}")
        req_lines.append("Connection: close")
        raw_request = ("\r\n".join(req_lines) + "\r\n\r\n").encode("latin-1", errors="replace") + req_body

        try:
            with socket.create_connection(("127.0.0.1", port), timeout=15) as sock:
                sock.settimeout(15)
                sock.sendall(raw_request)
                chunks = []
                while True:
                    data = sock.recv(65536)
                    if not data:
                        break
                    chunks.append(data)
        except OSError as exc:
            self._send_json(
                502,
                {
                    "ok": False,
                    "error": f"Could not reach child bot '{bot_name}' on port {port}: {exc}",
                },
            )
            return

        raw_resp = b"".join(chunks)
        if b"\r\n\r\n" not in raw_resp:
            self._send_json(502, {"ok": False, "error": "Malformed response from child bot."})
            return

        hdr_blob, resp_body = raw_resp.split(b"\r\n\r\n", 1)
        hdr_lines = hdr_blob.decode("latin-1", errors="replace").split("\r\n")
        status_line = hdr_lines[0]
        parts = status_line.split(" ", 2)
        status_code = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 200

        self.send_response(status_code)
        for hl in hdr_lines[1:]:
            if ":" not in hl:
                continue
            hk, hv = hl.split(":", 1)
            if hk.strip().lower() in hop_by_hop:
                continue
            self.send_header(hk.strip(), hv.strip())
        self.send_header("Content-Length", str(len(resp_body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(resp_body)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = unquote(parsed.path)
        qs = parsed.query

        if path == "/proxy" or path.startswith("/proxy/"):
            rest = path[len("/proxy") :].lstrip("/")
            if not rest:
                self._send_json(400, {"ok": False, "error": "Specify /proxy/<bot_name>/"})
                return
            seg_parts = rest.split("/", 1)
            bot_name = seg_parts[0]
            sub_path = seg_parts[1] if len(seg_parts) > 1 else ""
            self._proxy_to_child(bot_name, sub_path, qs)
            return

        if path == "/logout":
            self._redirect("/", clear_cookie=True)
            return

        q_map = parse_qs(qs, keep_blank_values=False)
        q_token = (q_map.get("token") or [""])[0]

        if path in ("/", "/index.html"):
            if _token_matches(q_token):
                self._redirect("/", set_token=q_token)
                return
            if not _web_authorized(self.headers, ""):
                self._send_html(200, _render_login_html(), clear_cookie=True)
                return
            self._send_html(200, DASHBOARD_HTML)
            return

        if not _web_authorized(self.headers, q_token):
            self._send_json(401, {"ok": False, "error": "Unauthorized"})
            return

        if path == "/api/status":
            self._send_json(200, get_dashboard_snapshot())
            return

        m_logs = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/logs", path)
        if m_logs:
            bname = m_logs.group(1)
            lines = 100
            try:
                raw_lines = (q_map.get("lines") or ["100"])[0]
                lines = max(1, min(int(raw_lines), MAX_LOG_LINES))
            except ValueError:
                pass
            self._send_json(200, {"ok": True, "bot": bname, "logs": read_log_tail(bname, lines)})
            return

        m_files = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/files", path)
        if m_files:
            bname = m_files.group(1)
            if not get_bot(bname):
                self._send_json(404, {"ok": False, "error": "Bot not found"})
                return
            self._send_json(200, {"ok": True, "files": list_project_files(bname)})
            return

        m_file = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/file", path)
        if m_file:
            bname = m_file.group(1)
            rel_path = (q_map.get("path") or [""])[0]
            try:
                fpath = project_file(bname, rel_path)
                if not fpath.is_file():
                    self._send_json(404, {"ok": False, "error": "File not found"})
                    return
                if fpath.stat().st_size > MAX_EDIT_BYTES:
                    self._send_json(400, {"ok": False, "error": "File too large to edit in browser (>512 KB)"})
                    return
                content = fpath.read_text(encoding="utf-8", errors="replace")
                self._send_json(200, {"ok": True, "path": rel_path, "content": content})
            except ValueError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            return

        self._send_json(404, {"ok": False, "error": "Not found"})

    def do_POST(self):
        parsed = urlparse(self.path)
        path = unquote(parsed.path)
        qs = parsed.query
        q_map = parse_qs(qs, keep_blank_values=False)

        if path == "/proxy" or path.startswith("/proxy/"):
            rest = path[len("/proxy") :].lstrip("/")
            seg_parts = rest.split("/", 1)
            bot_name = seg_parts[0]
            sub_path = seg_parts[1] if len(seg_parts) > 1 else ""
            self._proxy_to_child(bot_name, sub_path, qs)
            return

        if path == "/login":
            content_len = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(min(content_len, 4096)).decode("utf-8", errors="replace")
            form = parse_qs(raw_body, keep_blank_values=False)
            submitted_token = (form.get("token") or [""])[0]
            if _token_matches(submitted_token):
                self._redirect("/", set_token=submitted_token)
            else:
                self._send_html(
                    401,
                    _render_login_html("Invalid token. Dobara try karein."),
                    clear_cookie=True,
                )
            return

        if not _web_authorized(self.headers, ""):
            self._send_json(401, {"ok": False, "error": "Unauthorized"})
            return

        if path == "/api/restore":
            filename = Path((q_map.get("filename") or ["manager.sqlite3"])[0]).name
            content_len = int(self.headers.get("Content-Length", "0") or "0")
            if content_len <= 0 or content_len > MAX_UPLOAD:
                self._send_json(400, {"ok": False, "message": "Invalid or oversized file (>20 MB)."})
                return
            raw_bytes = self.rfile.read(content_len)
            temp_restore = DATA_DIR / f"webrestore_{int(time.time())}_{filename}"
            try:
                temp_restore.write_bytes(raw_bytes)
                msg = run_coro_sync(
                    apply_restore_archive(MAIN_APP, temp_restore, filename),
                    timeout=180.0,
                )
                self._send_json(200, {"ok": True, "message": msg.replace("`", "").replace("*", "")})
            except Exception as exc:
                self._send_json(400, {"ok": False, "message": str(exc)})
            finally:
                temp_restore.unlink(missing_ok=True)
            return

        m_act = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/(run|stop|restart)", path)
        if m_act:
            bname, action = m_act.group(1), m_act.group(2)
            try:
                if action == "run":
                    ok, msg = run_coro_sync(start_bot_action(bname), timeout=180.0)
                elif action == "stop":
                    msg = run_coro_sync(stop_process(bname, preserve_desired=False), timeout=30.0)
                    ok = True
                else:
                    ok, msg = run_coro_sync(restart_bot_action(bname), timeout=180.0)
                self._send_json(200, {"ok": ok, "message": msg})
            except Exception as exc:
                self._send_json(500, {"ok": False, "message": str(exc)})
            return

        m_save_file = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/file", path)
        if m_save_file:
            bname = m_save_file.group(1)
            if not get_bot(bname):
                self._send_json(404, {"ok": False, "message": "Bot not found"})
                return
            try:
                payload = self._read_json_body()
                rel_path = str(payload.get("path", "")).strip()
                content = str(payload.get("content", ""))
                fpath = project_file(bname, rel_path)
                fpath.parent.mkdir(parents=True, exist_ok=True)
                fpath.write_text(content, encoding="utf-8")
                if fpath.name == ".env":
                    os.chmod(fpath, 0o600)
                event(bname, f"saved/replaced file {rel_path}")
                self._send_json(200, {"ok": True, "message": f"✅ Saved & replaced: {rel_path}"})
            except Exception as exc:
                self._send_json(400, {"ok": False, "message": str(exc)})
            return

        m_upload = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/upload", path)
        if m_upload:
            bname = m_upload.group(1)
            if not get_bot(bname):
                self._send_json(404, {"ok": False, "message": "Bot not found"})
                return
            filename = Path((q_map.get("filename") or ["upload.bin"])[0]).name
            content_len = int(self.headers.get("Content-Length", "0") or "0")
            if content_len <= 0 or content_len > MAX_UPLOAD:
                self._send_json(400, {"ok": False, "message": "Invalid or oversized file (>20 MB)."})
                return
            raw_bytes = self.rfile.read(content_len)
            try:
                directory = bot_dir(bname)
                directory.mkdir(parents=True, exist_ok=True)
                if filename.lower().endswith(".zip"):
                    tmp = DATA_DIR / f"webup_{int(time.time())}_{filename}"
                    try:
                        tmp.write_bytes(raw_bytes)
                        count, _ = safe_extract_zip(tmp, directory)
                    finally:
                        tmp.unlink(missing_ok=True)
                    event(bname, f"extracted zip ({count} entries)")
                    self._send_json(200, {"ok": True, "message": f"✅ ZIP extracted ({count} entries)"})
                else:
                    dest = project_file(bname, filename)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(raw_bytes)
                    if filename == ".env":
                        os.chmod(dest, 0o600)
                    event(bname, f"uploaded/replaced {filename}")
                    self._send_json(200, {"ok": True, "message": f"✅ Replaced/Saved: {filename}"})
            except Exception as exc:
                self._send_json(400, {"ok": False, "message": str(exc)})
            return

        m_del_file = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/delete-file", path)
        if m_del_file:
            bname = m_del_file.group(1)
            try:
                payload = self._read_json_body()
                rel_path = str(payload.get("path", "")).strip()
                ok, msg = delete_project_item(bname, rel_path)
                self._send_json(200, {"ok": ok, "message": msg.replace("`", "")})
            except Exception as exc:
                self._send_json(400, {"ok": False, "message": str(exc)})
            return

        m_wipe = re.fullmatch(r"/api/bots/([A-Za-z0-9_-]{1,32})/wipe", path)
        if m_wipe:
            bname = m_wipe.group(1)
            if not get_bot(bname):
                self._send_json(404, {"ok": False, "message": "Bot not found"})
                return
            try:
                run_coro_sync(stop_process(bname, preserve_desired=False), timeout=30.0)
                removed = wipe_project_contents(bname)
                self._send_json(200, {"ok": True, "message": f"🧹 Wiped {removed} items from {bname}"})
            except Exception as exc:
                self._send_json(500, {"ok": False, "message": str(exc)})
            return

        self._send_json(404, {"ok": False, "error": "Not found"})

    def do_PUT(self):
        self.do_POST()

    def do_DELETE(self):
        self.do_POST()

    def do_PATCH(self):
        self.do_POST()


def start_web_server() -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((WEB_HOST, WEB_PORT), ManagerWebHandler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name="web-dashboard", daemon=True)
    thread.start()
    logger.info("Web dashboard listening on %s:%s", WEB_HOST, WEB_PORT)
    return server


async def background_monitor(app: Application):
    global last_mem_alert_ts
    while True:
        try:
            await asyncio.sleep(MONITOR_INTERVAL_SEC)

            metrics = get_system_metrics()
            ram_pct = metrics.get("ram_pct")
            now = time.time()
            if ram_pct is not None and ram_pct >= MEM_ALERT_PERCENT:
                if now - last_mem_alert_ts >= MEM_ALERT_COOLDOWN_SEC:
                    last_mem_alert_ts = now
                    used_mb = metrics.get("ram_used_mb") or 0.0
                    total_mb = metrics.get("ram_total_mb") or 0.0
                    await notify(
                        app,
                        f"🚨 HIGH MEMORY ALERT!\n"
                        f"RAM usage {ram_pct:.1f}% tak pahunch gayi hai "
                        f"({used_mb:.0f} MB / {total_mb:.0f} MB).\n"
                        f"Threshold: {MEM_ALERT_PERCENT:.0f}%",
                    )

            cycle = get_cycle_info()
            elapsed_days = cycle["elapsed_days"]
            reminded_25 = get_meta("reminded_day_25", "0") == "1"
            reminded_29 = get_meta("reminded_day_29", "0") == "1"

            if elapsed_days >= 25 and not reminded_25:
                set_meta("reminded_day_25", "1")
                await notify(
                    app,
                    f"⏰ RAILWAY EXPIRY REMINDER (25th Day)!\n"
                    f"Start Date: {cycle['start_str']}\n"
                    f"Aaj {elapsed_days} din poore ho gaye hain (Cycle Day {cycle['current_day']}).\n"
                    f"Railway expire hone / plan limit aane mein ~{cycle['days_left']} din bache hain. Backup le lo!",
                )

            if elapsed_days >= 29 and not reminded_29:
                set_meta("reminded_day_29", "1")
                await notify(
                    app,
                    f"🚨 URGENT RAILWAY EXPIRY ALERT (29th Day)!\n"
                    f"Start Date: {cycle['start_str']}\n"
                    f"Aaj {elapsed_days} din ho gaye hain — Railway jaldi expire hone wala hai!\n"
                    f"Turant backup / migration / renewal kar lein.",
                )

        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Background monitor error")


def _add_dir_to_zip(zf: zipfile.ZipFile, source_dir: Path, arc_prefix: str) -> tuple[int, int]:
    file_count = 0
    raw_bytes = 0
    if not source_dir.exists():
        return file_count, raw_bytes

    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in SKIP_EXPORT_DIRS]
        root_path = Path(root)
        for fname in files:
            fpath = root_path / fname
            if not fpath.is_file() or fpath.is_symlink():
                continue
            rel = fpath.relative_to(source_dir).as_posix()
            arcname = f"{arc_prefix}/{rel}" if arc_prefix else rel
            try:
                zf.write(fpath, arcname=arcname)
                file_count += 1
                raw_bytes += fpath.stat().st_size
            except OSError:
                logger.warning("Skipped unreadable file during export: %s", fpath)
    return file_count, raw_bytes


def _snapshot_manager_db(dest_path: Path) -> bool:
    if not DB_PATH.exists():
        return False
    try:
        with sqlite3.connect(DB_PATH) as src, sqlite3.connect(dest_path) as dst:
            src.backup(dst)
        return True
    except sqlite3.Error:
        logger.exception("SQLite backup failed; falling back to file copy")
        try:
            shutil.copy2(DB_PATH, dest_path)
            return True
        except OSError:
            return False


def build_export_archives(target_bot: str | None = None) -> tuple[Path, list[tuple[Path, str]]]:
    temp_dir = Path(tempfile.mkdtemp(prefix="alldata_export_"))
    ts_tag = datetime.now(IST).strftime("%Y%m%d_%H%M%S")
    archives: list[tuple[Path, str]] = []

    if target_bot:
        bdir = bot_dir(target_bot)
        zip_path = temp_dir / f"{target_bot}_data_{ts_tag}.zip"
        total_files = 0
        total_raw = 0
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            fc, rb = _add_dir_to_zip(zf, bdir, f"projects/{target_bot}")
            total_files += fc
            total_raw += rb
            log_file = LOG_DIR / f"{target_bot}.log"
            if log_file.is_file():
                zf.write(log_file, arcname=f"logs/{target_bot}.log")
                total_files += 1
                total_raw += log_file.stat().st_size

        caption = (
            f"📦 **{target_bot}** ka complete data backup\n"
            f"• Files: `{total_files}` | Raw Size: `{format_bytes(total_raw)}`\n"
            f"• ZIP Size: `{format_bytes(zip_path.stat().st_size)}`"
        )
        archives.append((zip_path, caption))
        return temp_dir, archives

    all_zip = temp_dir / f"all_bots_data_{ts_tag}.zip"
    total_files = 0
    total_raw = 0
    bot_folders = sorted([p for p in PROJECTS_DIR.iterdir() if p.is_dir()]) if PROJECTS_DIR.exists() else []

    with zipfile.ZipFile(all_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for bfolder in bot_folders:
            fc, rb = _add_dir_to_zip(zf, bfolder, f"projects/{bfolder.name}")
            total_files += fc
            total_raw += rb

        if LOG_DIR.exists():
            fc, rb = _add_dir_to_zip(zf, LOG_DIR, "logs")
            total_files += fc
            total_raw += rb

        db_snap = temp_dir / "manager.sqlite3"
        if _snapshot_manager_db(db_snap):
            zf.write(db_snap, arcname="manager.sqlite3")
            total_files += 1
            total_raw += db_snap.stat().st_size

    zip_size = all_zip.stat().st_size
    if zip_size <= MAX_TG_SEND_BYTES:
        caption = (
            f"📦 **All Hosted Bots Data Backup**\n"
            f"• Projects: `{len(bot_folders)}` | Files: `{total_files}`\n"
            f"• Raw Size: `{format_bytes(total_raw)}` | ZIP Size: `{format_bytes(zip_size)}`\n"
            f"• Time: `{datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}`"
        )
        archives.append((all_zip, caption))
        return temp_dir, archives

    all_zip.unlink(missing_ok=True)
    meta_zip = temp_dir / f"manager_db_logs_{ts_tag}.zip"
    with zipfile.ZipFile(meta_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        if LOG_DIR.exists():
            _add_dir_to_zip(zf, LOG_DIR, "logs")
        db_snap = temp_dir / "manager.sqlite3"
        if _snapshot_manager_db(db_snap):
            zf.write(db_snap, arcname="manager.sqlite3")
    archives.append((meta_zip, f"🗄️ **Manager DB & Logs** (`{format_bytes(meta_zip.stat().st_size)}`)"))

    for bfolder in bot_folders:
        bzip = temp_dir / f"{bfolder.name}_{ts_tag}.zip"
        with zipfile.ZipFile(bzip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            fc, _ = _add_dir_to_zip(zf, bfolder, f"projects/{bfolder.name}")
        archives.append(
            (
                bzip,
                f"🤖 **{bfolder.name}** (`{fc}` files, `{format_bytes(bzip.stat().st_size)}`)",
            )
        )

    return temp_dir, archives


async def send_all_data_export(chat_id: int, app: Application, target_bot: str | None = None):
    status_msg = await app.bot.send_message(
        chat_id,
        "⏳ Sabhi bots ka data & logs collect karke ZIP bana raha hoon...",
    )
    temp_dir: Path | None = None
    try:
        temp_dir, archives = await asyncio.to_thread(build_export_archives, target_bot)
        for zip_path, caption in archives:
            fsize = zip_path.stat().st_size
            if fsize > MAX_TG_SEND_BYTES:
                await app.bot.send_message(
                    chat_id,
                    f"⚠️ `{zip_path.name}` ka size `{format_bytes(fsize)}` hai jo Telegram Bot API ki 50 MB limit se bada hai.",
                    parse_mode="Markdown",
                )
                continue
            with zip_path.open("rb") as fh:
                await app.bot.send_document(
                    chat_id=chat_id,
                    document=fh,
                    filename=zip_path.name,
                    caption=caption,
                    parse_mode="Markdown",
                )
        try:
            await status_msg.delete()
        except Exception:
            pass
    except Exception as exc:
        logger.exception("Export failed")
        await app.bot.send_message(chat_id, f"❌ Data export failed: {exc}")
    finally:
        if temp_dir and temp_dir.exists():
            shutil.rmtree(temp_dir, ignore_errors=True)


async def apply_restore_archive(app: Application, temp_path: Path, filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    if suffix not in (".sqlite3", ".sqlite", ".db", ".zip"):
        raise ValueError("Sirf manager.sqlite3 (.sqlite3/.db) ya backup .zip file hi restore ho sakti hai.")

    # Stop all running child processes safely before replacing DB/files
    for bname in list(processes.keys()):
        await stop_process(bname, preserve_desired=True)
    child_ports.clear()
    restart_counts.clear()

    if suffix in (".sqlite3", ".sqlite", ".db"):
        with sqlite3.connect(temp_path) as check_conn:
            tables = {
                r[0]
                for r in check_conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if "bots" not in tables:
                raise ValueError("Invalid database: is file mein 'bots' table nahi mili.")
        for ext in ("-wal", "-shm"):
            Path(str(DB_PATH) + ext).unlink(missing_ok=True)
        shutil.copy2(temp_path, DB_PATH)
        init_db()
        header_msg = "✅ `manager.sqlite3` successfully upload & replace ho gayi!"
    else:
        with tempfile.TemporaryDirectory(prefix="restore_stage_") as stage_str:
            stage_dir = Path(stage_str)
            count, _ = safe_extract_zip(temp_path, stage_dir)
            staged_db = stage_dir / "manager.sqlite3"
            if staged_db.is_file():
                with sqlite3.connect(staged_db) as check_conn:
                    tables = {
                        r[0]
                        for r in check_conn.execute(
                            "SELECT name FROM sqlite_master WHERE type='table'"
                        ).fetchall()
                    }
                    if "bots" not in tables:
                        raise ValueError("Backup ZIP ke andar manager.sqlite3 valid nahi hai.")
                for ext in ("-wal", "-shm"):
                    Path(str(DB_PATH) + ext).unlink(missing_ok=True)
                shutil.copy2(staged_db, DB_PATH)

            staged_projects = stage_dir / "projects"
            if staged_projects.is_dir():
                for proj in staged_projects.iterdir():
                    if proj.is_dir() and valid_name(proj.name):
                        dest_proj = bot_dir(proj.name)
                        shutil.rmtree(dest_proj, ignore_errors=True)
                        shutil.copytree(proj, dest_proj)

            staged_logs = stage_dir / "logs"
            if staged_logs.is_dir():
                for lf in staged_logs.iterdir():
                    if lf.is_file() and lf.suffix == ".log":
                        shutil.copy2(lf, LOG_DIR / lf.name)

            if not staged_db.is_file() and not staged_projects.is_dir():
                raise ValueError(
                    "Is ZIP mein `manager.sqlite3` ya `projects/` folder nahi mila. "
                    "Kisi ek bot ki ZIP upload karni ho toh `/upload <bot_name>` use karein."
                )
        init_db()
        header_msg = f"✅ Full Backup (`{count}` entries) successfully restore ho gaya!"

    # Resume every bot from the exact state saved in manager.sqlite3 (desired_state == 1)
    rows = all_bots()
    started_bots = []
    missing_code_bots = []
    failed_bots = []

    for row in rows:
        bname = row["name"]
        if row["desired_state"] == 1:
            script_path = bot_dir(bname) / row["entrypoint"]
            if not script_path.is_file():
                missing_code_bots.append(f"{bname} ({row['entrypoint']})")
                continue
            ok, err = await launch_process(app, bname, announce=False)
            if ok:
                started_bots.append(bname)
            else:
                failed_bots.append(f"{bname}: {err[:120]}")

    summary = [
        header_msg,
        f"📋 **Total Restored Bots:** `{len(rows)}`",
    ]
    if started_bots:
        summary.append(f"🟢 **Resumed & Running:** `{', '.join(started_bots)}`")
    if missing_code_bots:
        summary.append(
            f"⚠️ **Code Missing (Upload needed):** `{', '.join(missing_code_bots)}`\n"
            f"   👉 In bots ko `/upload <name>` se `.py`/`.zip` bhej kar `/run <name>` chalayein."
        )
    if failed_bots:
        summary.append("❌ **Start Failed:**\n" + "\n".join(f"   • {x}" for x in failed_bots))
    if not started_bots and not missing_code_bots and not failed_bots:
        summary.append("⚪ Sabhi bots pehle se stopped state mein the (`desired_state=0`).")

    return "\n".join(summary)


async def restore_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    restore_mode.add(ADMIN_ID)
    upload_target.pop(ADMIN_ID, None)
    await reply(
        update,
        "📥 **Restore Mode Active!**\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "Ab apni purani **`manager.sqlite3`** file ya **`/alldata` wali backup `.zip`** file bhejein.\n\n"
        "• Purana DB/projects replace ho jayenge\n"
        "• Jo bots pehle chal rahe the (`desired_state=1`), woh wahin se automatically wapas **ON** ho jayenge\n"
        "• Cancel karne ke liye `/cancel` bhejein.",
    )


async def cancel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    restore_mode.discard(ADMIN_ID)
    upload_target.pop(ADMIN_ID, None)
    await reply(update, "✅ Current upload / restore mode cancel kar diya gaya.")


async def alldata_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    target_bot: str | None = None
    if context.args:
        target_bot = context.args[0]
        if not valid_name(target_bot) or not get_bot(target_bot):
            await reply(update, "Project not found. Usage: `/alldata` ya `/alldata <bot_name>`")
            return
    await send_all_data_export(update.effective_chat.id, context.application, target_bot)


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    c = get_cycle_info()
    rows = all_bots()
    active = sum(1 for _, p in processes.items() if p.returncode is None)
    welcome_text = (
        "🚀 **Welcome to Advanced Bot Hosting Manager!**\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "Apne Python bots ko upload, replace, run, monitor aur manage karein Telegram aur Web Panel dono se.\n\n"
        f"🤖 **Active Bots:** `{active}` / `{len(rows)}`\n"
        f"🌐 **Web Panel:** `{PUBLIC_BASE_URL}`\n"
        f"📅 **Started On:** `{c['start_str']}`\n"
        f"⏳ **Cycle Day:** `{c['current_day']}` (`{c['days_left']}` days left)\n\n"
        "Neeche diye gaye **buttons** ya `/help` command ka use karein:"
    )
    await reply(update, welcome_text, reply_markup=main_menu_keyboard())


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    help_text = (
        "📖 **Advanced Hosting Manager — Help Guide**\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "**📦 Project & Upload Commands:**\n"
        "• `/newbot <name>` — Naya project banaye & upload target set kare\n"
        "• `/upload <name>` — Existing project select kare (files overwrite/replace hoti hain)\n"
        "• File bhejein: `.zip`, `.py`, `requirements.txt`, `.env`\n"
        "• `/entrypoint <name> <file.py>` — Startup file set kare\n"
        "• `/alldata [name]` — Sabhi bots (ya kisi ek bot) ka saara data ZIP mein bheje\n"
        "• `/restore` — Purani `manager.sqlite3` ya backup `.zip` upload karke wahin se bots resume kare\n"
        "• `/cancel` — Active upload/restore mode cancel kare\n\n"
        "**🗂️ Terminal File Manager (Replace / Delete / Wipe):**\n"
        "• `/ls <name>` — Bot folder ki saari files aur size dekhein\n"
        "• `/rm <name> <file_path>` — Kisi bhi specific file ya folder ko delete kare\n"
        "• `/wipe <name>` — Bot ke andar ki saari files saaf kare (fresh upload/replace ke liye)\n"
        "• `/sh <name> <cmd>` — Bot directory mein seedha terminal command chalaye\n"
        "• `/delete <name>` — Poora project aur logs permanently delete kare\n"
        "• `/clean` — Sabhi bots stop karke saare projects, logs aur DB reset kare\n\n"
        "**▶️ Process Control & URLs:**\n"
        "• `/run <name>` — Start kare (`BOT_PORT` & `BOT_URL` = `/proxy/<name>/`)\n"
        "• `/stop <name>` — Bot stop kare\n"
        "• `/restart <name>` — Bot restart kare\n"
        "• `/logs <name> [lines]` — Live/recent logs dekhein (default 80)\n\n"
        "**📊 System, Memory & Expiry Tracker:**\n"
        "• `/list` — Sabhi projects ki list aur visit URLs\n"
        "• `/status` ya `/metrics` — CPU, RAM, Disk, Uptime & Cycle info\n"
        "• `/resetcycle` — Start date aaj se reset kare"
    )
    await reply(update, help_text, reply_markup=main_menu_keyboard())


async def ls_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/ls <bot_name>`")
        return
    name = context.args[0]
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found.")
        return
    items = list_project_files(name)
    if not items:
        await reply(update, f"📭 `{name}` folder bilkul khali hai.")
        return
    lines = [f"🗂️ **Files in `{name}`** ({len(items)} items)", "━━━━━━━━━━━━━━━━━━━━"]
    for it in items[:80]:
        icon = "📁" if it["type"] == "dir" else "📄"
        sz = f" (`{it['size_str']}`)" if it["type"] == "file" else "/"
        lines.append(f"{icon} `{it['path']}`{sz}")
    if len(items) > 80:
        lines.append(f"... +{len(items) - 80} more items")
    lines.append(f"\n💡 Delete: `/rm {name} <path>` • Wipe all: `/wipe {name}`")
    await reply(update, "\n".join(lines))


async def rm_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: `/rm <bot_name> <file_or_folder_path>`")
        return
    name = context.args[0]
    rel_path = " ".join(context.args[1:])
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found.")
        return
    try:
        _, msg = delete_project_item(name, rel_path)
        await reply(update, msg)
    except ValueError as exc:
        await reply(update, f"❌ {exc}", parse_mode=None)


async def wipe_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/wipe <bot_name>`")
        return
    name = context.args[0]
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found.")
        return
    await stop_process(name, preserve_desired=False)
    removed = wipe_project_contents(name)
    upload_target[ADMIN_ID] = name
    await reply(
        update,
        f"🧹 `{name}` ke folder se `{removed}` items delete kar diye gaye.\n"
        f"📤 Upload target `{name}` par set hai — ab nayi `.py`, `.zip` ya `requirements.txt` bhejein!",
    )


async def sh_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: `/sh <bot_name> <terminal_command>`\nExample: `/sh mybot ls -la`")
        return
    name = context.args[0]
    cmd = " ".join(context.args[1:])
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found.")
        return
    directory = bot_dir(name)
    directory.mkdir(parents=True, exist_ok=True)
    try:
        proc = await asyncio.create_subprocess_shell(
            cmd,
            cwd=str(directory),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=30)
        text = out.decode("utf-8", errors="replace").strip() or "(no output)"
        if len(text) > 3400:
            text = text[-3400:]
        event(name, f"ran shell: {cmd[:120]}")
        await reply(update, f"$ {cmd}\n[exit {proc.returncode}]\n\n{text}", parse_mode=None)
    except asyncio.TimeoutError:
        await reply(update, "⏱️ Command timed out (30s limit).")
    except Exception as exc:
        await reply(update, f"❌ Error: {exc}", parse_mode=None)


async def newbot_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/newbot <name>`")
        return
    name = context.args[0]
    if not valid_name(name):
        await reply(update, "Invalid name. Use 1-32 letters, numbers, `_` or `-`.")
        return
    directory = bot_dir(name)
    directory.mkdir(parents=True, exist_ok=True)
    now = int(time.time())
    with db() as conn:
        conn.execute(
            """
            INSERT INTO bots(name,entrypoint,desired_state,created_at,updated_at)
            VALUES(?, 'main.py', 0, ?, ?)
            ON CONFLICT(name) DO UPDATE SET updated_at=excluded.updated_at
            """,
            (name, now, now),
        )
    restore_mode.discard(ADMIN_ID)
    upload_target[ADMIN_ID] = name
    await reply(
        update,
        f"📁 Project `{name}` ready hai.\n"
        f"🌐 Child Bot URL: `{child_bot_url(name)}`\n"
        f"Ab `.zip`, `.py`, `requirements.txt` ya `.env` bhejein, phir `/run {name}` chalayein.",
    )


async def upload_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args or not valid_name(context.args[0]):
        await reply(update, "Usage: `/upload <project_name>`")
        return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found. Pehle `/newbot <name>` se banayein.")
        return
    restore_mode.discard(ADMIN_ID)
    upload_target[ADMIN_ID] = name
    await reply(
        update,
        f"📤 `{name}` selected hai. Ab jo bhi `.zip`, `.py`, `requirements.txt` ya `.env` bhejoge woh purani same-name file ko **replace** kar degi.\n"
        f"💡 Saari purani files pehle hatani ho toh `/wipe {name}` chalayein.",
    )


def safe_extract_zip(archive: Path, destination: Path):
    total = 0
    count = 0
    dest_resolved = destination.resolve()
    with zipfile.ZipFile(archive) as zf:
        for info in zf.infolist():
            count += 1
            if count > MAX_ZIP_FILES:
                raise ValueError("ZIP contains too many files (limit 1000).")
            name = info.filename.replace("\\", "/")
            p = PurePosixPath(name)
            if p.is_absolute() or any(part in ("..", "") for part in p.parts):
                raise ValueError("Unsafe ZIP path detected.")
            mode = (info.external_attr >> 16) & 0o170000
            if mode == 0o120000:
                raise ValueError("ZIP symlinks are not allowed.")
            if info.is_dir():
                continue
            total += info.file_size
            if total > MAX_ZIP_TOTAL:
                raise ValueError("Uncompressed ZIP size exceeds 120 MB.")
            target = (dest_resolved / Path(*p.parts)).resolve()
            if dest_resolved not in target.parents:
                raise ValueError("ZIP entry escapes target directory.")
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(info) as src, target.open("wb") as dst:
                shutil.copyfileobj(src, dst)
    return count, total


async def document_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    doc = update.effective_message.document
    if not doc:
        return

    raw_doc_name = Path(doc.file_name or "upload.bin").name
    raw_doc_suffix = Path(raw_doc_name).suffix.lower()

    # Handle /restore mode or direct upload of manager.sqlite3 / .db backup
    if ADMIN_ID in restore_mode or raw_doc_suffix in (".sqlite3", ".sqlite", ".db"):
        restore_mode.discard(ADMIN_ID)
        if doc.file_size and doc.file_size > MAX_UPLOAD:
            await reply(update, "❌ File bohot badi hai. Maximum upload limit 20 MB hai.")
            return
        temp_restore = DATA_DIR / f"restore_{ADMIN_ID}_{int(time.time())}_{raw_doc_name}"
        try:
            tg_file = await doc.get_file()
            await tg_file.download_to_drive(custom_path=str(temp_restore))
            result_msg = await apply_restore_archive(context.application, temp_restore, raw_doc_name)
            await reply(update, result_msg)
        except (ValueError, zipfile.BadZipFile, sqlite3.Error) as exc:
            await reply(update, f"❌ Restore rejected: {exc}", parse_mode=None)
        except Exception as exc:
            logger.exception("Restore failed")
            await reply(update, f"❌ Restore failed: {exc}", parse_mode=None)
        finally:
            temp_restore.unlink(missing_ok=True)
        return

    name = upload_target.get(ADMIN_ID)
    if not name or not get_bot(name):
        await reply(
            update,
            "Pehle `/newbot <name>` ya `/upload <name>` use karein (ya purana data wapas laane ke liye `/restore` bhejein).",
        )
        return
    filename = raw_doc_name
    suffix = raw_doc_suffix
    if filename != ".env" and suffix not in (".zip", ".py", ".txt"):
        await reply(update, "Sirf `.zip`, `.py`, `requirements.txt` aur `.env` allowed hain.")
        return
    if filename.endswith(".txt") and filename != "requirements.txt":
        await reply(update, "`.txt` mein sirf `requirements.txt` allowed hai.")
        return
    if doc.file_size and doc.file_size > MAX_UPLOAD:
        await reply(update, "File bohot badi hai. Maximum upload limit 20 MB hai.")
        return

    directory = bot_dir(name)
    directory.mkdir(parents=True, exist_ok=True)
    temp = DATA_DIR / f"upload_{ADMIN_ID}_{int(time.time())}_{filename}"
    try:
        tg_file = await doc.get_file()
        await tg_file.download_to_drive(custom_path=str(temp))
        if suffix == ".zip":
            count, size = safe_extract_zip(temp, directory)
            await reply(
                update,
                f"✅ `{name}` mein ZIP extract/replace ho gayi. Entries: `{count}`; size: `{size // 1024} KB`.",
            )
        else:
            dest = directory / filename
            existed = dest.exists()
            shutil.copy2(temp, dest)
            if filename == ".env":
                os.chmod(dest, 0o600)
                await reply(update, "🔐 `.env` save/replace ho gayi (security ke liye contents hide hain).")
            else:
                verb = "replace" if existed else "save"
                await reply(update, f"💾 `{filename}` ko `{name}` mein {verb} kar diya.")
    except (ValueError, zipfile.BadZipFile) as exc:
        await reply(update, f"❌ Upload rejected: {exc}")
    except Exception as exc:
        logger.exception("Upload failed")
        await reply(update, f"❌ Upload failed: {exc}")
    finally:
        temp.unlink(missing_ok=True)


async def run_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/run <name>`")
        return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found.")
        return
    _, message = await start_bot_action(name)
    await reply(update, message, parse_mode=None)


async def stop_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/stop <name>`")
        return
    await reply(update, await stop_process(context.args[0]), parse_mode=None)


async def restart_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/restart <name>`")
        return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found.")
        return
    _, message = await restart_bot_action(name)
    await reply(update, message, parse_mode=None)


async def logs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/logs <name> [lines]`")
        return
    name = context.args[0]
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found.")
        return
    lines = 80
    if len(context.args) > 1:
        try:
            lines = max(1, min(int(context.args[1]), MAX_LOG_LINES))
        except ValueError:
            pass
    output = read_log_tail(name, lines)
    if len(output) > 3500:
        output = output[-3500:]
    await reply(update, f"📄 Logs: {name} (last {lines} lines)\n\n{output}", parse_mode=None)


async def entrypoint_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if len(context.args) != 2:
        await reply(update, "Usage: `/entrypoint <name> <path/to/main.py>`")
        return
    name, entry = context.args
    if not get_bot(name):
        await reply(update, "Project not found.")
        return
    try:
        path = project_file(name, entry)
    except ValueError as exc:
        await reply(update, str(exc), parse_mode=None)
        return
    if path.suffix.lower() != ".py" or not path.is_file():
        await reply(update, "Entrypoint project ke andar ek existing `.py` file honi chahiye.")
        return
    with db() as conn:
        conn.execute(
            "UPDATE bots SET entrypoint=?, updated_at=? WHERE name=?",
            (entry, int(time.time()), name),
        )
    await reply(update, f"✅ Entrypoint set to `{entry}`.")


def build_bots_list_text() -> str:
    rows = all_bots()
    if not rows:
        return "📭 Abhi koi project save nahi hai. `/newbot <name>` ya `/restore` se banayein."
    lines = ["🤖 **All Projects**", "━━━━━━━━━━━━━━━━━━━━"]
    for row in rows:
        bname = row["name"]
        proc = processes.get(bname)
        running = bool(proc and proc.returncode is None)
        desired = "auto-start" if row["desired_state"] else "manual"
        lines.append(
            f"{'🟢' if running else '⚪'} `{bname}` — "
            f"**{'RUNNING' if running else 'STOPPED'}** ({desired}) • `{row['entrypoint']}`\n"
            f"   🌐 {child_bot_url(bname)}"
        )
    return "\n".join(lines)


async def list_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    await reply(update, build_bots_list_text(), reply_markup=main_menu_keyboard())


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    await reply(update, build_metrics_text(), reply_markup=main_menu_keyboard())


async def reset_cycle_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    now = int(time.time())
    set_meta("cycle_start_ts", str(now))
    set_meta("reminded_day_25", "0")
    set_meta("reminded_day_29", "0")
    c = get_cycle_info()
    await reply(
        update,
        f"🔄 **Cycle Reset Ho Gaya!**\n"
        f"Nayi Start Date: `{c['start_str']}`\n"
        f"Ab **25th** aur **29th** din phir se Railway expiry reminder aayega.",
        reply_markup=main_menu_keyboard(),
    )


async def clean_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return

    for name in list(processes.keys()):
        await stop_process(name, preserve_desired=False)

    for folder in (PROJECTS_DIR, LOG_DIR):
        if folder.exists():
            shutil.rmtree(folder, ignore_errors=True)
            folder.mkdir(parents=True, exist_ok=True)

    for temp_file in DATA_DIR.glob("upload_*"):
        temp_file.unlink(missing_ok=True)

    with db() as conn:
        conn.execute("DELETE FROM bots")
        conn.execute("DELETE FROM events")
        conn.commit()

    restart_counts.clear()
    child_ports.clear()
    upload_target.pop(ADMIN_ID, None)
    restore_mode.discard(ADMIN_ID)

    await reply(
        update,
        "🧹 **Sab kuch clear ho gaya!**\n"
        "• Running bots stopped\n"
        "• `projects/`, `logs/` aur temp uploads saaf\n"
        "• Bots & events DB reset",
        reply_markup=main_menu_keyboard(),
    )


async def delete_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update):
        return
    if not context.args:
        await reply(update, "Usage: `/delete <name>`")
        return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found.")
        return
    await stop_process(name)
    child_ports.pop(name, None)
    shutil.rmtree(bot_dir(name), ignore_errors=True)
    (LOG_DIR / f"{name}.log").unlink(missing_ok=True)
    with db() as conn:
        conn.execute("DELETE FROM bots WHERE name=?", (name,))
        conn.execute("DELETE FROM events WHERE bot_name=?", (name,))
    upload_target.pop(ADMIN_ID, None)
    await reply(update, f"🗑️ Project `{name}` aur uske logs delete ho gaye.")


async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query:
        return
    user = update.effective_user
    chat = update.effective_chat
    if not user or user.id != ADMIN_ID or not chat or chat.type != ChatType.PRIVATE:
        await query.answer("⛔ Admin-only private action.", show_alert=True)
        return

    await query.answer()
    data = query.data or ""

    if data == "menu:metrics":
        await query.edit_message_text(
            build_metrics_text(),
            reply_markup=main_menu_keyboard(),
            parse_mode="Markdown",
        )
    elif data == "menu:list":
        await query.edit_message_text(
            build_bots_list_text(),
            reply_markup=main_menu_keyboard(),
            parse_mode="Markdown",
        )
    elif data == "menu:cycle":
        c = get_cycle_info()
        txt = (
            "📅 **Start Date & Railway Expiry Tracker**\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"• **Start Date:** `{c['start_str']}`\n"
            f"• **Current Day:** Day `{c['current_day']}` (`{c['elapsed_days']}` din beet chuke)\n"
            f"• **Remaining (30d cycle):** `{c['days_left']}` din\n"
            f"• **Reminders:** `25th` aur `29th` din automatic alert"
        )
        await query.edit_message_text(
            txt, reply_markup=main_menu_keyboard(), parse_mode="Markdown"
        )
    elif data == "menu:help":
        txt = (
            "📖 **Quick Commands**\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "• `/newbot <name>` • `/upload <name>` • `/restore`\n"
            "• `/ls <name>` • `/rm <name> <path>` • `/wipe <name>` • `/sh <name> <cmd>`\n"
            "• `/run <name>` • `/stop <name>` • `/restart <name>`\n"
            "• `/logs <name> [lines]` • `/entrypoint <name> <file.py>`\n"
            "• `/alldata [name]` • `/status` • `/list` • `/clean` • `/delete <name>`"
        )
        await query.edit_message_text(
            txt, reply_markup=main_menu_keyboard(), parse_mode="Markdown"
        )
    elif data == "action:alldata":
        await send_all_data_export(chat.id, context.application, None)
    elif data == "action:restore_prompt":
        restore_mode.add(ADMIN_ID)
        upload_target.pop(ADMIN_ID, None)
        await query.message.reply_text(
            "📥 **Restore Mode Active!**\n"
            "Ab apni purani `manager.sqlite3` ya `/alldata` backup `.zip` file bhejein — "
            "sabhi bots wahin se resume ho jayenge.",
            parse_mode="Markdown",
        )
    elif data == "action:reset_cycle":
        now = int(time.time())
        set_meta("cycle_start_ts", str(now))
        set_meta("reminded_day_25", "0")
        set_meta("reminded_day_29", "0")
        c = get_cycle_info()
        await query.edit_message_text(
            f"🔄 **Cycle Reset Ho Gaya!**\nNayi Start Date: `{c['start_str']}`",
            reply_markup=main_menu_keyboard(),
            parse_mode="Markdown",
        )


async def post_init(app: Application):
    global monitor_task, web_server, MAIN_LOOP, MAIN_APP
    MAIN_LOOP = asyncio.get_running_loop()
    MAIN_APP = app
    init_db()
    web_server = start_web_server()

    c = get_cycle_info()
    await notify(
        app,
        f"✅ Hosting Manager online hai.\n"
        f"🌐 Web URL: {PUBLIC_BASE_URL} (port {WEB_PORT})\n"
        f"📅 Start Date: {c['start_str']} (Day {c['current_day']}, {c['days_left']}d left)",
    )
    monitor_task = asyncio.create_task(background_monitor(app))

    to_recover = [row["name"] for row in all_bots() if row["desired_state"] == 1]
    if to_recover:
        await notify(app, f"♻️ Recovering {len(to_recover)} bot(s) after startup...")
        for name in to_recover:
            ok, msg = await launch_process(app, name)
            if not ok:
                await notify(app, f"❌ Recovery failed for '{name}': {msg}")


async def post_shutdown(app: Application):
    global monitor_task, web_server
    if monitor_task and not monitor_task.done():
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            pass
    if web_server is not None:
        try:
            web_server.shutdown()
            web_server.server_close()
        except Exception:
            pass
    for name in list(processes):
        await stop_process(name, preserve_desired=True)


def main():
    init_db()
    app = (
        Application.builder()
        .token(TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("newbot", newbot_command))
    app.add_handler(CommandHandler("upload", upload_command))
    app.add_handler(CommandHandler("ls", ls_command))
    app.add_handler(CommandHandler("rm", rm_command))
    app.add_handler(CommandHandler("wipe", wipe_command))
    app.add_handler(CommandHandler("sh", sh_command))
    app.add_handler(CommandHandler("run", run_command))
    app.add_handler(CommandHandler("stop", stop_command))
    app.add_handler(CommandHandler("restart", restart_command))
    app.add_handler(CommandHandler("logs", logs_command))
    app.add_handler(CommandHandler("entrypoint", entrypoint_command))
    app.add_handler(CommandHandler("alldata", alldata_command))
    app.add_handler(CommandHandler("restore", restore_command))
    app.add_handler(CommandHandler("cancel", cancel_command))
    app.add_handler(CommandHandler("list", list_command))
    app.add_handler(CommandHandler("status", status_command))
    app.add_handler(CommandHandler("metrics", status_command))
    app.add_handler(CommandHandler("resetcycle", reset_cycle_command))
    app.add_handler(CommandHandler("clean", clean_command))
    app.add_handler(CommandHandler("delete", delete_command))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(MessageHandler(filters.Document.ALL, document_handler))
    logger.info("Starting Telegram Hosting Manager")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
