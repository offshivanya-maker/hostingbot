import asyncio
from datetime import datetime, timezone
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
import time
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

# Alert & monitoring settings (customizable via env vars)
MEM_ALERT_PERCENT = float(os.environ.get("MEM_ALERT_PERCENT", "85.0"))
MEM_ALERT_COOLDOWN_SEC = int(os.environ.get("MEM_ALERT_COOLDOWN_SEC", "900"))  # 15 min
MONITOR_INTERVAL_SEC = int(os.environ.get("MONITOR_INTERVAL_SEC", "30"))
RAILWAY_CYCLE_DAYS = int(os.environ.get("RAILWAY_CYCLE_DAYS", "30"))

for folder in (DATA_DIR, PROJECTS_DIR, LOG_DIR):
    folder.mkdir(parents=True, exist_ok=True)

MAX_UPLOAD = 20 * 1024 * 1024
MAX_TG_SEND_BYTES = 48 * 1024 * 1024  # Safe limit under Telegram's 50 MB bot upload cap
MAX_ZIP_TOTAL = 120 * 1024 * 1024
MAX_ZIP_FILES = 1000
MAX_LOG_BYTES = 2 * 1024 * 1024
MAX_LOG_LINES = 1000
PIP_TIMEOUT = 600
RESTART_DELAY = 5

SKIP_EXPORT_DIRS = {".venv", "venv", "__pycache__", ".git", ".pytest_cache", ".mypy_cache"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("host-manager")

# Runtime-only process registry. Persistent desired_state lives in SQLite.
processes: dict[str, asyncio.subprocess.Process] = {}
watchers: dict[str, asyncio.Task] = {}
restart_counts: dict[str, int] = {}
stopping: set[str] = set()
upload_target: dict[int, str] = {}
monitor_task: asyncio.Task | None = None
last_mem_alert_ts: float = 0.0
MANAGER_BOOT_TS: float = time.time()


def db():
    conn = sqlite3.connect(DB_PATH)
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
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES('reminded_day_25', '0')",
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES('reminded_day_29', '0')",
        )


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
    """Returns (used_mb, limit_mb) for the current Linux container if available."""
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
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📊 Status & Metrics", callback_data="menu:metrics"),
                InlineKeyboardButton("🤖 My Bots", callback_data="menu:list"),
            ],
            [
                InlineKeyboardButton("📅 Start Date & Expiry", callback_data="menu:cycle"),
                InlineKeyboardButton("📦 Export All Data", callback_data="action:alldata"),
            ],
            [
                InlineKeyboardButton("📖 Help & Commands", callback_data="menu:help"),
                InlineKeyboardButton("🔄 Reset Cycle Date", callback_data="action:reset_cycle"),
            ],
        ]
    )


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
    rel = PurePosixPath(relative)
    if rel.is_absolute() or not rel.parts or any(p in ("..", "") for p in rel.parts):
        raise ValueError("Invalid file path.")
    result = (base / Path(*rel.parts)).resolve()
    if base not in result.parents:
        raise ValueError("Path escapes project directory.")
    return result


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

    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(directory),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": str(directory),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
    }
    env.update(load_env_file(name))
    log_path = LOG_DIR / f"{name}.log"
    log_handle = log_path.open("a", encoding="utf-8", errors="replace")
    log_handle.write(f"\n\n===== START {time.strftime('%Y-%m-%d %H:%M:%S')} =====\n")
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
    event(name, f"started pid={proc.pid}")
    watchers[name] = asyncio.create_task(watch_process(app, name, proc, log_handle))
    if announce:
        await notify(app, f"🟢 '{name}' started (PID {proc.pid}).")
    return True, f"🟢 Started '{name}' (PID {proc.pid})."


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
    """Recursively adds a directory to ZipFile while skipping virtualenvs & cache dirs."""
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
    """Creates a consistent SQLite backup of manager.sqlite3."""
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
    """
    Creates backup ZIP archive(s) inside a temporary directory.
    Returns (temp_dir_path, [(zip_path, caption), ...]).
    """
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

    # Full export of all hosted bots + logs + manager DB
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

    # If combined ZIP exceeds Telegram's 50 MB limit, split per bot + manager logs/db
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
            fc, rb = _add_dir_to_zip(zf, bfolder, f"projects/{bfolder.name}")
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
        "Apne Python bots ko upload, run, monitor aur manage karein ek hi jagah se.\n\n"
        f"🤖 **Active Bots:** `{active}` / `{len(rows)}`\n"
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
        "• `/upload <name>` — Existing project select kare\n"
        "• File bhejein: `.zip`, `.py`, `requirements.txt`, `.env`\n"
        "• `/entrypoint <name> <file.py>` — Startup file set kare\n"
        "• `/alldata [name]` — Sabhi bots (ya kisi ek bot) ka saara data ZIP mein bheje\n"
        "• `/delete <name>` — Project aur logs permanently delete kare\n"
        "• `/clean` — Sabhi bots stop karke projects, logs aur DB reset kare\n\n"
        "**▶️ Process Control:**\n"
        "• `/run <name>` — Main env mein dependencies install karke bot start kare\n"
        "• `/stop <name>` — Bot stop kare\n"
        "• `/restart <name>` — Bot restart kare\n"
        "• `/logs <name> [lines]` — Live/recent logs dekhein (default 80)\n\n"
        "**📊 System, Memory & Expiry Tracker:**\n"
        "• `/list` — Sabhi projects ki list aur status\n"
        "• `/status` ya `/metrics` — CPU, RAM, Disk, Uptime & Cycle info\n"
        "• `/resetcycle` — Start date aaj se reset kare (25th & 29th day alert ke liye)\n\n"
        "💡 *Tip:* Jab RAM `{:.0f}%` se upar jayegi to automatic alert aayega, aur start date ke **25th** aur **29th** din Railway expiry yaad dilaya jayega."
    ).format(MEM_ALERT_PERCENT)
    await reply(update, help_text, reply_markup=main_menu_keyboard())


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
    upload_target[ADMIN_ID] = name
    await reply(
        update,
        f"📁 Project `{name}` ready hai.\n"
        f"Ab `.zip`, `.py`, `requirements.txt` ya `.env` bhejein.\n"
        f"Phir `/run {name}` chalayein.",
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
    upload_target[ADMIN_ID] = name
    await reply(
        update,
        f"📤 `{name}` ke liye files bhejein. Allowed: `.zip`, `.py`, `requirements.txt`, `.env`.",
    )


def safe_extract_zip(archive: Path, destination: Path):
    total = 0
    count = 0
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
            target = (destination / Path(*p.parts)).resolve()
            if destination.resolve() not in target.parents:
                raise ValueError("ZIP entry escapes project directory.")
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
    name = upload_target.get(ADMIN_ID)
    if not name or not get_bot(name):
        await reply(update, "Pehle `/newbot <name>` ya `/upload <name>` use karein.")
        return
    filename = Path(doc.file_name or "upload.bin").name
    suffix = Path(filename).suffix.lower()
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
                f"✅ `{name}` mein ZIP extract ho gayi. Entries: `{count}`; size: `{size // 1024} KB`.",
            )
        else:
            dest = directory / filename
            shutil.copy2(temp, dest)
            if filename == ".env":
                os.chmod(dest, 0o600)
                await reply(update, "🔐 `.env` save ho gayi (security ke liye contents hide hain).")
            else:
                await reply(update, f"💾 `{filename}` ko `{name}` mein save kar diya.")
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
    with db() as conn:
        conn.execute(
            "UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
            (int(time.time()), name),
        )
    restart_counts[name] = 0
    _, message = await launch_process(context.application, name)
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
    await stop_process(name)
    with db() as conn:
        conn.execute(
            "UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
            (int(time.time()), name),
        )
    restart_counts[name] = 0
    _, message = await launch_process(context.application, name)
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
    path = LOG_DIR / f"{name}.log"
    if not path.exists():
        await reply(update, "Abhi koi logs nahi hain.")
        return
    data = path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:]
    output = "\n".join(data) or "(empty log)"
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
        return "📭 Abhi koi project save nahi hai. `/newbot <name>` se banayein."
    lines = ["🤖 **All Projects**", "━━━━━━━━━━━━━━━━━━━━"]
    for row in rows:
        proc = processes.get(row["name"])
        running = bool(proc and proc.returncode is None)
        desired = "auto-start" if row["desired_state"] else "manual"
        lines.append(
            f"{'🟢' if running else '⚪'} `{row['name']}` — "
            f"**{'RUNNING' if running else 'STOPPED'}** ({desired}) • `{row['entrypoint']}`"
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
    upload_target.pop(ADMIN_ID, None)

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
            "• `/newbot <name>` — Create project\n"
            "• `/upload <name>` — Select target project\n"
            "• `/run <name>` • `/stop <name>` • `/restart <name>`\n"
            "• `/logs <name> [lines]` • `/entrypoint <name> <file.py>`\n"
            "• `/alldata [name]` — Export all bots data ZIP\n"
            "• `/status` • `/metrics` • `/list` • `/clean` • `/delete <name>`"
        )
        await query.edit_message_text(
            txt, reply_markup=main_menu_keyboard(), parse_mode="Markdown"
        )
    elif data == "action:alldata":
        await send_all_data_export(chat.id, context.application, None)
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
    global monitor_task
    init_db()
    c = get_cycle_info()
    await notify(
        app,
        f"✅ Hosting Manager online hai.\n"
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
    global monitor_task
    if monitor_task and not monitor_task.done():
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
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
    app.add_handler(CommandHandler("run", run_command))
    app.add_handler(CommandHandler("stop", stop_command))
    app.add_handler(CommandHandler("restart", restart_command))
    app.add_handler(CommandHandler("logs", logs_command))
    app.add_handler(CommandHandler("entrypoint", entrypoint_command))
    app.add_handler(CommandHandler("alldata", alldata_command))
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
