import asyncio
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import time
import zipfile
from pathlib import Path, PurePosixPath
from typing import Optional

from telegram import Update
from telegram.constants import ChatType
from telegram.ext import (
    Application, CommandHandler, MessageHandler, ContextTypes, filters
)

TOKEN = os.environ["BOT_TOKEN"]
ADMIN_ID = int(os.environ["ADMIN_ID"])
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data")).resolve()
PROJECTS_DIR = DATA_DIR / "projects"
DB_PATH = DATA_DIR / "manager.sqlite3"
LOG_DIR = DATA_DIR / "logs"

for folder in (DATA_DIR, PROJECTS_DIR, LOG_DIR):
    folder.mkdir(parents=True, exist_ok=True)

MAX_UPLOAD = 20 * 1024 * 1024
MAX_ZIP_TOTAL = 120 * 1024 * 1024
MAX_ZIP_FILES = 1000
MAX_LOG_BYTES = 2 * 1024 * 1024
MAX_LOG_LINES = 1000
PIP_TIMEOUT = 600
RESTART_DELAY = 5

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger("host-manager")

# Runtime-only process registry. Persistent desired_state lives in SQLite.
processes: dict[str, asyncio.subprocess.Process] = {}
watchers: dict[str, asyncio.Task] = {}
restart_counts: dict[str, int] = {}
stopping: set[str] = set()
upload_target: dict[int, str] = {}


def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bots (
                name TEXT PRIMARY KEY,
                entrypoint TEXT NOT NULL DEFAULT 'main.py',
                desired_state INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_name TEXT NOT NULL,
                event TEXT NOT NULL,
                created_at INTEGER NOT NULL
            )
        """)


def event(name: str, message: str):
    with db() as conn:
        conn.execute(
            "INSERT INTO events(bot_name,event,created_at) VALUES(?,?,?)",
            (name, message[:500], int(time.time()))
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


async def reply(update: Update, text: str):
    if update.effective_message:
        await update.effective_message.reply_text(text)


async def admin_only(update: Update) -> bool:
    user = update.effective_user
    chat = update.effective_chat
    if not user or user.id != ADMIN_ID or not chat or chat.type != ChatType.PRIVATE:
        if update.effective_message:
            await update.effective_message.reply_text("⛔ Admin-only private command.")
        return False
    return True


async def notify(app: Application, text: str):
    # Split below Telegram's message-size ceiling.
    for offset in range(0, len(text), 3500):
        try:
            await app.bot.send_message(ADMIN_ID, text[offset:offset + 3500])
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
            data = path.read_bytes()[-MAX_LOG_BYTES // 2:]
            path.write_bytes(data)
    except OSError:
        pass


async def pip_install(name: str, directory: Path):
    req = directory / "requirements.txt"
    if not req.exists():
        return True, "No requirements.txt found; skipping dependency installation."
    venv = directory / ".venv"
    if not venv.exists():
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "venv", str(venv),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
        )
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=120)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return False, "Virtual environment creation timed out."
        if proc.returncode != 0:
            return False, out.decode(errors="replace")[-5000:]
    pip = venv / ("Scripts/pip.exe" if os.name == "nt" else "bin/pip")
    proc = await asyncio.create_subprocess_exec(
        str(pip), "install", "--disable-pip-version-check", "-r", str(req),
        cwd=str(directory),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=PIP_TIMEOUT)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return False, "pip install timed out after 10 minutes."
    output = out.decode(errors="replace")
    append_log(name, "\n[dependency installation]\n" + output)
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

    python = directory / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(directory),
        "PYTHONUNBUFFERED": "1",
        "PYTHONPATH": str(directory),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
    }
    # Only the project's own .env is passed to its process.
    env.update(load_env_file(name))
    log_path = LOG_DIR / f"{name}.log"
    log_handle = log_path.open("a", encoding="utf-8", errors="replace")
    log_handle.write(f"\n\n===== START {time.strftime('%Y-%m-%d %H:%M:%S')} =====\n")
    log_handle.flush()
    try:
        proc = await asyncio.create_subprocess_exec(
            str(python), "-u", str(script),
            cwd=str(directory),
            env=env,
            stdout=log_handle,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True
        )
    except Exception as exc:
        log_handle.close()
        return False, f"Could not start process: {exc}"
    # Keep a reference to the file handle until process exits.
    processes[name] = proc
    event(name, f"started pid={proc.pid}")
    watchers[name] = asyncio.create_task(
        watch_process(app, name, proc, log_handle)
    )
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
                conn.execute("UPDATE bots SET desired_state=0, updated_at=? WHERE name=?",
                             (int(time.time()), name))
            await notify(app, f"🛑 Auto-restart limit reached for '{name}'. Disabled until manually started.")


async def stop_process(name: str, preserve_desired: bool = False):
    proc = processes.get(name)
    stopping.add(name)
    if not preserve_desired:
        with db() as conn:
            conn.execute("UPDATE bots SET desired_state=0, updated_at=? WHERE name=?",
                         (int(time.time()), name))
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


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /newbot <name>"); return
    name = context.args[0]
    if not valid_name(name):
        await reply(update, "Invalid name. Use 1-32 letters, numbers, _ or -."); return
    directory = bot_dir(name)
    directory.mkdir(parents=True, exist_ok=True)
    now = int(time.time())
    with db() as conn:
        conn.execute("""INSERT INTO bots(name,entrypoint,desired_state,created_at,updated_at)
            VALUES(?, 'main.py', 0, ?, ?)
            ON CONFLICT(name) DO UPDATE SET updated_at=excluded.updated_at""",
            (name, now, now))
    upload_target[ADMIN_ID] = name
    await reply(update, f"📁 Project '{name}' ready.\nSend a ZIP, .py, requirements.txt or .env file now.\nThen use /run {name}.")


async def upload_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args or not valid_name(context.args[0]):
        await reply(update, "Usage: /upload <project_name>"); return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found. Create it with /newbot <name> first."); return
    upload_target[ADMIN_ID] = name
    await reply(update, f"📤 Send files for '{name}'. Accepted: .zip, .py, requirements.txt, .env.")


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
            # Reject symlinks and special files.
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
    if not await admin_only(update): return
    doc = update.effective_message.document
    if not doc: return
    name = upload_target.get(ADMIN_ID)
    if not name or not get_bot(name):
        await reply(update, "First use /newbot <name> or /upload <name>."); return
    filename = Path(doc.file_name or "upload.bin").name
    suffix = Path(filename).suffix.lower()
    if filename != ".env" and suffix not in (".zip", ".py", ".txt"):
        await reply(update, "Only .zip, .py, requirements.txt and .env are accepted."); return
    if filename.endswith(".txt") and filename != "requirements.txt":
        await reply(update, "Only requirements.txt is accepted as a .txt file."); return
    if doc.file_size and doc.file_size > MAX_UPLOAD:
        await reply(update, "File is too large. Maximum upload size is 20 MB (Telegram cloud Bot API download limit)."); return

    directory = bot_dir(name)
    directory.mkdir(parents=True, exist_ok=True)
    temp = DATA_DIR / f"upload_{ADMIN_ID}_{int(time.time())}_{filename}"
    try:
        tg_file = await doc.get_file()
        await tg_file.download_to_drive(custom_path=str(temp))
        if suffix == ".zip":
            count, size = safe_extract_zip(temp, directory)
            await reply(update, f"✅ ZIP extracted for '{name}'. Entries: {count}; uncompressed: {size // 1024} KB.")
        else:
            dest = directory / filename
            shutil.copy2(temp, dest)
            if filename == ".env":
                os.chmod(dest, 0o600)
                await reply(update, "🔐 .env saved (contents will not be echoed).")
            else:
                await reply(update, f"💾 Saved {filename} to '{name}'.")
    except (ValueError, zipfile.BadZipFile) as exc:
        await reply(update, f"❌ Upload rejected: {exc}")
    except Exception as exc:
        logger.exception("Upload failed")
        await reply(update, f"❌ Upload failed: {exc}")
    finally:
        temp.unlink(missing_ok=True)


async def run_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /run <name>"); return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found."); return
    with db() as conn:
        conn.execute("UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
                     (int(time.time()), name))
    restart_counts[name] = 0
    ok, message = await launch_process(context.application, name)
    await reply(update, message)


async def stop_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /stop <name>"); return
    await reply(update, await stop_process(context.args[0]))


async def restart_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /restart <name>"); return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found."); return
    await stop_process(name)
    with db() as conn:
        conn.execute("UPDATE bots SET desired_state=1, updated_at=? WHERE name=?",
                     (int(time.time()), name))
    restart_counts[name] = 0
    ok, message = await launch_process(context.application, name)
    await reply(update, message)


async def logs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /logs <name> [lines]"); return
    name = context.args[0]
    if not valid_name(name) or not get_bot(name):
        await reply(update, "Project not found."); return
    lines = 80
    if len(context.args) > 1:
        try: lines = max(1, min(int(context.args[1]), MAX_LOG_LINES))
        except ValueError: pass
    path = LOG_DIR / f"{name}.log"
    if not path.exists():
        await reply(update, "No logs yet."); return
    data = path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:]
    output = "\n".join(data) or "(empty log)"
    if len(output) > 3500:
        output = output[-3500:]
    await reply(update, f"📄 Logs: {name} (last {lines} lines)\n\n{output}")


async def entrypoint_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if len(context.args) != 2:
        await reply(update, "Usage: /entrypoint <name> <path/to/main.py>"); return
    name, entry = context.args
    if not get_bot(name):
        await reply(update, "Project not found."); return
    try:
        path = project_file(name, entry)
    except ValueError as exc:
        await reply(update, str(exc)); return
    if path.suffix.lower() != ".py" or not path.is_file():
        await reply(update, "Entrypoint must be an existing .py file inside the project."); return
    with db() as conn:
        conn.execute("UPDATE bots SET entrypoint=?, updated_at=? WHERE name=?",
                     (entry, int(time.time()), name))
    await reply(update, f"✅ Entrypoint set to {entry}.")


async def list_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    rows = all_bots()
    if not rows:
        await reply(update, "No projects saved. Use /newbot <name>."); return
    lines = []
    for row in rows:
        proc = processes.get(row["name"])
        running = bool(proc and proc.returncode is None)
        desired = "auto-start enabled" if row["desired_state"] else "manual"
        lines.append(f"{'🟢' if running else '⚪'} {row['name']} — {'RUNNING' if running else 'STOPPED'} — {desired} — {row['entrypoint']}")
    await reply(update, "\n".join(lines))


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    rows = all_bots()
    active = sum(1 for n, p in processes.items() if p.returncode is None)
    disk = shutil.disk_usage(DATA_DIR)
    await reply(update,
        "📊 Hosting Manager\n"
        f"Projects: {len(rows)}\nRunning: {active}\n"
        f"Storage used: {(disk.total-disk.free)//(1024*1024)} MB / {disk.total//(1024*1024)} MB\n"
        f"Database: {'OK' if DB_PATH.exists() else 'Missing'}\n"
        f"Data directory: {DATA_DIR}"
    )


async def delete_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    if not context.args:
        await reply(update, "Usage: /delete <name>"); return
    name = context.args[0]
    if not get_bot(name):
        await reply(update, "Project not found."); return
    await stop_process(name)
    shutil.rmtree(bot_dir(name), ignore_errors=True)
    (LOG_DIR / f"{name}.log").unlink(missing_ok=True)
    with db() as conn:
        conn.execute("DELETE FROM bots WHERE name=?", (name,))
        conn.execute("DELETE FROM events WHERE bot_name=?", (name,))
    upload_target.pop(ADMIN_ID, None)
    await reply(update, f"🗑️ Project '{name}' and its logs deleted.")


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await admin_only(update): return
    await reply(update,
        "🤖 Advanced Hosting Manager\n\n"
        "/newbot <name> — create project and select upload target\n"
        "/upload <name> — select existing project for uploads\n"
        "Send .zip / .py / requirements.txt / .env\n"
        "/run <name> — install requirements and start\n"
        "/stop <name> — stop\n"
        "/restart <name> — restart\n"
        "/logs <name> [lines] — view logs\n"
        "/entrypoint <name> <file.py> — set startup file\n"
        "/list — all projects\n/status — manager status\n"
        "/delete <name> — permanently delete project\n\n"
        "ZIP files are extracted into the selected project's folder."
    )


async def post_init(app: Application):
    init_db()
    await notify(app, "✅ Hosting Manager is online.")
    # Restore projects that were marked to run before Railway restarted.
    for row in all_bots():
        if row["desired_state"] == 1:
            name = row["name"]
            await notify(app, f"♻️ Recovering '{name}' after manager startup...")
            ok, msg = await launch_process(app, name)
            if not ok:
                await notify(app, f"❌ Recovery failed for '{name}': {msg}")


async def post_shutdown(app: Application):
    # Stop child processes but preserve desired_state for next deploy recovery.
    for name in list(processes):
        await stop_process(name, preserve_desired=True)


def main():
    init_db()
    app = Application.builder().token(TOKEN).post_init(post_init).post_shutdown(post_shutdown).build()
    app.add_handler(CommandHandler("start", help_command))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("newbot", start_command))
    app.add_handler(CommandHandler("upload", upload_command))
    app.add_handler(CommandHandler("run", run_command))
    app.add_handler(CommandHandler("stop", stop_command))
    app.add_handler(CommandHandler("restart", restart_command))
    app.add_handler(CommandHandler("logs", logs_command))
    app.add_handler(CommandHandler("entrypoint", entrypoint_command))
    app.add_handler(CommandHandler("list", list_command))
    app.add_handler(CommandHandler("status", status_command))
    app.add_handler(CommandHandler("delete", delete_command))
    app.add_handler(MessageHandler(filters.Document.ALL, document_handler))
    logger.info("Starting Telegram Hosting Manager")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()

