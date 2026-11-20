# Advanced Telegram Bot Hosting Manager (Railway)

A Telegram-controlled manager for running **trusted Python projects** inside a Railway service.

## Features

- Upload ZIP, `.py`, `requirements.txt`, and `.env` files through Telegram.
- Separate project folders and virtual environments.
- Start, stop, restart, list, status, delete, and log commands.
- SQLite metadata database.
- Persistent project files and logs when Railway Volume is mounted at `/data`.
- Auto-start recovery for projects marked as running.
- Crash notification and bounded automatic restart attempts.
- ZIP path traversal, symlink, file-count, and uncompressed-size checks.
- Private-chat admin authorization.

## Important security warning

This is a **trusted-code runner, not a secure multi-tenant sandbox**. Uploaded Python programs execute inside the same Railway container and operating-system account as the manager. A malicious or compromised project may access files, network resources, and process information available to that account. It may also consume CPU, memory, storage, or network bandwidth.

Only upload code you own or have audited. Do not use this service to run untrusted third-party Python. For strong isolation, run each project in a separate container/service with separate credentials and resource limits. The per-project virtual environment separates Python packages; it does **not** provide a security boundary.

Do not place the manager's `BOT_TOKEN` or other manager secrets in project `.env` files. Project processes receive a deliberately small environment plus their own `.env`, but same-container execution is not a hard security boundary.

## Project structure

```text
railway-telegram-hosting-manager/
├── app/
│   └── main.py
├── Dockerfile
├── railway.json
├── requirements.txt
├── .dockerignore
├── .gitignore
└── README.md
```

## Deploy on Railway

1. Create a Telegram bot with **@BotFather** and copy its token.
2. Find your Telegram numeric user ID (for example, with a trusted ID bot).
3. Push this project to a private GitHub repository.
4. In Railway, create a new project and deploy the GitHub repository.
5. In the Railway service's **Variables**, add:
   - `BOT_TOKEN` = token from BotFather
   - `ADMIN_ID` = your numeric Telegram user ID
   - `DATA_DIR` = `/data`
6. Add a Railway **Volume** to the service and mount it at `/data`.
7. Deploy. The Dockerfile and `railway.json` define the build and start command.
8. Open your Telegram bot in a private chat and send `/start`.

The service uses long polling; a public domain is not required. Keep the Railway service running. Railway usage and volume pricing/limits depend on your plan; check the current Railway dashboard before deploying.

## First use

```text
/newbot myproject
```

Then send the project's ZIP file as a Telegram document. The ZIP should contain `main.py` at its root, or configure another path:

```text
/entrypoint myproject src/bot.py
```

Optional files:
- `requirements.txt`
- `.env`
- other `.py` and data files

Start it:

```text
/run myproject
```

Other commands:

```text
/list
/status
/logs myproject
/logs myproject 200
/restart myproject
/stop myproject
/delete myproject
```

To upload more files to an existing project:

```text
/upload myproject
```

Then send the file(s).

## .env format

Upload a file literally named `.env`:

```dotenv
API_KEY=replace_me
BOT_TOKEN_FOR_CHILD=replace_me
DEBUG=false
```

The `.env` content is not echoed in Telegram. File permissions are set to `0600` where supported. Avoid sending secrets in ordinary chat text.

## Operational notes and limitations

- Railway restarts the manager process during deploys or failures. A mounted Volume preserves `/data`; without it, project files, SQLite data, and logs may be lost.
- SQLite is suitable for one manager instance. Do not scale this service to multiple replicas; the in-memory process registry is not shared.
- Child Python processes run in the same container. They can be terminated when Railway restarts or replaces the service.
- Auto-restart is limited to five attempts per process failure sequence. A new manual `/run` resets the counter.
- Logs are kept per project and rotated approximately at 2 MB. `/logs` shows the most recent lines.
- The Telegram cloud Bot API download limit is 20 MB per file for this setup. The ZIP extractor rejects path traversal and symlinks and limits the archive to 1,000 entries and 120 MB uncompressed.
- Telegram Bot API file-download limits and Railway resource limits still apply.
- Dependency installation can take up to 10 minutes. Very large or native dependencies may fail due to Railway build/runtime constraints.
- `requirements.txt` is executed by pip. Treat it as trusted input too.
- `/delete` is destructive and cannot be undone.
- The manager is designed for one admin and one Railway instance.

## Troubleshooting

**Bot does not reply**
- Confirm `BOT_TOKEN` is correct.
- Confirm `ADMIN_ID` is your numeric Telegram user ID.
- Check Railway deployment logs for startup errors.

**Project fails to start**
- Use `/logs projectname`.
- Confirm the entrypoint exists.
- Confirm `requirements.txt` has valid package pins.
- Confirm the project can run under the Python version in the Docker image.

**Files disappear after redeploy**
- Confirm a Railway Volume is mounted at `/data`.
- Confirm `DATA_DIR=/data`.

**Dependency install fails**
- Check the saved log output and Railway memory/disk limits.
- Remove unused packages or native build dependencies that are unavailable.

## Updating

Push changes to GitHub and redeploy the Railway service. Keep the same `/data` volume mounted to retain projects, database, and logs.
