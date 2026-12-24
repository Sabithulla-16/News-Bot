<div align="center">

# 📰 Valtry News Bot

**A lightweight, fully async multi-user Telegram news bot that collects Google News RSS centrally and delivers personalized, deduplicated digests on your schedule.**

<a href="https://t.me/valtrynewsbot">
  <img src="https://img.shields.io/badge/Try%20Live%20on%20Telegram-%40valtrynewsbot-26A5E4?style=for-the-badge&logo=telegram&logoColor=white" alt="Try @valtrynewsbot on Telegram" />
</a>

<br />

[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![python-telegram-bot](https://img.shields.io/badge/python--telegram--bot-v21%2B-26A5E4?logo=telegram&logoColor=white)](https://python-telegram-bot.org/)
[![APScheduler](https://img.shields.io/badge/APScheduler-3.10%2B-4B8BBE)](https://apscheduler.readthedocs.io/)
[![PostgreSQL](https://img.shields.io/badge/Supabase%20%2F%20PostgreSQL-asyncpg-3ECF8E?logo=supabase&logoColor=white)](https://supabase.com/)
[![SQLite](https://img.shields.io/badge/SQLite-Fallback-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?logo=docker&logoColor=white)](Dockerfile)
[![Render](https://img.shields.io/badge/Deploy-Render-46E3B7?logo=render&logoColor=black)](render.yaml)
[![Last Commit](https://img.shields.io/github/last-commit/Sabithulla-16/News-Bot?color=blue)](https://github.com/Sabithulla-16/News-Bot/commits/main)
[![Repo Size](https://img.shields.io/github/repo-size/Sabithulla-16/News-Bot?color=informational)](https://github.com/Sabithulla-16/News-Bot)

<p>
  <a href="https://t.me/valtrynewsbot">Live Bot</a> •
  <a href="#-whats-new-schema-v2">Release Highlights</a> •
  <a href="#-features">Features</a> •
  <a href="#-architecture">Architecture</a> •
  <a href="#-bot-commands">Commands</a> •
  <a href="#-quick-start-local">Quick Start</a> •
  <a href="#%EF%B8%8F-deployment">Deploy</a>
</p>

</div>

---

## 🎉 What's New (Schema v2)

Highlights from the latest release line powering [@valtrynewsbot](https://t.me/valtrynewsbot):

- **Supabase Postgres (`asyncpg`) Backend** — Pooled, async PostgreSQL storage with single-transaction batch writes, idempotent `schema.sql` v2 migrations, and automatic fallback to PostgREST or local SQLite.
- **Claim-Before-Send Reliability** — Atomic `pending` claim in `delivery_history` before sending each digest item; promoted to `sent` on success, deleted on definite failure, and preserved on ambiguous network/timeout errors to prevent duplicate messages.
- **Smart Deduplication & Diversity** — Normalized `title_key` matching, trailing publisher suffix stripping, round-robin mixing across categories/keywords, and a max of 2 articles per publisher per digest.
- **Custom Keyword Feeds** — Track up to 5 sanitized keyword topics per user (`🔎 <keyword>`), protected by a global cap (`MAX_KEYWORD_FEEDS = 50`).
- **Quiet Hours & Paginated `/latest`** — Midnight-wrap quiet hours (e.g. `22:00 – 07:00`) for interval schedules plus stateless 10-item paging in `/latest` (up to 5 pages / 50 articles, 1 tap/sec throttle).
- **Admin Observability** — Admin-only `/stats` dashboard and debounced Telegram alerts for repeated feed failures, DB errors, and scheduler `EVENT_JOB_ERROR` events.

---

## ✨ Features

- **Centralized RSS Collection** — Fetches each unique `(topic, country)` Google News RSS feed once every 30 minutes across all subscribers instead of per user.
- **Conditional HTTP Caching** — Tracks `etag` and `last_modified` per feed in `feed_state` (`304 Not Modified`), retries transient `HTTPError` once, and aborts after 3 consecutive `429`/`503` responses.
- **Flexible Delivery Schedules** — Interval digests (`30m`, `1h`, `3h`) or daily digests (`08:00`, `18:00`) in each user's local timezone.
- **Hardened Collector & Batch Saves** — Shared `feed_fetch_lock`, capped background first-fetch when users update preferences, and safe indexing free of btree key-overflow issues.
- **Automatic 7-Day Retention** — Daily cleanup job at `03:00` purges old articles, tags, delivery history, and stale `feed_state` rows to stay well within free-tier DB limits.
- **Render-Ready Health Endpoint** — Minimal stdlib `asyncio.start_server` listener responds `200 OK` on `/`, `/health`, and `/healthz` whenever `PORT` is set.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    U["Telegram Users"] <-->|"Long Polling (PTB v21)"| B["newsbot.main"]
    B --> S["APScheduler"]
    S -->|"Every 30m"| C["Collector"]
    S -->|"Every 5m"| D["Distributor"]
    S -->|"Daily 03:00"| M["Maintenance (7d Retention)"]
    C -->|"ETag / Last-Modified"| G["Google News RSS"]
    C --> DB[("Supabase Postgres (asyncpg)\nPostgREST / SQLite Fallback")]
    D -->|"Claim-Before-Send"| DB
    D -->|"Rate-Limited Digests"| U
    M --> DB
    B -.->|"If PORT is set"| H["GET /health (200 OK)"]
```

### Storage Backends

The bot automatically selects the best available backend at startup:

| Priority | Backend | Trigger | Best For |
| :---: | --- | --- | --- |
| 1 | **Supabase / PostgreSQL (`asyncpg`)** | `DATABASE_URL` is set | Production (Render, VPS, Docker) |
| 2 | **Supabase PostgREST** | `SUPABASE_URL` + `SUPABASE_SERVICE_ROLE_KEY` | Environments without direct PG pooler access |
| 3 | **Local SQLite (`aiosqlite`)** | Neither set | Local development & quick testing |

---

## 🤖 Bot Commands

Start chatting with **[@valtrynewsbot](https://t.me/valtrynewsbot)** and send `/start` to configure your feed.

| Command | Description |
| --- | --- |
| `/start` | Onboard and initialize your profile & preferences |
| `/preferences` | View and update your full preferences menu |
| `/categories` | Choose your news categories |
| `/countries` | Select countries or `Worldwide` (expands to US, UK, India, Australia) |
| `/keywords` | Add or remove up to 5 custom keyword topics |
| `/timezone` | Set your local timezone (default: `Asia/Kolkata`) |
| `/quiet` | Configure quiet hours for interval deliveries (supports midnight wrap) |
| `/latest` | Browse the latest matching news (10 per page, up to 50 items) |
| `/pause` | Temporarily pause scheduled digests |
| `/resume` | Resume scheduled digests |
| `/help` | Show available commands and usage info |
| `/unsubscribe` | Deactivate your subscription |
| `/stats` | *(Admin only)* View bot health, subscriber counts, and collector/distributor metrics |

<details>
<summary><b>📚 Supported Categories (15), Countries (11) & Frequencies (5)</b></summary>
<br />

- **Categories:** `Technology` · `Artificial Intelligence` · `Business` · `Finance` · `Startups` · `Politics` · `World News` · `Sports` · `Science` · `Health` · `Entertainment` · `Cryptocurrency` · `Education` · `Environment` · `Space`
- **Countries:** `Worldwide` *(expands to US, UK, India, Australia)* · `India` · `United States` · `United Kingdom` · `Germany` · `France` · `Japan` · `China` · `Singapore` · `Australia` · `Canada`
- **Delivery Frequencies:** `Every 30 min` · `Every 1 hour` · `Every 3 hours` · `Morning digest (08:00)` *(default)* · `Evening digest (18:00)`

</details>

---

## 📁 Project Structure

```text
News-Bot/
├── newsbot/
│   ├── main.py            # Entrypoint, PTB polling, APScheduler, /health server
│   ├── config.py          # Env loading, constants, categories/countries, logging
│   ├── handlers.py        # Bot commands, inline keyboards, callback & text handlers
│   ├── feeds.py           # Category/keyword/country mappings & RSS URL builder
│   ├── collector.py       # Google News RSS fetcher, ETag caching, dedupe, batch saves
│   ├── distributor.py     # Scheduling, quiet hours, claim-before-send, rate limiter
│   ├── maintenance.py     # Daily 7-day retention cleanup
│   ├── alerts.py          # Debounced admin Telegram alerts
│   ├── pg_db.py           # Supabase / PostgreSQL backend (asyncpg)
│   ├── supabase_db.py     # Backend selector & Supabase PostgREST fallback
│   └── db.py              # Local SQLite backend (aiosqlite)
├── supabase/
│   └── schema.sql         # Idempotent Postgres v2 schema & RLS policies
├── scripts/
│   └── migrate_sqlite_to_supabase.py  # One-off user/preferences migration script
├── tests/
│   └── test_newsbot.py    # Unit, SQLite & optional Postgres integration tests
├── Dockerfile             # Production container image (Python 3.11-slim)
├── render.yaml            # Render Web Service blueprint
├── newsbot.service        # systemd unit file for VPS deployment
├── .env.example           # Environment variable template
└── requirements.txt       # Python dependencies
```

---

## 🚀 Quick Start (Local)

1. **Clone the repository**
   ```bash
   git clone https://github.com/Sabithulla-16/News-Bot.git
   cd News-Bot
   ```

2. **Create a virtual environment and install dependencies**
   ```bash
   python -m venv .venv
   # Linux / macOS
   source .venv/bin/activate
   # Windows PowerShell
   .venv\Scripts\Activate.ps1

   pip install -r requirements.txt
   ```

3. **Configure environment variables**
   ```bash
   cp .env.example .env
   ```
   Set at least `BOT_TOKEN` (from [@BotFather](https://t.me/BotFather)). Without `DATABASE_URL` or Supabase credentials, the bot automatically uses a local SQLite database (`data/newsbot.db`).

4. **Run the bot**
   ```bash
   python -m newsbot.main
   ```

---

## ⚙️ Environment Variables

| Variable | Required | Default | Description |
| --- | :---: | --- | --- |
| `BOT_TOKEN` | Yes | — | Telegram bot token from `@BotFather` |
| `DATABASE_URL` | Recommended | — | Supabase Postgres **pooler** connection string (`asyncpg`) |
| `DB_POOL_MIN_SIZE` | No | `1` | Minimum `asyncpg` pool connections |
| `DB_POOL_MAX_SIZE` | No | `5` | Maximum `asyncpg` pool connections |
| `SUPABASE_URL` | Fallback | — | Supabase project URL for PostgREST fallback (used only if `DATABASE_URL` is unset) |
| `SUPABASE_SERVICE_ROLE_KEY` | Fallback | — | Service role key for PostgREST fallback |
| `ADMIN_TELEGRAM_IDS` | No | — | Comma-separated numeric Telegram IDs for `/stats` and alerts |
| `PORT` | No | — | Enables minimal `GET /health` HTTP server (set automatically by Render) |
| `DB_PATH` | No | `data/newsbot.db` | SQLite database file path (local fallback) |
| `LOG_FILE` | No | `logs/newsbot.log` | Rotating log file path (5 MB × 3 backups) |
| `LOG_LEVEL` | No | `INFO` | Logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |

> **Admin Auto-Promotion:** If no admin exists in the database yet, the earliest registered user is automatically promoted to admin.

---

## 🗄️ Supabase Setup

1. Create a project at [supabase.com](https://supabase.com).
2. Open **SQL Editor** and run [supabase/schema.sql](supabase/schema.sql) (idempotent; safe for fresh installs and upgrades from v1).
3. Copy your **Pooler connection string** from **Project Settings → Database → Connection string → Transaction pooler (`6543`) or Session pooler (`5432`)**.
   > **Why not the direct host?** Newer Supabase projects use IPv6-only direct database hosts (`db.<ref>.supabase.com`), which can fail to connect from IPv4 hosts like Render. Always use the pooler URL (`aws-0-<region>.pooler.supabase.com`).
4. **Security (RLS):** All 8 tables have Row Level Security enabled with privileges revoked from `anon` and `authenticated`. The bot connects server-side using a privileged credential (`DATABASE_URL` or `SUPABASE_SERVICE_ROLE_KEY`), so user data is inaccessible via public client keys.
5. **Free-Tier Storage:** `RETENTION_DAYS = 7` cleans up old articles, tags, delivery history, and unused `feed_state` rows daily at `03:00` to keep the database well under Supabase's 500 MB free-tier limit.

---

## ☁️ Deployment

### Option 1: Render (Blueprint included)
This repository includes a ready-to-use [render.yaml](render.yaml).

- **Start command:** `python -m newsbot.main`
- **Health endpoint:** When `PORT` is set by Render, a lightweight stdlib `asyncio.start_server` listener responds `200 OK` on `/`, `/health`, and `/healthz`.
- **Preventing sleep on Free Tier:** Render free Web Services sleep after 15 minutes of inactivity, pausing polling and APScheduler. Ping `https://<your-service>.onrender.com/health` every 10 minutes using an uptime monitor (e.g., UptimeRobot or cron-job.org).

> **Important — Run ONE instance only:** Telegram long polling allows only one active `getUpdates` connection per `BOT_TOKEN`. Running multiple instances (e.g., Render + local machine) causes HTTP `409 Conflict` errors. The global error handler logs a safe warning without exposing `BOT_TOKEN` so the surviving instance continues running.

### Option 2: Docker
```bash
docker build -t news-bot .
docker run -d --name news-bot --env-file .env --restart unless-stopped news-bot
```

### Option 3: Linux VPS (`systemd`)
A sample unit file is provided at [newsbot.service](newsbot.service) (configured with `Restart=always` and `MemoryMax=256M`).

---

## 🧪 Testing

Run pure-function and SQLite tests with no external services required:
```bash
pytest -v
```

To include PostgreSQL integration tests (creates and drops a temporary schema automatically):
```bash
# Linux / macOS
export TEST_DATABASE_URL="postgresql://..."
pytest -v

# Windows PowerShell
$env:TEST_DATABASE_URL="postgresql://..."
pytest -v
```

<details>
<summary><b>🔄 One-Off SQLite → Supabase Migration</b></summary>
<br />

If migrating existing subscribers from a local SQLite database:
```bash
DATABASE_URL="postgresql://..." python scripts/migrate_sqlite_to_supabase.py data/newsbot.db
```
Copies `users` and `user_preferences` idempotently (articles expire after 7 days automatically).

</details>

---

<div align="center">

Built with Python & `python-telegram-bot` • Try it now: **[@valtrynewsbot](https://t.me/valtrynewsbot)**

</div>
