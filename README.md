# Personalized Telegram News Bot

A lightweight, fully async multi-user Telegram news bot in Python (`python-telegram-bot` v21+ long polling + `APScheduler`). It collects Google News RSS centrally once per unique `(topic, country)` pair, stores articles in **Supabase Postgres** (`asyncpg`) with automatic fallback to **Supabase PostgREST** or **local SQLite**, enforces a hard 7-day retention limit (`RETENTION_DAYS = 7`), and delivers personalized digests with claim-before-send deduplication.

## Features
- **Commands:** `/start`, `/preferences`, `/categories`, `/countries`, `/keywords`, `/timezone`, `/quiet`, `/latest`, `/pause`, `/resume`, `/help`, `/unsubscribe`
- **Admin-only:** `/stats` + debounced Telegram alerts (feed failures ≥ 3 cycles, DB errors, `EVENT_JOB_ERROR`)
- **Same-story dedupe & diversity:** `title_key` normalization, trailing publisher suffix stripping, round-robin selection across categories/keywords, max 2 articles per publisher
- **Claim-before-send:** Atomic `pending` claim in `delivery_history` before sending, promoted to `sent` on success, deleted on definite failure, preserved on ambiguous timeout/network errors
- **`/latest` paging:** 10 compact items per page, split at item boundaries, stateless `Next 10 ➡️` button (max 5 pages / 50 articles), 1 tap/sec throttle
- **Custom keyword topics:** Up to 5 per user, sanitized, global cap `MAX_KEYWORD_FEEDS = 50`, displayed as `🔎 <keyword>`
- **Quiet hours:** Applies to interval frequencies (30m / 1h / 3h), supports midnight wrap (e.g. `22:00 – 07:00`)
- **Collector efficiency:** Single-transaction batch writes, `feed_state` with ETag / `Last-Modified` (`304`), 1 retry on transient `HTTPError`, abort after 3 consecutive `429`/`503`, shared `feed_fetch_lock`, capped background first-fetch on preference save

## Supabase Setup
1. Create a project at https://supabase.com.
2. Open **SQL Editor** and run [schema.sql](supabase/schema.sql) (idempotent; safe for fresh and existing v1 databases).
3. Find your **Pooler connection string**:
   - **Project Settings → Database → Connection string → Transaction pooler (port `6543`) or Session pooler (port `5432`)**.
   - **Why not the direct host?** Supabase's direct DB hostname (`db.<ref>.supabase.co`) is IPv6-only on newer projects, which can fail to connect from **Render** (IPv4). Always use the **pooler** URL (`aws-0-<region>.pooler.supabase.com`).
4. **Why RLS is enabled with no public policies:** All 8 tables have Row Level Security enabled and privileges revoked from `anon` and `authenticated`. The bot connects server-side with a privileged database role (`DATABASE_URL` or `SUPABASE_SERVICE_ROLE_KEY`), so user data is completely inaccessible to public client keys.
5. **500 MB free-tier limit:** `RETENTION_DAYS = 7` deletes articles, tags, delivery history, and unused `feed_state` rows older than 7 days every night at `03:00` (no backups stored), keeping the database well under 500 MB.

## Render Deployment
- **Important — ONE instance only:** Telegram long polling allows only one active `getUpdates` connection per `BOT_TOKEN`. Running two instances (e.g., Render + your laptop, or scaling > 1) causes HTTP **409 Conflict** errors.
- **How PTB handles `Conflict`:** In `python-telegram-bot` v21+, `get_updates` raises `telegram.error.Conflict` inside the polling retry loop. Our global error handler catches `Conflict`, logs a clear warning (without exposing `BOT_TOKEN`), and avoids crashing the process so the surviving instance keeps running cleanly.
- **Start command:** `python -m newsbot.main`
- **Environment variables:**
  - `BOT_TOKEN` (required)
  - `DATABASE_URL` (recommended — Supabase pooler URL)
  - *(or fallback: `SUPABASE_URL` + `SUPABASE_SERVICE_ROLE_KEY`)*
  - `ADMIN_TELEGRAM_IDS` (optional comma-separated Telegram user IDs; earliest DB user is also promoted to admin automatically if none exists)
  - `DB_POOL_MIN_SIZE=1`, `DB_POOL_MAX_SIZE=5`
  - `LOG_LEVEL=INFO`
- **Health endpoint:** When `PORT` is set by Render, a minimal stdlib `asyncio.start_server` responder listens on `0.0.0.0:$PORT` and answers `GET /health` (and `/`, `/healthz`) with `200 OK`. It does nothing when `PORT` is unset.
- **Free-tier sleeping:** Render free Web Services sleep after 15 minutes without incoming HTTP traffic, which pauses polling and APScheduler. Ping `https://<your-service>.onrender.com/health` every 10 minutes (e.g. UptimeRobot / cron-job.org).

## Running Tests
Pure-function and SQLite tests run with no extra setup:
```bash
pytest -v
```
To also run the Postgres integration tests (creates a unique temporary schema per session and drops it afterward):
```bash
export TEST_DATABASE_URL="postgresql://..."
pytest -v
```
*(In PowerShell: `$env:TEST_DATABASE_URL="postgresql://..."; pytest -v`)*

## One-Off SQLite → Supabase Migration
If moving existing users from local SQLite:
```bash
DATABASE_URL="postgresql://..." python scripts/migrate_sqlite_to_supabase.py data/newsbot.db
```
Copies `users` and `user_preferences` idempotently (articles expire in 7 days anyway).
