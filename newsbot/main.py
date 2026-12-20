"""Application entrypoint: Telegram long polling + APScheduler jobs."""

from __future__ import annotations

import asyncio
import logging
import os

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from telegram import Update
from telegram.ext import Application, CallbackQueryHandler, CommandHandler

from newsbot.collector import collect_feeds
from newsbot.config import (
    BOT_TOKEN,
    COLLECT_INTERVAL_MINUTES,
    DB_PATH,
    DEFAULT_TIMEZONE,
    DISTRIBUTE_INTERVAL_MINUTES,
    MAINTENANCE_HOUR,
    MAINTENANCE_MINUTE,
    SUPABASE_SERVICE_ROLE_KEY,
    SUPABASE_URL,
    setup_logging,
)
from newsbot.db import Database
from newsbot.distributor import RateLimiter, distribute_digests
from newsbot.supabase_db import SupabaseDatabase, create_database
from newsbot.handlers import (
    cmd_categories,
    cmd_countries,
    cmd_help,
    cmd_latest,
    cmd_pause,
    cmd_preferences,
    cmd_resume,
    cmd_start,
    cmd_unsubscribe,
    handle_callback,
)
from newsbot.maintenance import run_maintenance

logger = logging.getLogger(__name__)


async def _handle_health_request(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    """Minimal HTTP/1.1 responder for Render port binding and /healthz pings."""
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        # Drain remaining headers quietly
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not line or line in (b"\r\n", b"\n"):
                break

        path = b"/"
        parts = request_line.split()
        if len(parts) >= 2:
            path = parts[1].split(b"?", 1)[0]

        if path in (b"/", b"/healthz", b"/health"):
            body = b"ok\n"
            status = b"200 OK"
        else:
            body = b"not found\n"
            status = b"404 Not Found"

        response = (
            b"HTTP/1.1 " + status + b"\r\n"
            b"Content-Type: text/plain; charset=utf-8\r\n"
            b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
            b"Connection: close\r\n\r\n" + body
        )
        writer.write(response)
        await writer.drain()
    except (asyncio.TimeoutError, ConnectionError):
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


async def post_init(application: Application) -> None:
    """Connect the database, start APScheduler, and bind optional health endpoint."""
    db: Database | SupabaseDatabase = application.bot_data["db"]
    rate_limiter: RateLimiter = application.bot_data["rate_limiter"]

    await db.connect()

    port_raw = os.getenv("PORT", "").strip()
    if port_raw:
        port = int(port_raw)
        health_server = await asyncio.start_server(_handle_health_request, "0.0.0.0", port)
        application.bot_data["health_server"] = health_server
        logger.info("Health endpoint listening on 0.0.0.0:%d (/healthz)", port)

    scheduler = AsyncIOScheduler(timezone=DEFAULT_TIMEZONE)
    scheduler.add_job(
        collect_feeds,
        trigger=IntervalTrigger(minutes=COLLECT_INTERVAL_MINUTES),
        args=[db],
        id="collect_feeds",
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )
    scheduler.add_job(
        distribute_digests,
        trigger=IntervalTrigger(minutes=DISTRIBUTE_INTERVAL_MINUTES),
        args=[application.bot, db, rate_limiter],
        id="distribute_digests",
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )
    scheduler.add_job(
        run_maintenance,
        trigger=CronTrigger(hour=MAINTENANCE_HOUR, minute=MAINTENANCE_MINUTE),
        args=[db],
        id="daily_maintenance",
        max_instances=1,
        coalesce=True,
        replace_existing=True,
    )
    scheduler.start()
    application.bot_data["scheduler"] = scheduler
    logger.info("Scheduler started (collect=%dm, distribute=%dm, maintenance=%02d:%02d)",
                COLLECT_INTERVAL_MINUTES,
                DISTRIBUTE_INTERVAL_MINUTES,
                MAINTENANCE_HOUR,
                MAINTENANCE_MINUTE)


async def post_shutdown(application: Application) -> None:
    """Stop scheduler, health server, and close database connection cleanly."""
    scheduler: AsyncIOScheduler | None = application.bot_data.get("scheduler")
    if scheduler is not None and scheduler.running:
        scheduler.shutdown(wait=False)
        logger.info("Scheduler stopped")

    health_server: asyncio.AbstractServer | None = application.bot_data.get("health_server")
    if health_server is not None:
        health_server.close()
        await health_server.wait_closed()
        logger.info("Health endpoint stopped")

    db: Database | SupabaseDatabase | None = application.bot_data.get("db")
    if db is not None:
        await db.close()


def build_application(token: str = BOT_TOKEN, db_path: str = DB_PATH) -> Application:
    """Construct and configure the python-telegram-bot Application."""
    if not token:
        raise RuntimeError("BOT_TOKEN is not set. Add it to your .env file.")

    application = (
        Application.builder()
        .token(token)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    application.bot_data["db"] = create_database(
        db_path=db_path,
        supabase_url=SUPABASE_URL,
        supabase_key=SUPABASE_SERVICE_ROLE_KEY,
    )
    application.bot_data["rate_limiter"] = RateLimiter()

    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_handler(CommandHandler("preferences", cmd_preferences))
    application.add_handler(CommandHandler("categories", cmd_categories))
    application.add_handler(CommandHandler("countries", cmd_countries))
    application.add_handler(CommandHandler("latest", cmd_latest))
    application.add_handler(CommandHandler("pause", cmd_pause))
    application.add_handler(CommandHandler("resume", cmd_resume))
    application.add_handler(CommandHandler("unsubscribe", cmd_unsubscribe))
    application.add_handler(CallbackQueryHandler(handle_callback))

    return application


def main() -> None:
    """Initialize logging and start long polling."""
    setup_logging()
    logger.info("Starting newsbot (long polling)...")
    app = build_application()
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
