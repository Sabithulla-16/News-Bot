"""Application entrypoint: Telegram long polling, APScheduler, alerts, and health endpoint."""

from __future__ import annotations

import asyncio
import logging
import os

from apscheduler.events import EVENT_JOB_ERROR, JobExecutionEvent
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from telegram import Update
from telegram.error import Conflict
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from newsbot.alerts import AlertManager
from newsbot.collector import collect_feeds
from newsbot.config import (
    ADMIN_TELEGRAM_IDS,
    BOT_TOKEN,
    COLLECT_INTERVAL_MINUTES,
    DATABASE_URL,
    DB_PATH,
    DEFAULT_TIMEZONE,
    DISTRIBUTE_INTERVAL_MINUTES,
    MAINTENANCE_HOUR,
    MAINTENANCE_MINUTE,
    MISFIRE_GRACE_TIME_SECONDS,
    SUPABASE_SERVICE_ROLE_KEY,
    SUPABASE_URL,
    setup_logging,
)
from newsbot.distributor import RateLimiter, distribute_digests
from newsbot.handlers import (
    cmd_categories,
    cmd_countries,
    cmd_help,
    cmd_keywords,
    cmd_latest,
    cmd_pause,
    cmd_preferences,
    cmd_quiet,
    cmd_resume,
    cmd_start,
    cmd_stats,
    cmd_timezone,
    cmd_unsubscribe,
    handle_callback,
    handle_text_message,
)
from newsbot.maintenance import run_maintenance
from newsbot.supabase_db import create_database

logger = logging.getLogger(__name__)


async def _handle_health_request(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    """Minimal HTTP/1.1 responder for Render port binding and /health pings."""
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            if not line or line in (b"\r\n", b"\n"):
                break

        path = b"/"
        parts = request_line.split()
        if len(parts) >= 2:
            path = parts[1].split(b"?", 1)[0]

        if path in (b"/", b"/health", b"/healthz"):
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


async def _global_error_handler(
    update: object,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    """Log unhandled PTB exceptions safely without exposing BOT_TOKEN."""
    err = context.error
    if isinstance(err, Conflict):
        logger.warning(
            "Telegram polling Conflict (409): another bot instance is polling with the same token. "
            "Ensure only ONE instance is running."
        )
        return
    logger.error("Unhandled Telegram exception: %s", err, exc_info=err)


async def post_init(application: Application) -> None:
    """Connect DB, promote initial admin if needed, start scheduler, health endpoint, and catch-up."""
    db = application.bot_data["db"]
    rate_limiter: RateLimiter = application.bot_data["rate_limiter"]
    bg_tasks: set[asyncio.Task] = application.bot_data.setdefault("bg_tasks", set())

    await db.connect()
    promoted = await db.promote_existing_user_as_admin()
    admin_ids = set(ADMIN_TELEGRAM_IDS)
    if promoted is not None:
        admin_ids.add(promoted)
        logger.info("Admin ready (telegram_id=%d)", promoted)

    alert_manager = AlertManager(application.bot, admin_ids)
    application.bot_data["alert_manager"] = alert_manager

    port_raw = os.getenv("PORT", "").strip()
    if port_raw:
        port = int(port_raw)
        health_server = await asyncio.start_server(_handle_health_request, "0.0.0.0", port)
        application.bot_data["health_server"] = health_server
        logger.info("Health endpoint listening on 0.0.0.0:%d (/health)", port)

    scheduler = AsyncIOScheduler(timezone=DEFAULT_TIMEZONE)

    def _on_job_error(event: JobExecutionEvent) -> None:
        job_id = event.job_id or "unknown"
        logger.error("APScheduler job %s failed: %s", job_id, event.exception)
        loop = asyncio.get_running_loop()
        task = loop.create_task(
            alert_manager.notify(
                f"job_error:{job_id}",
                f"Scheduled job '{job_id}' raised: {event.exception}",
            )
        )
        bg_tasks.add(task)
        task.add_done_callback(bg_tasks.discard)

    scheduler.add_listener(_on_job_error, EVENT_JOB_ERROR)

    scheduler.add_job(
        collect_feeds,
        trigger=IntervalTrigger(minutes=COLLECT_INTERVAL_MINUTES),
        args=[db, alert_manager],
        id="collect_feeds",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=MISFIRE_GRACE_TIME_SECONDS,
        replace_existing=True,
    )
    scheduler.add_job(
        distribute_digests,
        trigger=IntervalTrigger(minutes=DISTRIBUTE_INTERVAL_MINUTES),
        args=[application.bot, db, rate_limiter, alert_manager],
        id="distribute_digests",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=MISFIRE_GRACE_TIME_SECONDS,
        replace_existing=True,
    )
    scheduler.add_job(
        run_maintenance,
        trigger=CronTrigger(hour=MAINTENANCE_HOUR, minute=MAINTENANCE_MINUTE),
        args=[db],
        id="daily_maintenance",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=MISFIRE_GRACE_TIME_SECONDS,
        replace_existing=True,
    )
    scheduler.start()
    application.bot_data["scheduler"] = scheduler
    logger.info(
        "Scheduler started (collect=%dm, distribute=%dm, maintenance=%02d:%02d)",
        COLLECT_INTERVAL_MINUTES,
        DISTRIBUTE_INTERVAL_MINUTES,
        MAINTENANCE_HOUR,
        MAINTENANCE_MINUTE,
    )

    # Catch-up pass after restart (safe due to digest window + atomic claim)
    catchup = asyncio.create_task(
        distribute_digests(application.bot, db, rate_limiter, alert_manager)
    )
    bg_tasks.add(catchup)
    catchup.add_done_callback(bg_tasks.discard)


async def post_shutdown(application: Application) -> None:
    """Stop scheduler, cancel background tasks, close health server and DB pool."""
    scheduler: AsyncIOScheduler | None = application.bot_data.get("scheduler")
    if scheduler is not None and scheduler.running:
        scheduler.shutdown(wait=False)
        logger.info("Scheduler stopped")

    bg_tasks: set[asyncio.Task] = application.bot_data.get("bg_tasks", set())
    for task in list(bg_tasks):
        if not task.done():
            task.cancel()
    if bg_tasks:
        await asyncio.gather(*bg_tasks, return_exceptions=True)

    health_server: asyncio.AbstractServer | None = application.bot_data.get("health_server")
    if health_server is not None:
        health_server.close()
        await health_server.wait_closed()
        logger.info("Health endpoint stopped")

    db = application.bot_data.get("db")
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
        database_url=DATABASE_URL,
        supabase_url=SUPABASE_URL,
        supabase_key=SUPABASE_SERVICE_ROLE_KEY,
    )
    application.bot_data["rate_limiter"] = RateLimiter()
    application.bot_data["bg_tasks"] = set()

    application.add_handler(CommandHandler("start", cmd_start))
    application.add_handler(CommandHandler("help", cmd_help))
    application.add_handler(CommandHandler("preferences", cmd_preferences))
    application.add_handler(CommandHandler("categories", cmd_categories))
    application.add_handler(CommandHandler("countries", cmd_countries))
    application.add_handler(CommandHandler("keywords", cmd_keywords))
    application.add_handler(CommandHandler("timezone", cmd_timezone))
    application.add_handler(CommandHandler("quiet", cmd_quiet))
    application.add_handler(CommandHandler("latest", cmd_latest))
    application.add_handler(CommandHandler("pause", cmd_pause))
    application.add_handler(CommandHandler("resume", cmd_resume))
    application.add_handler(CommandHandler("unsubscribe", cmd_unsubscribe))
    application.add_handler(CommandHandler("stats", cmd_stats))
    application.add_handler(CallbackQueryHandler(handle_callback))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message))
    application.add_error_handler(_global_error_handler)

    return application


def main() -> None:
    """Initialize logging and start long polling (SIGTERM handled by PTB)."""
    setup_logging()
    logger.info("Starting newsbot (long polling)...")
    app = build_application()
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
