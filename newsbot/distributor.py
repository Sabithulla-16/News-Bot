"""Digest matching, HTML formatting, scheduling checks, and rate-limited Telegram delivery."""

from __future__ import annotations

import asyncio
import html
import logging
import random
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import Forbidden, RetryAfter, TelegramError

from newsbot.config import (
    DEFAULT_TIMEZONE,
    DISTRIBUTOR_BATCH_SIZE,
    GLOBAL_SEND_DELAY_SECONDS,
    MAX_ARTICLES_PER_DIGEST,
    MAX_MESSAGE_LENGTH,
    PER_CHAT_SEND_DELAY_SECONDS,
    SEND_SPREAD_MAX_SECONDS,
)
from newsbot.db import Database, utc_now_iso
from newsbot.feeds import expand_countries

logger = logging.getLogger(__name__)

_INTERVAL_MINUTES: dict[str, int] = {
    "every_30m": 30,
    "every_1h": 60,
    "every_3h": 180,
}

_DIGEST_HOURS: dict[str, tuple[int, int]] = {
    "morning_0800": (8, 0),
    "evening_1800": (18, 0),
}


def _safe_zoneinfo(tz_name: str | None) -> ZoneInfo:
    """Resolve an IANA timezone name, falling back to DEFAULT_TIMEZONE or UTC."""
    for candidate in (tz_name or DEFAULT_TIMEZONE, DEFAULT_TIMEZONE, "UTC"):
        try:
            return ZoneInfo(candidate)
        except ZoneInfoNotFoundError:
            continue
    return ZoneInfo("UTC")


def _parse_iso(ts: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp into a timezone-aware UTC datetime."""
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def is_delivery_due(user: dict[str, Any], now_utc: datetime | None = None) -> bool:
    """Return True if a user is due for a scheduled news digest."""
    if not user.get("active") or not user.get("delivery_enabled"):
        return False
    if not user.get("categories") or not user.get("countries"):
        return False

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    freq = user.get("delivery_frequency") or "morning_0800"
    last_dt = _parse_iso(user.get("last_delivery_at"))

    if freq in _INTERVAL_MINUTES:
        if last_dt is None:
            return True
        return (now - last_dt) >= timedelta(minutes=_INTERVAL_MINUTES[freq])

    if freq in _DIGEST_HOURS:
        hour, minute = _DIGEST_HOURS[freq]
        tz = _safe_zoneinfo(user.get("timezone"))
        local_now = now.astimezone(tz)
        scheduled_today = local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if local_now < scheduled_today:
            return False
        if last_dt is None:
            return True
        return last_dt.astimezone(tz) < scheduled_today

    return False


def format_digest_html(articles: list[dict[str, Any]], heading: str = "Your News Digest") -> str:
    """Format up to 5 articles into a single Telegram HTML message under 4096 chars."""
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for article in articles:
        cat = article.get("matched_category") or "News"
        grouped[cat].append(article)

    lines: list[str] = [f"<b>{html.escape(heading)}</b>"]
    for category, items in grouped.items():
        lines.append(f"\n<b>{html.escape(category)}</b>")
        for item in items:
            title = html.escape((item.get("title") or "Untitled").strip())
            url = html.escape((item.get("article_url") or "").strip(), quote=True)
            publisher = html.escape((item.get("publisher_name") or "").strip())
            desc = html.escape((item.get("description") or "").strip())

            parts = [f"• <b>{title}</b>"]
            if publisher:
                parts.append(f"<i>{publisher}</i>")
            if desc:
                parts.append(desc)
            if url:
                parts.append(f'<a href="{url}">Open article</a>')
            lines.append("\n".join(parts))

    message = "\n\n".join(lines)
    if len(message) <= MAX_MESSAGE_LENGTH:
        return message

    # Rebuild compactly without descriptions if too long
    compact_lines: list[str] = [f"<b>{html.escape(heading)}</b>"]
    for category, items in grouped.items():
        compact_lines.append(f"\n<b>{html.escape(category)}</b>")
        for item in items:
            title = html.escape((item.get("title") or "Untitled").strip())
            url = html.escape((item.get("article_url") or "").strip(), quote=True)
            publisher = html.escape((item.get("publisher_name") or "").strip())
            meta = f" — <i>{publisher}</i>" if publisher else ""
            link = f' (<a href="{url}">Open article</a>)' if url else ""
            compact_lines.append(f"• {title}{meta}{link}")

    compact = "\n".join(compact_lines)
    if len(compact) <= MAX_MESSAGE_LENGTH:
        return compact
    return compact[: MAX_MESSAGE_LENGTH - 1] + "…"


class RateLimiter:
    """Simple async rate limiter enforcing global and per-chat spacing."""

    def __init__(
        self,
        global_delay: float = GLOBAL_SEND_DELAY_SECONDS,
        per_chat_delay: float = PER_CHAT_SEND_DELAY_SECONDS,
    ) -> None:
        self.global_delay = global_delay
        self.per_chat_delay = per_chat_delay
        self._last_global: float = 0.0
        self._last_per_chat: dict[int, float] = {}
        self._lock = asyncio.Lock()

    async def wait(self, chat_id: int) -> None:
        """Sleep just long enough to respect global and per-chat limits."""
        async with self._lock:
            now = time.monotonic()
            global_wait = max(0.0, self.global_delay - (now - self._last_global))
            chat_wait = max(
                0.0, self.per_chat_delay - (now - self._last_per_chat.get(chat_id, 0.0))
            )
            delay = max(global_wait, chat_wait)
            if delay > 0:
                await asyncio.sleep(delay)
            stamp = time.monotonic()
            self._last_global = stamp
            self._last_per_chat[chat_id] = stamp


async def send_digest_message(
    bot: Bot,
    db: Database,
    rate_limiter: RateLimiter,
    telegram_id: int,
    text: str,
    max_retries: int = 2,
) -> bool:
    """Send an HTML message with rate limiting, RetryAfter handling, and Forbidden handling."""
    for attempt in range(max_retries + 1):
        await rate_limiter.wait(telegram_id)
        try:
            await bot.send_message(
                chat_id=telegram_id,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            return True
        except RetryAfter as exc:
            wait_seconds = float(getattr(exc, "retry_after", 5)) + 0.5
            logger.warning(
                "Distributor: RetryAfter %.1fs for chat %d (attempt %d)",
                wait_seconds,
                telegram_id,
                attempt + 1,
            )
            await asyncio.sleep(wait_seconds)
        except Forbidden:
            logger.info("Distributor: user %d blocked the bot; marking inactive", telegram_id)
            await db.set_user_active(telegram_id, False)
            return False
        except TelegramError as exc:
            logger.warning(
                "Distributor: failed to send to %d (attempt %d): %s",
                telegram_id,
                attempt + 1,
                exc,
            )
            return False
    return False


async def deliver_to_user(
    bot: Bot,
    db: Database,
    rate_limiter: RateLimiter,
    user: dict[str, Any],
    heading: str = "Your News Digest",
) -> int:
    """Find up to 5 unsent matching articles for one user, send, and record history."""
    telegram_id = int(user["telegram_id"])
    categories = user.get("categories") or []
    countries = expand_countries(user.get("countries") or [])
    if not categories or not countries:
        return 0

    articles = await db.get_unsent_articles_for_user(
        telegram_id=telegram_id,
        categories=categories,
        countries=countries,
        limit=MAX_ARTICLES_PER_DIGEST,
    )
    if not articles:
        return 0

    message = format_digest_html(articles, heading=heading)
    sent = await send_digest_message(bot, db, rate_limiter, telegram_id, message)
    if not sent:
        return 0

    article_ids = [int(a["id"]) for a in articles]
    await db.record_delivery(telegram_id, article_ids, status="sent")
    await db.update_last_delivery_at(telegram_id, utc_now_iso())
    return len(article_ids)


async def distribute_digests(
    bot: Bot,
    db: Database,
    rate_limiter: RateLimiter,
) -> dict[str, int]:
    """Check all active users, spread sends, and deliver due digests in batches."""
    stats = {"users_due": 0, "users_sent": 0, "articles_sent": 0}
    subscribers = await db.get_active_subscribers()
    now_utc = datetime.now(timezone.utc)
    due_users = [u for u in subscribers if is_delivery_due(u, now_utc)]
    stats["users_due"] = len(due_users)

    if not due_users:
        return stats

    random.shuffle(due_users)
    if SEND_SPREAD_MAX_SECONDS > 0:
        await asyncio.sleep(random.uniform(0.0, SEND_SPREAD_MAX_SECONDS))

    logger.info("Distributor: processing %d due users", len(due_users))
    for i in range(0, len(due_users), DISTRIBUTOR_BATCH_SIZE):
        batch = due_users[i : i + DISTRIBUTOR_BATCH_SIZE]
        for user in batch:
            try:
                count = await deliver_to_user(bot, db, rate_limiter, user)
                if count > 0:
                    stats["users_sent"] += 1
                    stats["articles_sent"] += count
            except Exception as exc:
                logger.exception(
                    "Distributor: unexpected error for user %s: %s",
                    user.get("telegram_id"),
                    exc,
                )

    logger.info(
        "Distributor: finished — due=%d sent_users=%d articles=%d",
        stats["users_due"],
        stats["users_sent"],
        stats["articles_sent"],
    )
    return stats
