"""Digest matching, diversity selection, HTML formatting, quiet hours, and claim-before-send."""

from __future__ import annotations

import asyncio
import html
import logging
import random
import re
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TelegramError, TimedOut

from newsbot.config import (
    DEFAULT_TIMEZONE,
    DESCRIPTION_DISPLAY_MAX,
    DIGEST_WINDOW_HOURS,
    DISTRIBUTOR_BATCH_SIZE,
    GLOBAL_SEND_DELAY_SECONDS,
    MAX_ARTICLES_PER_DIGEST,
    MAX_MESSAGE_LENGTH,
    PER_CHAT_SEND_DELAY_SECONDS,
    RATE_LIMITER_PRUNE_AGE_SECONDS,
    SEND_SPREAD_MAX_SECONDS,
)
from newsbot.db import utc_now_iso
from newsbot.feeds import expand_countries, keyword_display, user_topics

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

_ANCHOR_RE = re.compile(r'<a\s+href="([^"]+)">([^<]*)</a>', re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")


def _safe_zoneinfo(tz_name: str | None) -> ZoneInfo:
    """Resolve an IANA timezone name, falling back to DEFAULT_TIMEZONE or UTC."""
    for candidate in (tz_name or DEFAULT_TIMEZONE, DEFAULT_TIMEZONE, "UTC"):
        try:
            return ZoneInfo(candidate)
        except ZoneInfoNotFoundError:
            continue
    return ZoneInfo("UTC")


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def is_in_quiet_hours(
    local_hour: int,
    quiet_start: int | None,
    quiet_end: int | None,
) -> bool:
    """Return True if `local_hour` (0-23) falls inside [quiet_start, quiet_end).

    Handles overnight wrap-around windows (e.g. start=22, end=7).
    """
    if quiet_start is None or quiet_end is None:
        return False
    start = int(quiet_start) % 24
    end = int(quiet_end) % 24
    if start == end:
        return False
    if start < end:
        return start <= local_hour < end
    return local_hour >= start or local_hour < end


def is_delivery_due(user: dict[str, Any], now_utc: datetime | None = None) -> bool:
    """Return True if a user is due for a scheduled news digest."""
    if not user.get("active") or not user.get("delivery_enabled"):
        return False
    if not user_topics(user) or not user.get("countries"):
        return False

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    freq = user.get("delivery_frequency") or "morning_0800"
    last_dt = _parse_iso(user.get("last_delivery_at"))
    tz = _safe_zoneinfo(user.get("timezone"))
    local_now = now.astimezone(tz)

    if freq in _INTERVAL_MINUTES:
        if is_in_quiet_hours(local_now.hour, user.get("quiet_start"), user.get("quiet_end")):
            return False
        if last_dt is None:
            return True
        return (now - last_dt) >= timedelta(minutes=_INTERVAL_MINUTES[freq])

    if freq in _DIGEST_HOURS:
        hour, minute = _DIGEST_HOURS[freq]
        scheduled_today = local_now.replace(hour=hour, minute=minute, second=0, microsecond=0)
        window_end = scheduled_today + timedelta(hours=DIGEST_WINDOW_HOURS)
        if local_now < scheduled_today or local_now > window_end:
            return False
        if last_dt is None:
            return True
        return last_dt.astimezone(tz) < scheduled_today

    return False


def format_description_for_display(
    description: str,
    title: str,
    publisher: str = "",
    max_len: int = DESCRIPTION_DISPLAY_MAX,
) -> str:
    """Skip duplicate Google News descriptions; otherwise truncate to `max_len`."""
    desc = (description or "").strip()
    if not desc:
        return ""
    dl = desc.lower()
    tl = (title or "").strip().lower()
    pl = (publisher or "").strip().lower()

    if tl and dl.startswith(tl):
        return ""
    if tl and pl and dl in (f"{tl} {pl}", f"{tl} - {pl}", f"{tl} — {pl}"):
        return ""

    if len(desc) > max_len:
        return desc[: max_len - 1].rstrip() + "…"
    return desc


def pick_diverse(
    candidates: list[dict[str, Any]],
    user_categories: list[str],
    limit: int,
    per_publisher: int = 2,
) -> list[dict[str, Any]]:
    """Select up to `limit` diverse articles: unique title_key, <= per_publisher, round-robin."""
    if not candidates or limit <= 0:
        return []

    buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    order: list[str] = list(dict.fromkeys(user_categories))

    for art in candidates:
        matched = art.get("matched_categories") or (
            [art["matched_category"]] if art.get("matched_category") else []
        )
        assigned: str | None = None
        for cat in order:
            if cat in matched:
                assigned = cat
                break
        if assigned is None and matched:
            assigned = matched[0]
            if assigned not in order:
                order.append(assigned)
        if assigned is not None:
            entry = dict(art)
            entry["assigned_category"] = assigned
            buckets[assigned].append(entry)

    selected: list[dict[str, Any]] = []
    seen_title_keys: set[str] = set()
    seen_ids: set[Any] = set()
    publisher_counts: dict[str, int] = defaultdict(int)
    bucket_idx: dict[str, int] = {cat: 0 for cat in order}

    while len(selected) < limit:
        progressed = False
        for cat in order:
            if len(selected) >= limit:
                break
            items = buckets.get(cat) or []
            idx = bucket_idx.get(cat, 0)
            while idx < len(items):
                art = items[idx]
                idx += 1
                art_id = art.get("id")
                tkey = (art.get("title_key") or "").strip().lower()
                pub = (art.get("publisher_name") or "").strip().lower()

                if art_id is not None and art_id in seen_ids:
                    continue
                if tkey and tkey in seen_title_keys:
                    continue
                if pub and publisher_counts[pub] >= per_publisher:
                    continue

                if art_id is not None:
                    seen_ids.add(art_id)
                if tkey:
                    seen_title_keys.add(tkey)
                if pub:
                    publisher_counts[pub] += 1
                selected.append(art)
                progressed = True
                break
            bucket_idx[cat] = idx
        if not progressed:
            break

    return selected


def _render_digest_blocks(
    articles: list[dict[str, Any]],
    heading: str,
    include_descriptions: bool,
) -> str:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for article in articles:
        cat = article.get("assigned_category") or article.get("matched_category") or "News"
        grouped[cat].append(article)

    lines: list[str] = [f"<b>{html.escape(heading)}</b>"]
    for category, items in grouped.items():
        cat_label = keyword_display(category)
        lines.append(f"\n<b>{html.escape(cat_label)}</b>")
        for item in items:
            raw_title = (item.get("title") or "Untitled").strip()
            raw_pub = (item.get("publisher_name") or "").strip()
            title = html.escape(raw_title)
            url = html.escape((item.get("article_url") or "").strip(), quote=True)
            publisher = html.escape(raw_pub)

            parts = [f"• <b>{title}</b>"]
            if publisher:
                parts.append(f"<i>{publisher}</i>")
            if include_descriptions:
                disp_desc = format_description_for_display(
                    item.get("description") or "", raw_title, raw_pub
                )
                if disp_desc:
                    parts.append(html.escape(disp_desc))
            if url:
                parts.append(f'<a href="{url}">Open article</a>')
            lines.append("\n".join(parts))

    return "\n\n".join(lines)


def format_digest_html(
    articles: list[dict[str, Any]],
    heading: str = "Your News Digest",
    max_len: int = MAX_MESSAGE_LENGTH,
) -> str:
    """Format articles into one valid Telegram HTML message under `max_len`.

    Never cuts mid-tag: drops descriptions first, then drops whole items from the end.
    """
    if not articles:
        return f"<b>{html.escape(heading)}</b>"

    full = _render_digest_blocks(articles, heading, include_descriptions=True)
    if len(full) <= max_len:
        return full

    compact = _render_digest_blocks(articles, heading, include_descriptions=False)
    if len(compact) <= max_len:
        return compact

    # Drop whole items from the end until the message fits cleanly
    subset = list(articles)
    while len(subset) > 1:
        subset.pop()
        candidate = _render_digest_blocks(subset, heading, include_descriptions=False)
        if len(candidate) <= max_len:
            return candidate

    return _render_digest_blocks(subset[:1], heading, include_descriptions=False)


def _trunc_plain(text: str, max_chars: int | None) -> str:
    if max_chars is None or len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "…"


def _format_compact_single(
    articles: list[dict[str, Any]],
    heading: str,
    *,
    tight: bool = False,
    title_max: int | None = None,
) -> str:
    header = f"<b>{html.escape(heading)}</b>\n" + ("" if tight else "\n")
    blocks: list[str] = []
    for idx, item in enumerate(articles, start=1):
        raw_title = _trunc_plain((item.get("title") or "Untitled").strip(), title_max)
        title = html.escape(raw_title)
        publisher = html.escape((item.get("publisher_name") or "").strip())
        url = html.escape((item.get("article_url") or "").strip(), quote=True)

        if tight:
            meta = f" — <i>{publisher}</i>" if publisher else ""
            link = f' · <a href="{url}">Read</a>' if url else ""
            blocks.append(f"{idx}. <b>{title}</b>{meta}{link}")
        else:
            cat = item.get("assigned_category") or item.get("matched_category") or ""
            cat_label = html.escape(keyword_display(cat)) if cat else ""
            meta_parts = [p for p in (publisher, cat_label) if p]
            meta = f"\n<i>{' · '.join(meta_parts)}</i>" if meta_parts else ""
            link = f'\n<a href="{url}">Open article</a>' if url else ""
            blocks.append(f"{idx}. <b>{title}</b>{meta}{link}")

    sep = "\n" if tight else "\n\n"
    return header + sep.join(blocks)


def format_compact_pages(
    articles: list[dict[str, Any]],
    heading: str = "Latest News",
    max_len: int = MAX_MESSAGE_LENGTH,
) -> list[str]:
    """Format articles compactly, fitting all items in one message whenever possible.

    Tries standard compact -> tight single-line -> shorter titles before splitting
    at item boundaries as a last resort.
    """
    if not articles:
        return []

    # 1. Try fitting all items in ONE message (standard, then tighter)
    candidates = [
        _format_compact_single(articles, heading, tight=False, title_max=None),
        _format_compact_single(articles, heading, tight=True, title_max=None),
        _format_compact_single(articles, heading, tight=True, title_max=90),
        _format_compact_single(articles, heading, tight=True, title_max=60),
    ]
    for candidate in candidates:
        if len(candidate) <= max_len:
            return [candidate]

    # 2. Fallback: split at item boundaries using tight single-line blocks
    pages: list[str] = []
    header = f"<b>{html.escape(heading)}</b>\n"
    current = header

    for idx, item in enumerate(articles, start=1):
        title = html.escape(_trunc_plain((item.get("title") or "Untitled").strip(), 90))
        publisher = html.escape((item.get("publisher_name") or "").strip())
        url = html.escape((item.get("article_url") or "").strip(), quote=True)
        meta = f" — <i>{publisher}</i>" if publisher else ""
        link = f' · <a href="{url}">Read</a>' if url else ""
        block = f"{idx}. <b>{title}</b>{meta}{link}\n"

        if len(current) + len(block) > max_len and current != header:
            pages.append(current.rstrip())
            current = block
        else:
            current += block

    if current.strip():
        pages.append(current.rstrip())
    return pages


def strip_html_keep_urls(html_text: str) -> str:
    """Convert Telegram HTML to plain text while preserving link URLs."""
    text = _ANCHOR_RE.sub(lambda m: f"{m.group(2)} ({html.unescape(m.group(1))})", html_text)
    text = _TAG_RE.sub("", text)
    return html.unescape(text)


class RateLimiter:
    """Async rate limiter enforcing global and per-chat spacing with periodic pruning."""

    def __init__(
        self,
        global_delay: float = GLOBAL_SEND_DELAY_SECONDS,
        per_chat_delay: float = PER_CHAT_SEND_DELAY_SECONDS,
        prune_age: float = RATE_LIMITER_PRUNE_AGE_SECONDS,
    ) -> None:
        self.global_delay = global_delay
        self.per_chat_delay = per_chat_delay
        self.prune_age = prune_age
        self._last_global: float = 0.0
        self._last_per_chat: dict[int, float] = {}
        self._last_prune: float = 0.0
        self._lock = asyncio.Lock()

    def prune(self, now: float | None = None) -> int:
        """Remove per-chat entries older than `prune_age` seconds."""
        stamp = time.monotonic() if now is None else now
        stale = [cid for cid, ts in self._last_per_chat.items() if (stamp - ts) > self.prune_age]
        for cid in stale:
            self._last_per_chat.pop(cid, None)
        self._last_prune = stamp
        return len(stale)

    async def wait(self, chat_id: int) -> None:
        async with self._lock:
            now = time.monotonic()
            if (now - self._last_prune) > self.prune_age:
                self.prune(now)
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
    db: Any,
    rate_limiter: RateLimiter,
    telegram_id: int,
    text: str,
    *,
    reply_markup: InlineKeyboardMarkup | None = None,
    max_retries: int = 2,
) -> str:
    """Send an HTML message. Returns 'sent', 'failed_definite', or 'failed_ambiguous'."""
    link_preview = LinkPreviewOptions(is_disabled=True)

    for attempt in range(max_retries + 1):
        await rate_limiter.wait(telegram_id)
        try:
            await bot.send_message(
                chat_id=telegram_id,
                text=text,
                parse_mode=ParseMode.HTML,
                link_preview_options=link_preview,
                reply_markup=reply_markup,
            )
            return "sent"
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
            return "failed_definite"
        except BadRequest as exc:
            msg = str(exc).lower()
            if "chat not found" in msg:
                logger.info("Distributor: chat %d not found; marking inactive", telegram_id)
                await db.set_user_active(telegram_id, False)
                return "failed_definite"

            logger.warning(
                "Distributor: BadRequest for chat %d (text_len=%d): %s — retrying once as plain text",
                telegram_id,
                len(text),
                exc,
            )
            plain = strip_html_keep_urls(text)[:MAX_MESSAGE_LENGTH]
            try:
                await rate_limiter.wait(telegram_id)
                await bot.send_message(
                    chat_id=telegram_id,
                    text=plain,
                    link_preview_options=link_preview,
                    reply_markup=reply_markup,
                )
                return "sent"
            except (TimedOut, NetworkError):
                return "failed_ambiguous"
            except TelegramError as inner:
                logger.warning("Distributor: plain-text fallback failed for %d: %s", telegram_id, inner)
                return "failed_definite"
        except (TimedOut, NetworkError) as exc:
            logger.warning(
                "Distributor: ambiguous failure (timeout/network) for chat %d: %s",
                telegram_id,
                exc,
            )
            return "failed_ambiguous"
        except TelegramError as exc:
            logger.warning(
                "Distributor: failed to send to %d (attempt %d): %s",
                telegram_id,
                attempt + 1,
                exc,
            )
            return "failed_definite"

    return "failed_definite"


async def deliver_to_user(
    bot: Bot,
    db: Any,
    rate_limiter: RateLimiter,
    user: dict[str, Any],
    heading: str = "Your News Digest",
) -> int:
    """Re-read user, pick diverse articles, claim-before-send, and update status."""
    telegram_id = int(user["telegram_id"])

    # Stale-user fix: always re-read fresh preferences before sending
    fresh_user = await db.get_user_with_preferences(telegram_id)
    if not fresh_user or not fresh_user.get("active") or not fresh_user.get("delivery_enabled"):
        return 0

    topics = user_topics(fresh_user)
    countries = expand_countries(fresh_user.get("countries") or [])
    if not topics or not countries:
        return 0

    limit = int(fresh_user.get("articles_per_digest") or MAX_ARTICLES_PER_DIGEST)
    candidates = await db.get_unsent_articles_for_user(
        telegram_id=telegram_id,
        categories=topics,
        countries=countries,
        limit=limit,
    )
    selected = pick_diverse(candidates, topics, limit=limit, per_publisher=2)
    if not selected:
        return 0

    candidate_ids = [int(a["id"]) for a in selected]
    claimed_ids = set(await db.claim_articles(telegram_id, candidate_ids))
    if not claimed_ids:
        return 0

    to_send = [a for a in selected if int(a["id"]) in claimed_ids]
    message = format_digest_html(to_send, heading=heading)
    more_markup = InlineKeyboardMarkup(
        [[InlineKeyboardButton("More ➡️", callback_data="latest:next")]]
    )

    outcome = await send_digest_message(
        bot, db, rate_limiter, telegram_id, message, reply_markup=more_markup
    )
    if outcome == "sent":
        await db.mark_delivery_sent(telegram_id, list(claimed_ids))
        await db.update_last_delivery_at(telegram_id, utc_now_iso())
        return len(claimed_ids)
    if outcome == "failed_definite":
        await db.release_claim(telegram_id, list(claimed_ids))
        return 0
    # Ambiguous failure: keep pending rows to guarantee zero duplicates
    return 0


async def distribute_digests(
    bot: Bot,
    db: Any,
    rate_limiter: RateLimiter,
    alert_manager: Any | None = None,
) -> dict[str, int]:
    """Check all active users, spread sends, and deliver due digests in batches."""
    started = time.monotonic()
    stats = {"users_due": 0, "users_sent": 0, "articles_sent": 0}
    try:
        subscribers = await db.get_active_subscribers()
    except Exception as exc:
        logger.exception("Distributor: failed to load subscribers: %s", exc)
        if alert_manager:
            await alert_manager.notify("db_error:dist_subs", f"DB error in distributor: {exc}")
        return stats

    now_utc = datetime.now(timezone.utc)
    due_users = [u for u in subscribers if is_delivery_due(u, now_utc)]
    stats["users_due"] = len(due_users)

    if due_users:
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

    duration_s = round(time.monotonic() - started, 2)
    try:
        await db.set_app_state(
            "last_distributor_run",
            {
                "at": datetime.now(timezone.utc).isoformat(),
                "duration_s": duration_s,
                "stats": stats,
            },
        )
    except Exception as exc:
        logger.warning("Distributor: could not persist last_distributor_run: %s", exc)

    if due_users:
        logger.info(
            "Distributor: finished in %.2fs — due=%d sent_users=%d articles=%d",
            duration_s,
            stats["users_due"],
            stats["users_sent"],
            stats["articles_sent"],
        )
    return stats
