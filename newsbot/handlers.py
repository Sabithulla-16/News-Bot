"""Telegram command handlers, inline keyboards, paging, quiet hours, keywords, and admin /stats."""

from __future__ import annotations

import asyncio
import html
import logging
import time
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, NetworkError, TelegramError, TimedOut
from telegram.ext import ContextTypes

from newsbot.collector import fetch_pairs
from newsbot.config import (
    ADMIN_TELEGRAM_IDS,
    ALLOWED_ARTICLES_PER_DIGEST,
    CATEGORIES,
    COMMON_TIMEZONES,
    COUNTRIES,
    DELIVERY_FREQUENCIES,
    FIRST_FETCH_CAP,
    FIRST_FETCH_STALE_MINUTES,
    LATEST_MAX_PAGES,
    LATEST_PAGE_SIZE,
    MAX_KEYWORD_FEEDS,
    MAX_KEYWORDS_PER_USER,
)
from newsbot.distributor import format_compact_pages, pick_diverse
from newsbot.feeds import (
    build_user_pairs,
    expand_countries,
    sanitize_keyword,
    user_topics,
)

logger = logging.getLogger(__name__)

_LINK_PREVIEW_OFF = LinkPreviewOptions(is_disabled=True)


def _get_db(context: ContextTypes.DEFAULT_TYPE) -> Any:
    return context.application.bot_data["db"]


def _get_alert_manager(context: ContextTypes.DEFAULT_TYPE) -> Any | None:
    return context.application.bot_data.get("alert_manager")


def _track_bg_task(context: ContextTypes.DEFAULT_TYPE, coro: Any) -> None:
    """Spawn a background asyncio task and retain a reference until completion."""
    tasks: set[asyncio.Task[Any]] = context.application.bot_data.setdefault("bg_tasks", set())
    task = asyncio.create_task(coro)
    tasks.add(task)

    def _done(t: asyncio.Task[Any]) -> None:
        tasks.discard(t)
        if not t.cancelled():
            exc = t.exception()
            if exc is not None:
                logger.exception("Background task failed: %s", exc)

    task.add_done_callback(_done)


async def _schedule_first_fetch_if_needed(
    context: ContextTypes.DEFAULT_TYPE,
    prefs: dict[str, Any],
) -> bool:
    """Trigger a capped background first-fetch for new/stale pairs. Returns True if scheduled."""
    db = _get_db(context)
    pairs = sorted(build_user_pairs(prefs))
    if not pairs:
        return False
    try:
        stale = await db.get_stale_feed_pairs(pairs, stale_minutes=FIRST_FETCH_STALE_MINUTES)
    except Exception as exc:
        logger.warning("First-fetch stale check failed: %s", exc)
        return False
    if not stale:
        return False

    alert_manager = _get_alert_manager(context)
    _track_bg_task(
        context,
        fetch_pairs(db, stale[:FIRST_FETCH_CAP], alert_manager=alert_manager, cap=FIRST_FETCH_CAP),
    )
    return True


def validate_timezone(tz_name: str) -> str | None:
    """Validate an IANA timezone name with ZoneInfo. Returns canonical name or None."""
    cleaned = (tz_name or "").strip()
    if not cleaned:
        return None
    try:
        ZoneInfo(cleaned)
        return cleaned
    except (ZoneInfoNotFoundError, ValueError):
        return None


async def _ensure_user(update: Update, db: Any) -> bool:
    user = update.effective_user
    if user is None:
        return False
    return await db.upsert_user(
        telegram_id=user.id,
        username=user.username,
        first_name=user.first_name,
    )


def _format_quiet_hours(prefs: dict[str, Any]) -> str:
    qs = prefs.get("quiet_start")
    qe = prefs.get("quiet_end")
    if qs is None or qe is None:
        return "Off"
    return f"{int(qs):02d}:00 – {int(qe):02d}:00"


def _preferences_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📂 Categories", callback_data="menu:categories"),
                InlineKeyboardButton("🌍 Countries", callback_data="menu:countries"),
            ],
            [
                InlineKeyboardButton("⏰ Frequency", callback_data="menu:frequency"),
                InlineKeyboardButton("📰 Per digest", callback_data="menu:per_digest"),
            ],
            [
                InlineKeyboardButton("🕒 Timezone", callback_data="menu:timezone"),
                InlineKeyboardButton("🌙 Quiet hours", callback_data="menu:quiet"),
            ],
            [InlineKeyboardButton("🔎 Keywords", callback_data="menu:keywords")],
            [InlineKeyboardButton("Close", callback_data="menu:close")],
        ]
    )


def _preferences_summary_text(prefs: dict[str, Any]) -> str:
    cats = html.escape(", ".join(prefs.get("categories") or []) or "None selected")
    kws = html.escape(", ".join(prefs.get("keywords") or []) or "None")
    countries = html.escape(", ".join(prefs.get("countries") or []) or "None selected")
    freq_key = prefs.get("delivery_frequency") or "morning_0800"
    freq_label = html.escape(DELIVERY_FREQUENCIES.get(freq_key, freq_key))
    per_digest = int(prefs.get("articles_per_digest") or 5)
    tz = html.escape(prefs.get("timezone") or "Asia/Kolkata")
    quiet = _format_quiet_hours(prefs)
    status = "Active" if prefs.get("delivery_enabled") else "Paused"
    return (
        "<b>Your Preferences</b>\n\n"
        f"<b>Status:</b> {status}\n"
        f"<b>Categories:</b> {cats}\n"
        f"<b>Keywords:</b> {kws}\n"
        f"<b>Countries:</b> {countries}\n"
        f"<b>Frequency:</b> {freq_label}\n"
        f"<b>Articles per digest:</b> {per_digest}\n"
        f"<b>Timezone:</b> {tz}\n"
        f"<b>Quiet hours:</b> {quiet}\n\n"
        "Choose a setting to update:"
    )


def _categories_keyboard(selected: set[str]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(CATEGORIES), 2):
        row: list[InlineKeyboardButton] = []
        for idx in (i, i + 1):
            if idx < len(CATEGORIES):
                name = CATEGORIES[idx]
                prefix = "✅ " if name in selected else ""
                row.append(InlineKeyboardButton(f"{prefix}{name}", callback_data=f"cat:toggle:{idx}"))
        rows.append(row)
    rows.append(
        [
            InlineKeyboardButton("💾 Save", callback_data="cat:save"),
            InlineKeyboardButton("⬅️ Back", callback_data="menu:home"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def _countries_keyboard(selected: set[str]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(COUNTRIES), 2):
        row: list[InlineKeyboardButton] = []
        for idx in (i, i + 1):
            if idx < len(COUNTRIES):
                name = COUNTRIES[idx]
                prefix = "✅ " if name in selected else ""
                row.append(InlineKeyboardButton(f"{prefix}{name}", callback_data=f"cty:toggle:{idx}"))
        rows.append(row)
    rows.append(
        [
            InlineKeyboardButton("💾 Save", callback_data="cty:save"),
            InlineKeyboardButton("⬅️ Back", callback_data="menu:home"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def _frequency_keyboard(current: str) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(f"{'✅ ' if key == current else ''}{label}", callback_data=f"freq:set:{key}")]
        for key, label in DELIVERY_FREQUENCIES.items()
    ]
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:home")])
    return InlineKeyboardMarkup(rows)


def _per_digest_keyboard(current: int) -> InlineKeyboardMarkup:
    row = [
        InlineKeyboardButton(
            f"{'✅ ' if n == current else ''}{n} articles",
            callback_data=f"apd:set:{n}",
        )
        for n in ALLOWED_ARTICLES_PER_DIGEST
    ]
    return InlineKeyboardMarkup([row, [InlineKeyboardButton("⬅️ Back", callback_data="menu:home")]])


def _timezone_keyboard(current: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(COMMON_TIMEZONES), 2):
        row: list[InlineKeyboardButton] = []
        for idx in (i, i + 1):
            if idx < len(COMMON_TIMEZONES):
                tz = COMMON_TIMEZONES[idx]
                prefix = "✅ " if tz == current else ""
                row.append(InlineKeyboardButton(f"{prefix}{tz}", callback_data=f"tz:set:{idx}"))
        rows.append(row)
    rows.append([InlineKeyboardButton("⌨️ Type custom zone", callback_data="tz:custom")])
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:home")])
    return InlineKeyboardMarkup(rows)


def _quiet_keyboard(prefs: dict[str, Any]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("Set Start Hour", callback_data="quiet:pick:start"),
                InlineKeyboardButton("Set End Hour", callback_data="quiet:pick:end"),
            ],
            [InlineKeyboardButton("Turn Off Quiet Hours", callback_data="quiet:off")],
            [InlineKeyboardButton("⬅️ Back", callback_data="menu:home")],
        ]
    )


def _quiet_hours_grid(kind: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for start in range(0, 24, 4):
        rows.append(
            [
                InlineKeyboardButton(f"{h:02d}:00", callback_data=f"quiet:set:{kind}:{h}")
                for h in range(start, start + 4)
            ]
        )
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:quiet")])
    return InlineKeyboardMarkup(rows)


def _keywords_keyboard(keywords: list[str]) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(f"❌ Remove: {kw}", callback_data=f"kw:rm:{idx}")]
        for idx, kw in enumerate(keywords)
    ]
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:home")])
    return InlineKeyboardMarkup(rows)


def _keywords_text(keywords: list[str]) -> str:
    if keywords:
        items = "\n".join(f"• 🔎 {html.escape(kw)}" for kw in keywords)
    else:
        items = "None added yet."
    return (
        f"<b>Custom Keyword Topics</b> ({len(keywords)}/{MAX_KEYWORDS_PER_USER})\n\n"
        f"{items}\n\n"
        "Add one with: <code>/keywords add nvidia</code>\n"
        "Remove with: <code>/keywords remove nvidia</code>"
    )


async def send_latest_page(
    *,
    db: Any,
    user_id: int,
    send_fn: Any,
    page_number: int = 1,
) -> tuple[bool, int]:
    """Fetch, diversity-pick, claim-before-send, and send one /latest page.

    Returns (sent_any, claimed_count).
    """
    prefs = await db.get_user_with_preferences(user_id)
    if not prefs or not prefs.get("active"):
        await send_fn("Your account is inactive. Send /start to reactivate.", ParseMode.HTML, None)
        return False, 0

    if not prefs.get("categories") and not prefs.get("keywords"):
        await send_fn(
            "Please select at least one category first using /categories (or add a topic with /keywords).",
            ParseMode.HTML,
            None,
        )
        return False, 0

    if not prefs.get("countries"):
        await send_fn(
            "Please select at least one country first using /countries.",
            ParseMode.HTML,
            None,
        )
        return False, 0

    if page_number > LATEST_MAX_PAGES:
        await send_fn(
            "You've reached the session limit (50 articles). Use /latest again anytime for more.",
            ParseMode.HTML,
            None,
        )
        return False, 0

    topics = user_topics(prefs)
    countries = expand_countries(prefs["countries"])
    candidates = await db.get_unsent_articles_for_user(
        telegram_id=user_id,
        categories=topics,
        countries=countries,
        limit=LATEST_PAGE_SIZE,
    )
    selected = pick_diverse(candidates, topics, limit=LATEST_PAGE_SIZE, per_publisher=2)
    if not selected:
        await send_fn("You're all caught up ✅", ParseMode.HTML, None)
        return False, 0

    claimed_ids = set(await db.claim_articles(user_id, [int(a["id"]) for a in selected]))
    if not claimed_ids:
        await send_fn("You're all caught up ✅", ParseMode.HTML, None)
        return False, 0

    to_send = [a for a in selected if int(a["id"]) in claimed_ids]
    pages = format_compact_pages(to_send, heading=f"Latest News (Page {page_number})")
    next_markup = (
        InlineKeyboardMarkup([[InlineKeyboardButton("Next 10 ➡️", callback_data="latest:next")]])
        if page_number < LATEST_MAX_PAGES
        else None
    )

    try:
        for idx, chunk in enumerate(pages):
            markup = next_markup if idx == len(pages) - 1 else None
            await send_fn(chunk, ParseMode.HTML, markup)
    except (TimedOut, NetworkError):
        # Ambiguous: keep pending rows so duplicates cannot occur
        return False, len(claimed_ids)
    except TelegramError:
        await db.release_claim(user_id, list(claimed_ids))
        return False, 0

    await db.mark_delivery_sent(user_id, list(claimed_ids))
    return True, len(claimed_ids)


# ------------------------------------------------------------------
# Commands
# ------------------------------------------------------------------


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    is_new = await _ensure_user(update, db)
    name = html.escape(update.effective_user.first_name or "there")
    greeting = (
        f"Welcome, <b>{name}</b>! 👋\n"
        "I deliver personalized news digests based on the categories, keywords, countries, and schedule you choose."
        if is_new
        else f"Welcome back, <b>{name}</b>! 👋\nYour account is active."
    )
    await update.effective_message.reply_text(greeting, parse_mode=ParseMode.HTML)
    prefs = await db.get_user_with_preferences(update.effective_user.id)
    if prefs:
        await update.effective_message.reply_text(
            _preferences_summary_text(prefs),
            parse_mode=ParseMode.HTML,
            reply_markup=_preferences_menu_markup(),
        )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_message is None:
        return
    text = (
        "<b>News Bot Commands</b>\n\n"
        "/start — Register and open setup\n"
        "/preferences — View and edit all settings\n"
        "/categories — Pick news categories\n"
        "/countries — Pick countries (Worldwide expands to US, UK, IN, AU)\n"
        "/keywords — Manage custom keyword topics (up to 5)\n"
        "/timezone — Set your timezone\n"
        "/quiet — Set quiet hours for interval digests\n"
        "/latest — Get up to 10 unsent matching articles now\n"
        "/pause — Pause scheduled digests\n"
        "/resume — Resume scheduled digests\n"
        "/unsubscribe — Stop all deliveries and deactivate your account\n"
        "/help — Show this help message"
    )
    await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML)


async def cmd_preferences(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    prefs = await db.get_user_with_preferences(update.effective_user.id)
    if not prefs:
        return
    await update.effective_message.reply_text(
        _preferences_summary_text(prefs),
        parse_mode=ParseMode.HTML,
        reply_markup=_preferences_menu_markup(),
    )


async def cmd_categories(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    prefs = await db.get_user_with_preferences(update.effective_user.id)
    selected = set(prefs.get("categories", [])) if prefs else set()
    context.user_data["pending_categories"] = selected
    await update.effective_message.reply_text(
        "Select your news <b>categories</b>, then tap <b>Save</b>:",
        parse_mode=ParseMode.HTML,
        reply_markup=_categories_keyboard(selected),
    )


async def cmd_countries(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    prefs = await db.get_user_with_preferences(update.effective_user.id)
    selected = set(prefs.get("countries", [])) if prefs else set()
    context.user_data["pending_countries"] = selected
    await update.effective_message.reply_text(
        "Select your news <b>countries</b> (Worldwide expands to US, UK, IN, AU), then tap <b>Save</b>:",
        parse_mode=ParseMode.HTML,
        reply_markup=_countries_keyboard(selected),
    )


async def cmd_timezone(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    if context.args:
        tz = validate_timezone(" ".join(context.args))
        if not tz:
            await update.effective_message.reply_text(
                "Invalid timezone. Use an IANA name like <code>Asia/Kolkata</code> or <code>America/New_York</code>.",
                parse_mode=ParseMode.HTML,
            )
            return
        await db.update_timezone(update.effective_user.id, tz)
        await update.effective_message.reply_text(
            f"✅ Timezone updated to <b>{html.escape(tz)}</b>.",
            parse_mode=ParseMode.HTML,
        )
        return

    prefs = await db.get_user_with_preferences(update.effective_user.id)
    current = prefs.get("timezone", "Asia/Kolkata") if prefs else "Asia/Kolkata"
    await update.effective_message.reply_text(
        "Choose your <b>timezone</b> or tap <b>Type custom zone</b>:",
        parse_mode=ParseMode.HTML,
        reply_markup=_timezone_keyboard(current),
    )


async def cmd_quiet(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    prefs = await db.get_user_with_preferences(update.effective_user.id)
    if not prefs:
        return
    await update.effective_message.reply_text(
        f"<b>Quiet Hours</b> (applies to 30m / 1h / 3h digests only)\n\n"
        f"Current setting: <b>{_format_quiet_hours(prefs)}</b>\n"
        f"Timezone: {html.escape(prefs.get('timezone') or 'Asia/Kolkata')}",
        parse_mode=ParseMode.HTML,
        reply_markup=_quiet_keyboard(prefs),
    )


async def cmd_keywords(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    user_id = update.effective_user.id
    prefs = await db.get_user_with_preferences(user_id)
    if not prefs:
        return
    keywords: list[str] = list(prefs.get("keywords") or [])

    if not context.args:
        await update.effective_message.reply_text(
            _keywords_text(keywords),
            parse_mode=ParseMode.HTML,
            reply_markup=_keywords_keyboard(keywords),
        )
        return

    action = context.args[0].lower()
    raw_value = " ".join(context.args[1:])

    if action == "add":
        clean_kw = sanitize_keyword(raw_value)
        if not clean_kw:
            await update.effective_message.reply_text(
                "Invalid keyword. Use 2–40 letters, digits, spaces, or hyphens (no OR/AND/quotes/operators)."
            )
            return
        if clean_kw in keywords:
            await update.effective_message.reply_text(f"Keyword <b>{html.escape(clean_kw)}</b> is already saved.", parse_mode=ParseMode.HTML)
            return
        if len(keywords) >= MAX_KEYWORDS_PER_USER:
            await update.effective_message.reply_text(f"You can have up to {MAX_KEYWORDS_PER_USER} keywords. Remove one first.")
            return

        proposed = dict(prefs)
        proposed["keywords"] = keywords + [clean_kw]
        total_kw_feeds = await db.count_distinct_keyword_feeds(extra_pair_user=proposed)
        if total_kw_feeds > MAX_KEYWORD_FEEDS:
            await update.effective_message.reply_text(
                f"Sorry, the global keyword feed limit ({MAX_KEYWORD_FEEDS}) has been reached. Try a broader category instead."
            )
            return

        keywords.append(clean_kw)
        await db.update_keywords(user_id, keywords)
        prefs["keywords"] = keywords
        triggered = await _schedule_first_fetch_if_needed(context, prefs)
        extra = "\nFetching your first news now, try /latest in a minute." if triggered else ""
        await update.effective_message.reply_text(
            f"✅ Added keyword: 🔎 <b>{html.escape(clean_kw)}</b>{extra}",
            parse_mode=ParseMode.HTML,
        )
        return

    if action in ("remove", "rm", "del"):
        clean_kw = (raw_value or "").strip().lower()
        if clean_kw not in keywords:
            await update.effective_message.reply_text("Keyword not found in your list.")
            return
        keywords = [k for k in keywords if k != clean_kw]
        await db.update_keywords(user_id, keywords)
        await update.effective_message.reply_text(
            f"Removed keyword: <b>{html.escape(clean_kw)}</b>.",
            parse_mode=ParseMode.HTML,
        )
        return

    await update.effective_message.reply_text(
        _keywords_text(keywords),
        parse_mode=ParseMode.HTML,
        reply_markup=_keywords_keyboard(keywords),
    )


async def cmd_latest(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    context.user_data["latest_page"] = 1

    async def _send(text: str, parse_mode: str, markup: InlineKeyboardMarkup | None) -> None:
        await update.effective_message.reply_text(
            text,
            parse_mode=parse_mode,
            link_preview_options=_LINK_PREVIEW_OFF,
            reply_markup=markup,
        )

    await send_latest_page(db=db, user_id=update.effective_user.id, send_fn=_send, page_number=1)


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    await db.set_delivery_enabled(update.effective_user.id, False)
    await update.effective_message.reply_text(
        "Scheduled news digests are now <b>paused</b>. Use /resume anytime.",
        parse_mode=ParseMode.HTML,
    )


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    await db.set_delivery_enabled(update.effective_user.id, True)
    await update.effective_message.reply_text(
        "Scheduled news digests have been <b>resumed</b>.",
        parse_mode=ParseMode.HTML,
    )


async def cmd_unsubscribe(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    user_id = update.effective_user.id
    await db.set_delivery_enabled(user_id, False)
    await db.set_user_active(user_id, False)
    await update.effective_message.reply_text(
        "You have been unsubscribed and scheduled deliveries are stopped.\n"
        "Send /start anytime if you'd like to come back."
    )


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin-only operational stats command. Silently ignores non-admins."""
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    if not await db.is_admin(update.effective_user.id, ADMIN_TELEGRAM_IDS):
        return

    s = await db.get_stats()
    size_mb = s["db_size_bytes"] / (1024 * 1024) if s["db_size_bytes"] else 0.0
    freq_lines = ", ".join(f"{k}={v}" for k, v in sorted(s["users_per_frequency"].items())) or "none"

    def _fmt_run(run_obj: dict[str, Any] | None) -> str:
        if not run_obj:
            return "never"
        val = run_obj.get("value") or {}
        return f"{val.get('at', '?')} ({val.get('duration_s', '?')}s) {val.get('stats', {})}"

    text = (
        "<b>Bot Stats</b>\n\n"
        f"<b>Users:</b> total={s['total_users']} active={s['active_users']} paused={s['paused_users']}\n"
        f"<b>Frequencies:</b> {html.escape(freq_lines)}\n"
        f"<b>Articles:</b> {s['articles']} | <b>Tags:</b> {s['article_tags']} | <b>History:</b> {s['delivery_history']}\n"
        f"<b>DB size:</b> {size_mb:.2f} MB\n"
        f"<b>Feeds:</b> tracked={s['feeds_tracked']} failing={s['feeds_failing']}\n\n"
        f"<b>Last collector:</b> {html.escape(_fmt_run(s['last_collector_run']))}\n"
        f"<b>Last distributor:</b> {html.escape(_fmt_run(s['last_distributor_run']))}"
    )
    await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML)


async def handle_text_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle custom IANA timezone text input when awaited."""
    if update.effective_user is None or update.effective_message is None:
        return
    if not context.user_data.get("awaiting_timezone"):
        return

    tz = validate_timezone(update.effective_message.text or "")
    if not tz:
        await update.effective_message.reply_text(
            "Invalid timezone name. Try e.g. <code>Asia/Kolkata</code>, <code>Europe/Paris</code>, or <code>America/Chicago</code>.",
            parse_mode=ParseMode.HTML,
        )
        return

    context.user_data.pop("awaiting_timezone", None)
    db = _get_db(context)
    await db.update_timezone(update.effective_user.id, tz)
    await update.effective_message.reply_text(
        f"✅ Timezone updated to <b>{html.escape(tz)}</b>.",
        parse_mode=ParseMode.HTML,
    )


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle all inline keyboard callbacks safely (never raises on stale/unknown data)."""
    query = update.callback_query
    if query is None or query.from_user is None:
        return

    data = query.data or ""
    db = _get_db(context)
    user_id = query.from_user.id

    try:
        await query.answer()
    except BadRequest:
        pass

    if data == "latest:next":
        now = time.monotonic()
        last_tap = float(context.user_data.get("latest_last_tap", 0.0))
        if (now - last_tap) < 1.0:
            return
        context.user_data["latest_last_tap"] = now

        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except BadRequest:
            pass

        next_page = int(context.user_data.get("latest_page", 1)) + 1
        context.user_data["latest_page"] = next_page

        async def _send(text: str, parse_mode: str, markup: InlineKeyboardMarkup | None) -> None:
            if query.message is not None:
                await query.message.reply_text(
                    text,
                    parse_mode=parse_mode,
                    link_preview_options=_LINK_PREVIEW_OFF,
                    reply_markup=markup,
                )

        await send_latest_page(db=db, user_id=user_id, send_fn=_send, page_number=next_page)
        return

    if data == "menu:close":
        await query.edit_message_text("Preferences closed. Use /preferences to reopen.")
        return

    if data == "menu:home":
        prefs = await db.get_user_with_preferences(user_id)
        if prefs:
            await query.edit_message_text(
                _preferences_summary_text(prefs),
                parse_mode=ParseMode.HTML,
                reply_markup=_preferences_menu_markup(),
            )
        return

    if data == "menu:categories":
        prefs = await db.get_user_with_preferences(user_id)
        selected = set(prefs.get("categories", [])) if prefs else set()
        context.user_data["pending_categories"] = selected
        await query.edit_message_text(
            "Select your news <b>categories</b>, then tap <b>Save</b>:",
            parse_mode=ParseMode.HTML,
            reply_markup=_categories_keyboard(selected),
        )
        return

    if data == "menu:countries":
        prefs = await db.get_user_with_preferences(user_id)
        selected = set(prefs.get("countries", [])) if prefs else set()
        context.user_data["pending_countries"] = selected
        await query.edit_message_text(
            "Select your news <b>countries</b> (Worldwide expands to US, UK, IN, AU), then tap <b>Save</b>:",
            parse_mode=ParseMode.HTML,
            reply_markup=_countries_keyboard(selected),
        )
        return

    if data == "menu:frequency":
        prefs = await db.get_user_with_preferences(user_id)
        current = prefs.get("delivery_frequency", "morning_0800") if prefs else "morning_0800"
        await query.edit_message_text(
            "Choose your <b>delivery frequency</b>:",
            parse_mode=ParseMode.HTML,
            reply_markup=_frequency_keyboard(current),
        )
        return

    if data == "menu:per_digest":
        prefs = await db.get_user_with_preferences(user_id)
        current = int(prefs.get("articles_per_digest") or 5) if prefs else 5
        await query.edit_message_text(
            "Choose how many <b>articles per scheduled digest</b>:",
            parse_mode=ParseMode.HTML,
            reply_markup=_per_digest_keyboard(current),
        )
        return

    if data == "menu:timezone":
        prefs = await db.get_user_with_preferences(user_id)
        current = prefs.get("timezone", "Asia/Kolkata") if prefs else "Asia/Kolkata"
        await query.edit_message_text(
            "Choose your <b>timezone</b> for digests and quiet hours:",
            parse_mode=ParseMode.HTML,
            reply_markup=_timezone_keyboard(current),
        )
        return

    if data == "menu:quiet":
        prefs = await db.get_user_with_preferences(user_id)
        if prefs:
            await query.edit_message_text(
                f"<b>Quiet Hours</b> (interval frequencies only)\n\n"
                f"Current setting: <b>{_format_quiet_hours(prefs)}</b>",
                parse_mode=ParseMode.HTML,
                reply_markup=_quiet_keyboard(prefs),
            )
        return

    if data == "menu:keywords":
        prefs = await db.get_user_with_preferences(user_id)
        kws = list(prefs.get("keywords") or []) if prefs else []
        await query.edit_message_text(
            _keywords_text(kws),
            parse_mode=ParseMode.HTML,
            reply_markup=_keywords_keyboard(kws),
        )
        return

    if data.startswith("cat:toggle:"):
        try:
            idx = int(data.split(":")[2])
        except (IndexError, ValueError):
            return
        if 0 <= idx < len(CATEGORIES):
            name = CATEGORIES[idx]
            selected = context.user_data.setdefault("pending_categories", set())
            if name in selected:
                selected.remove(name)
            else:
                selected.add(name)
            try:
                await query.edit_message_reply_markup(reply_markup=_categories_keyboard(selected))
            except BadRequest:
                pass
        return

    if data == "cat:save":
        selected = context.user_data.get("pending_categories", set())
        ordered = [c for c in CATEGORIES if c in selected]
        await db.update_categories(user_id, ordered)
        prefs = await db.get_user_with_preferences(user_id)
        if prefs:
            triggered = await _schedule_first_fetch_if_needed(context, prefs)
            note = "\nFetching your first news now, try /latest in a minute." if triggered else ""
            await query.edit_message_text(
                f"✅ Categories saved!{note}\n\n" + _preferences_summary_text(prefs),
                parse_mode=ParseMode.HTML,
                reply_markup=_preferences_menu_markup(),
            )
        return

    if data.startswith("cty:toggle:"):
        try:
            idx = int(data.split(":")[2])
        except (IndexError, ValueError):
            return
        if 0 <= idx < len(COUNTRIES):
            name = COUNTRIES[idx]
            selected = context.user_data.setdefault("pending_countries", set())
            if name in selected:
                selected.remove(name)
            else:
                selected.add(name)
            try:
                await query.edit_message_reply_markup(reply_markup=_countries_keyboard(selected))
            except BadRequest:
                pass
        return

    if data == "cty:save":
        selected = context.user_data.get("pending_countries", set())
        ordered = [c for c in COUNTRIES if c in selected]
        await db.update_countries(user_id, ordered)
        prefs = await db.get_user_with_preferences(user_id)
        if prefs:
            triggered = await _schedule_first_fetch_if_needed(context, prefs)
            note = "\nFetching your first news now, try /latest in a minute." if triggered else ""
            await query.edit_message_text(
                f"✅ Countries saved!{note}\n\n" + _preferences_summary_text(prefs),
                parse_mode=ParseMode.HTML,
                reply_markup=_preferences_menu_markup(),
            )
        return

    if data.startswith("freq:set:"):
        freq_key = data.split(":", 2)[2]
        if freq_key in DELIVERY_FREQUENCIES:
            await db.update_frequency(user_id, freq_key)
            prefs = await db.get_user_with_preferences(user_id)
            if prefs:
                await query.edit_message_text(
                    "✅ Frequency updated!\n\n" + _preferences_summary_text(prefs),
                    parse_mode=ParseMode.HTML,
                    reply_markup=_preferences_menu_markup(),
                )
        return

    if data.startswith("apd:set:"):
        try:
            count = int(data.split(":")[2])
        except (IndexError, ValueError):
            return
        if count in ALLOWED_ARTICLES_PER_DIGEST:
            await db.update_articles_per_digest(user_id, count)
            prefs = await db.get_user_with_preferences(user_id)
            if prefs:
                await query.edit_message_text(
                    f"✅ Articles per digest set to {count}!\n\n" + _preferences_summary_text(prefs),
                    parse_mode=ParseMode.HTML,
                    reply_markup=_preferences_menu_markup(),
                )
        return

    if data == "tz:custom":
        context.user_data["awaiting_timezone"] = True
        await query.edit_message_text(
            "Reply with your IANA timezone name (e.g. <code>Asia/Kolkata</code>, <code>Europe/Paris</code>, <code>America/Chicago</code>).",
            parse_mode=ParseMode.HTML,
        )
        return

    if data.startswith("tz:set:"):
        try:
            idx = int(data.split(":")[2])
        except (IndexError, ValueError):
            return
        if 0 <= idx < len(COMMON_TIMEZONES):
            tz = COMMON_TIMEZONES[idx]
            await db.update_timezone(user_id, tz)
            prefs = await db.get_user_with_preferences(user_id)
            if prefs:
                await query.edit_message_text(
                    f"✅ Timezone set to {html.escape(tz)}!\n\n" + _preferences_summary_text(prefs),
                    parse_mode=ParseMode.HTML,
                    reply_markup=_preferences_menu_markup(),
                )
        return

    if data.startswith("quiet:pick:"):
        kind = data.split(":")[2]
        if kind in ("start", "end"):
            await query.edit_message_text(
                f"Pick quiet hours <b>{kind}</b> hour (24h, your timezone):",
                parse_mode=ParseMode.HTML,
                reply_markup=_quiet_hours_grid(kind),
            )
        return

    if data.startswith("quiet:set:"):
        parts = data.split(":")
        if len(parts) == 4 and parts[2] in ("start", "end"):
            try:
                hour = int(parts[3]) % 24
            except ValueError:
                return
            prefs = await db.get_user_with_preferences(user_id)
            qs = prefs.get("quiet_start") if prefs else None
            qe = prefs.get("quiet_end") if prefs else None
            if parts[2] == "start":
                qs = hour
                if qe is None:
                    qe = (hour + 8) % 24
            else:
                qe = hour
                if qs is None:
                    qs = (hour - 8) % 24
            await db.update_quiet_hours(user_id, qs, qe)
            updated = await db.get_user_with_preferences(user_id)
            if updated:
                await query.edit_message_text(
                    f"✅ Quiet hours updated: <b>{_format_quiet_hours(updated)}</b>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=_quiet_keyboard(updated),
                )
        return

    if data == "quiet:off":
        await db.update_quiet_hours(user_id, None, None)
        updated = await db.get_user_with_preferences(user_id)
        if updated:
            await query.edit_message_text(
                "✅ Quiet hours turned <b>off</b>.",
                parse_mode=ParseMode.HTML,
                reply_markup=_quiet_keyboard(updated),
            )
        return

    if data.startswith("kw:rm:"):
        try:
            idx = int(data.split(":")[2])
        except (IndexError, ValueError):
            return
        prefs = await db.get_user_with_preferences(user_id)
        kws = list(prefs.get("keywords") or []) if prefs else []
        if 0 <= idx < len(kws):
            kws.pop(idx)
            await db.update_keywords(user_id, kws)
        await query.edit_message_text(
            _keywords_text(kws),
            parse_mode=ParseMode.HTML,
            reply_markup=_keywords_keyboard(kws),
        )
        return
