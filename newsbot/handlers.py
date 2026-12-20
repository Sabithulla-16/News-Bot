"""Telegram command handlers and inline keyboard preference flows."""

from __future__ import annotations

import html
import logging
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest
from telegram.ext import ContextTypes

from newsbot.config import (
    CATEGORIES,
    COMMON_TIMEZONES,
    COUNTRIES,
    DELIVERY_FREQUENCIES,
    MAX_ARTICLES_PER_DIGEST,
)
from newsbot.db import Database
from newsbot.distributor import format_digest_html
from newsbot.feeds import expand_countries

logger = logging.getLogger(__name__)


def _get_db(context: ContextTypes.DEFAULT_TYPE) -> Database:
    return context.application.bot_data["db"]


async def _ensure_user(update: Update, db: Database) -> bool:
    """Ensure the Telegram user exists in the DB. Returns True if newly created."""
    user = update.effective_user
    if user is None:
        return False
    return await db.upsert_user(
        telegram_id=user.id,
        username=user.username,
        first_name=user.first_name,
    )


def _preferences_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📂 Categories", callback_data="menu:categories")],
            [InlineKeyboardButton("🌍 Countries", callback_data="menu:countries")],
            [InlineKeyboardButton("⏰ Frequency", callback_data="menu:frequency")],
            [InlineKeyboardButton("🕒 Timezone", callback_data="menu:timezone")],
            [InlineKeyboardButton("Close", callback_data="menu:close")],
        ]
    )


def _preferences_summary_text(prefs: dict[str, Any]) -> str:
    cats = html.escape(", ".join(prefs.get("categories") or []) or "None selected")
    countries = html.escape(", ".join(prefs.get("countries") or []) or "None selected")
    freq_key = prefs.get("delivery_frequency") or "morning_0800"
    freq_label = html.escape(DELIVERY_FREQUENCIES.get(freq_key, freq_key))
    tz = html.escape(prefs.get("timezone") or "Asia/Kolkata")
    status = "Active" if prefs.get("delivery_enabled") else "Paused"
    return (
        "<b>Your Preferences</b>\n\n"
        f"<b>Status:</b> {status}\n"
        f"<b>Categories:</b> {cats}\n"
        f"<b>Countries:</b> {countries}\n"
        f"<b>Frequency:</b> {freq_label}\n"
        f"<b>Timezone:</b> {tz}\n\n"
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
                row.append(
                    InlineKeyboardButton(
                        f"{prefix}{name}",
                        callback_data=f"cat:toggle:{idx}",
                    )
                )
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
                row.append(
                    InlineKeyboardButton(
                        f"{prefix}{name}",
                        callback_data=f"cty:toggle:{idx}",
                    )
                )
        rows.append(row)
    rows.append(
        [
            InlineKeyboardButton("💾 Save", callback_data="cty:save"),
            InlineKeyboardButton("⬅️ Back", callback_data="menu:home"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def _frequency_keyboard(current: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for key, label in DELIVERY_FREQUENCIES.items():
        prefix = "✅ " if key == current else ""
        rows.append(
            [InlineKeyboardButton(f"{prefix}{label}", callback_data=f"freq:set:{key}")]
        )
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:home")])
    return InlineKeyboardMarkup(rows)


def _timezone_keyboard(current: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for i in range(0, len(COMMON_TIMEZONES), 2):
        row: list[InlineKeyboardButton] = []
        for idx in (i, i + 1):
            if idx < len(COMMON_TIMEZONES):
                tz = COMMON_TIMEZONES[idx]
                prefix = "✅ " if tz == current else ""
                row.append(
                    InlineKeyboardButton(f"{prefix}{tz}", callback_data=f"tz:set:{idx}")
                )
        rows.append(row)
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu:home")])
    return InlineKeyboardMarkup(rows)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Create the user if new, send welcome text, and open preferences."""
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    is_new = await _ensure_user(update, db)
    name = html.escape(update.effective_user.first_name or "there")
    greeting = (
        f"Welcome, <b>{name}</b>! 👋\n"
        "I deliver personalized news digests based on the categories, countries, and schedule you choose."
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
    """Show available bot commands and usage summary."""
    if update.effective_message is None:
        return
    text = (
        "<b>News Bot Commands</b>\n\n"
        "/start — Register and open setup\n"
        "/preferences — View and edit all settings\n"
        "/categories — Pick news categories\n"
        "/countries — Pick countries (Worldwide expands to US, UK, IN, AU)\n"
        "/latest — Get up to 5 unsent matching articles right now\n"
        "/pause — Pause scheduled digests\n"
        "/resume — Resume scheduled digests\n"
        "/unsubscribe — Stop all deliveries and deactivate your account\n"
        "/help — Show this help message"
    )
    await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML)


async def cmd_preferences(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Open the main preferences menu."""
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
    """Open the multi-select categories inline keyboard."""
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
    """Open the multi-select countries inline keyboard."""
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


async def cmd_latest(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Send up to 5 unsent matching articles immediately and record delivery."""
    if update.effective_user is None or update.effective_message is None:
        return
    db = _get_db(context)
    await _ensure_user(update, db)
    user_id = update.effective_user.id
    prefs = await db.get_user_with_preferences(user_id)
    if not prefs or not prefs["categories"] or not prefs["countries"]:
        await update.effective_message.reply_text(
            "Please select at least one category and one country first using /preferences."
        )
        return

    countries = expand_countries(prefs["countries"])
    articles = await db.get_unsent_articles_for_user(
        telegram_id=user_id,
        categories=prefs["categories"],
        countries=countries,
        limit=MAX_ARTICLES_PER_DIGEST,
    )
    if not articles:
        await update.effective_message.reply_text(
            "No new matching articles right now. Check back after the next update!"
        )
        return

    message = format_digest_html(articles, heading="Latest News")
    await update.effective_message.reply_text(
        message,
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )
    await db.record_delivery(user_id, [int(a["id"]) for a in articles], status="sent")


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Pause scheduled deliveries for this user."""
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
    """Resume scheduled deliveries for this user."""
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
    """Deactivate user and disable scheduled deliveries."""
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


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle inline keyboard button presses for categories, countries, frequency, and timezone."""
    query = update.callback_query
    if query is None or query.from_user is None:
        return
    await query.answer()

    data = query.data or ""
    db = _get_db(context)
    user_id = query.from_user.id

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

    if data == "menu:timezone":
        prefs = await db.get_user_with_preferences(user_id)
        current = prefs.get("timezone", "Asia/Kolkata") if prefs else "Asia/Kolkata"
        await query.edit_message_text(
            "Choose your <b>timezone</b> for morning/evening digests:",
            parse_mode=ParseMode.HTML,
            reply_markup=_timezone_keyboard(current),
        )
        return

    if data.startswith("cat:toggle:"):
        idx = int(data.split(":")[2])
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
            await query.edit_message_text(
                "✅ Categories saved!\n\n" + _preferences_summary_text(prefs),
                parse_mode=ParseMode.HTML,
                reply_markup=_preferences_menu_markup(),
            )
        return

    if data.startswith("cty:toggle:"):
        idx = int(data.split(":")[2])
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
            await query.edit_message_text(
                "✅ Countries saved!\n\n" + _preferences_summary_text(prefs),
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

    if data.startswith("tz:set:"):
        idx = int(data.split(":")[2])
        if 0 <= idx < len(COMMON_TIMEZONES):
            tz = COMMON_TIMEZONES[idx]
            await db.update_timezone(user_id, tz)
            prefs = await db.get_user_with_preferences(user_id)
            if prefs:
                await query.edit_message_text(
                    f"✅ Timezone set to {tz}!\n\n" + _preferences_summary_text(prefs),
                    parse_mode=ParseMode.HTML,
                    reply_markup=_preferences_menu_markup(),
                )
        return
