"""Async SQLite database layer with WAL mode, foreign keys, and schema versioning."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiosqlite

from newsbot.config import (
    DEFAULT_FREQUENCY,
    DEFAULT_LANGUAGE,
    DEFAULT_TIMEZONE,
    RETENTION_DAYS,
    SCHEMA_VERSION,
)

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER UNIQUE NOT NULL,
    username TEXT,
    first_name TEXT,
    language TEXT NOT NULL DEFAULT 'en',
    timezone TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_preferences (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER UNIQUE NOT NULL,
    categories TEXT NOT NULL DEFAULT '[]',
    countries TEXT NOT NULL DEFAULT '[]',
    languages TEXT NOT NULL DEFAULT '["en"]',
    delivery_frequency TEXT NOT NULL DEFAULT 'morning_0800',
    delivery_enabled INTEGER NOT NULL DEFAULT 1,
    last_delivery_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (telegram_id) REFERENCES users(telegram_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS articles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_guid TEXT UNIQUE NOT NULL,
    normalized_url TEXT UNIQUE NOT NULL,
    title TEXT NOT NULL,
    article_url TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    publisher_name TEXT NOT NULL DEFAULT '',
    publisher_url TEXT NOT NULL DEFAULT '',
    published_at TEXT,
    fetched_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS article_tags (
    article_id INTEGER NOT NULL,
    category TEXT NOT NULL,
    country TEXT NOT NULL,
    language TEXT NOT NULL DEFAULT 'en',
    PRIMARY KEY (article_id, category, country),
    FOREIGN KEY (article_id) REFERENCES articles(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS delivery_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER NOT NULL,
    article_id INTEGER NOT NULL,
    sent_at TEXT NOT NULL,
    delivery_status TEXT NOT NULL DEFAULT 'sent',
    UNIQUE (telegram_id, article_id),
    FOREIGN KEY (article_id) REFERENCES articles(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_article_tags_cat_country
    ON article_tags(category, country);

CREATE INDEX IF NOT EXISTS idx_articles_published_at
    ON articles(published_at);

CREATE INDEX IF NOT EXISTS idx_delivery_history_telegram_id
    ON delivery_history(telegram_id);
"""


def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


class Database:
    """Manages a single async SQLite connection optimized for low memory."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    @property
    def conn(self) -> aiosqlite.Connection:
        """Return the active SQLite connection or raise if not connected."""
        if self._conn is None:
            raise RuntimeError("Database is not connected. Call connect() first.")
        return self._conn

    async def connect(self) -> None:
        """Open SQLite connection, enable WAL + foreign keys, and initialize schema."""
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA foreign_keys=ON;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._init_schema()
        logger.info("Database connected: %s", self.db_path)

    async def close(self) -> None:
        """Close the SQLite connection cleanly."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
            logger.info("Database closed")

    async def _init_schema(self) -> None:
        """Create tables and indexes idempotently and record schema_version."""
        await self.conn.executescript(SCHEMA_SQL)
        now = utc_now_iso()
        await self.conn.execute(
            """
            INSERT OR IGNORE INTO schema_version (version, applied_at)
            VALUES (?, ?)
            """,
            (SCHEMA_VERSION, now),
        )
        await self.conn.commit()

    # ------------------------------------------------------------------
    # User & preference operations
    # ------------------------------------------------------------------

    async def upsert_user(
        self,
        telegram_id: int,
        username: str | None,
        first_name: str | None,
        language: str = DEFAULT_LANGUAGE,
        tz: str = DEFAULT_TIMEZONE,
    ) -> bool:
        """Create a new user (and default prefs) or reactivate/update an existing one.

        Returns True if the user was newly created.
        """
        now = utc_now_iso()
        cur = await self.conn.execute(
            "SELECT id FROM users WHERE telegram_id = ?", (telegram_id,)
        )
        existing = await cur.fetchone()

        if existing is None:
            await self.conn.execute(
                """
                INSERT INTO users
                    (telegram_id, username, first_name, language, timezone, active, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (telegram_id, username, first_name, language, tz, now, now),
            )
            await self.conn.execute(
                """
                INSERT OR IGNORE INTO user_preferences
                    (telegram_id, categories, countries, languages, delivery_frequency,
                     delivery_enabled, last_delivery_at, created_at, updated_at)
                VALUES (?, '[]', '[]', ?, ?, 1, NULL, ?, ?)
                """,
                (telegram_id, json.dumps([language]), DEFAULT_FREQUENCY, now, now),
            )
            await self.conn.commit()
            return True

        await self.conn.execute(
            """
            UPDATE users
            SET username = ?, first_name = ?, active = 1, updated_at = ?
            WHERE telegram_id = ?
            """,
            (username, first_name, now, telegram_id),
        )
        await self.conn.commit()
        return False

    async def get_user_with_preferences(self, telegram_id: int) -> dict[str, Any] | None:
        """Fetch a user joined with their preferences, parsing JSON fields."""
        cur = await self.conn.execute(
            """
            SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                   p.categories, p.countries, p.languages, p.delivery_frequency,
                   p.delivery_enabled, p.last_delivery_at
            FROM users u
            JOIN user_preferences p ON p.telegram_id = u.telegram_id
            WHERE u.telegram_id = ?
            """,
            (telegram_id,),
        )
        row = await cur.fetchone()
        if row is None:
            return None
        return _decode_user_pref_row(row)

    async def update_categories(self, telegram_id: int, categories: list[str]) -> None:
        """Persist selected categories for a user."""
        now = utc_now_iso()
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET categories = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (json.dumps(categories), now, telegram_id),
        )
        await self.conn.commit()

    async def update_countries(self, telegram_id: int, countries: list[str]) -> None:
        """Persist selected countries for a user."""
        now = utc_now_iso()
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET countries = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (json.dumps(countries), now, telegram_id),
        )
        await self.conn.commit()

    async def update_frequency(self, telegram_id: int, frequency: str) -> None:
        """Persist delivery frequency for a user."""
        now = utc_now_iso()
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET delivery_frequency = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (frequency, now, telegram_id),
        )
        await self.conn.commit()

    async def update_timezone(self, telegram_id: int, tz: str) -> None:
        """Persist timezone for a user."""
        now = utc_now_iso()
        await self.conn.execute(
            "UPDATE users SET timezone = ?, updated_at = ? WHERE telegram_id = ?",
            (tz, now, telegram_id),
        )
        await self.conn.commit()

    async def set_delivery_enabled(self, telegram_id: int, enabled: bool) -> None:
        """Enable (resume) or disable (pause) scheduled deliveries for a user."""
        now = utc_now_iso()
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET delivery_enabled = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (1 if enabled else 0, now, telegram_id),
        )
        await self.conn.commit()

    async def set_user_active(self, telegram_id: int, active: bool) -> None:
        """Mark a user active or inactive (e.g., on unsubscribe or Forbidden)."""
        now = utc_now_iso()
        await self.conn.execute(
            "UPDATE users SET active = ?, updated_at = ? WHERE telegram_id = ?",
            (1 if active else 0, now, telegram_id),
        )
        await self.conn.commit()

    async def update_last_delivery_at(self, telegram_id: int, sent_at: str | None = None) -> None:
        """Update last_delivery_at after a successful digest send."""
        ts = sent_at or utc_now_iso()
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET last_delivery_at = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (ts, ts, telegram_id),
        )
        await self.conn.commit()

    async def get_active_subscribers(self) -> list[dict[str, Any]]:
        """Return all active, non-paused users with their preferences."""
        cur = await self.conn.execute(
            """
            SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                   p.categories, p.countries, p.languages, p.delivery_frequency,
                   p.delivery_enabled, p.last_delivery_at
            FROM users u
            JOIN user_preferences p ON p.telegram_id = u.telegram_id
            WHERE u.active = 1 AND p.delivery_enabled = 1
            """
        )
        rows = await cur.fetchall()
        return [_decode_user_pref_row(r) for r in rows]

    # ------------------------------------------------------------------
    # Article & tag operations
    # ------------------------------------------------------------------

    async def save_article_with_tag(
        self,
        *,
        article_guid: str,
        normalized_url: str,
        title: str,
        article_url: str,
        description: str,
        publisher_name: str,
        publisher_url: str,
        published_at: str | None,
        category: str,
        country: str,
        language: str,
    ) -> tuple[int, bool]:
        """Insert an article if new (deduped by guid or normalized_url) and attach a tag.

        Returns (article_id, is_new_article).
        """
        cur = await self.conn.execute(
            """
            SELECT id FROM articles
            WHERE article_guid = ? OR normalized_url = ?
            LIMIT 1
            """,
            (article_guid, normalized_url),
        )
        row = await cur.fetchone()
        is_new = False

        if row is not None:
            article_id = int(row["id"])
        else:
            fetched_at = utc_now_iso()
            cur = await self.conn.execute(
                """
                INSERT INTO articles
                    (article_guid, normalized_url, title, article_url, description,
                     publisher_name, publisher_url, published_at, fetched_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    article_guid,
                    normalized_url,
                    title,
                    article_url,
                    description,
                    publisher_name,
                    publisher_url,
                    published_at,
                    fetched_at,
                ),
            )
            article_id = int(cur.lastrowid)
            is_new = True

        await self.conn.execute(
            """
            INSERT OR IGNORE INTO article_tags (article_id, category, country, language)
            VALUES (?, ?, ?, ?)
            """,
            (article_id, category, country, language),
        )
        await self.conn.commit()
        return article_id, is_new

    async def get_unsent_articles_for_user(
        self,
        telegram_id: int,
        categories: list[str],
        countries: list[str],
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Select up to `limit` matching, unsent articles ordered by published_at DESC.

        `countries` should already have 'Worldwide' expanded.
        Returns one entry per normalized_url with a matched category for grouping.
        """
        if not categories or not countries:
            return []

        cat_placeholders = ",".join("?" for _ in categories)
        country_placeholders = ",".join("?" for _ in countries)

        query = f"""
            SELECT
                a.id,
                a.normalized_url,
                a.title,
                a.article_url,
                a.description,
                a.publisher_name,
                a.publisher_url,
                a.published_at,
                MIN(t.category) AS matched_category
            FROM articles a
            JOIN article_tags t ON t.article_id = a.id
            LEFT JOIN delivery_history d
                ON d.article_id = a.id AND d.telegram_id = ?
            WHERE d.id IS NULL
              AND t.category IN ({cat_placeholders})
              AND t.country IN ({country_placeholders})
            GROUP BY a.id, a.normalized_url
            ORDER BY COALESCE(a.published_at, a.fetched_at) DESC
            LIMIT ?
        """
        params: list[Any] = [telegram_id, *categories, *countries, limit]
        cur = await self.conn.execute(query, params)
        rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def record_delivery(
        self,
        telegram_id: int,
        article_ids: list[int],
        status: str = "sent",
    ) -> int:
        """Record sent articles in delivery_history. Ignores duplicates safely."""
        if not article_ids:
            return 0
        now = utc_now_iso()
        inserted = 0
        for article_id in article_ids:
            cur = await self.conn.execute(
                """
                INSERT OR IGNORE INTO delivery_history
                    (telegram_id, article_id, sent_at, delivery_status)
                VALUES (?, ?, ?, ?)
                """,
                (telegram_id, article_id, now, status),
            )
            inserted += cur.rowcount or 0
        await self.conn.commit()
        return inserted

    # ------------------------------------------------------------------
    # Maintenance (retention & cleanup only — no backups)
    # ------------------------------------------------------------------

    async def cleanup_old_data(self, retention_days: int = RETENTION_DAYS) -> tuple[int, int]:
        """Delete articles and delivery_history older than `retention_days`.

        Cascades delete matching article_tags and delivery_history rows for removed articles.
        Returns (deleted_articles, deleted_history).
        """
        cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()

        cur_articles = await self.conn.execute(
            """
            DELETE FROM articles
            WHERE COALESCE(published_at, fetched_at) < ?
            """,
            (cutoff,),
        )
        deleted_articles = cur_articles.rowcount or 0

        cur_history = await self.conn.execute(
            "DELETE FROM delivery_history WHERE sent_at < ?",
            (cutoff,),
        )
        deleted_history = cur_history.rowcount or 0
        await self.conn.commit()
        return deleted_articles, deleted_history

    async def checkpoint_and_vacuum(self) -> str:
        """Run WAL checkpoint (TRUNCATE), VACUUM, and integrity_check."""
        async with self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);") as cur:
            await cur.fetchone()
        await self.conn.commit()
        await self.conn.execute("VACUUM;")
        async with self.conn.execute("PRAGMA integrity_check;") as cur:
            row = await cur.fetchone()
        return str(row[0]) if row else "unknown"


def _decode_user_pref_row(row: aiosqlite.Row) -> dict[str, Any]:
    """Convert a joined user + user_preferences row into a plain dictionary."""
    data = dict(row)
    data["categories"] = json.loads(data.get("categories") or "[]")
    data["countries"] = json.loads(data.get("countries") or "[]")
    data["languages"] = json.loads(data.get("languages") or '["en"]')
    data["active"] = bool(data.get("active", 0))
    data["delivery_enabled"] = bool(data.get("delivery_enabled", 0))
    return data
