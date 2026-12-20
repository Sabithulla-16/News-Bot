"""Async SQLite database layer with WAL mode, foreign keys, and schema versioning."""

from __future__ import annotations

import asyncio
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
    MAX_ARTICLES_PER_DIGEST,
    RETENTION_DAYS,
    SCHEMA_VERSION,
)
from newsbot.feeds import expand_countries, is_keyword_topic, keyword_topic, make_feed_key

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
    is_admin INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_preferences (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER UNIQUE NOT NULL,
    categories TEXT NOT NULL DEFAULT '[]',
    countries TEXT NOT NULL DEFAULT '[]',
    languages TEXT NOT NULL DEFAULT '["en"]',
    keywords TEXT NOT NULL DEFAULT '[]',
    delivery_frequency TEXT NOT NULL DEFAULT 'morning_0800',
    delivery_enabled INTEGER NOT NULL DEFAULT 1,
    articles_per_digest INTEGER NOT NULL DEFAULT 5,
    quiet_start INTEGER,
    quiet_end INTEGER,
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
    title_key TEXT NOT NULL DEFAULT '',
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

CREATE TABLE IF NOT EXISTS feed_state (
    feed_key TEXT PRIMARY KEY,
    etag TEXT,
    last_modified TEXT,
    last_fetched_at TEXT,
    last_status INTEGER,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS app_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_article_tags_cat_country
    ON article_tags(category, country);

CREATE INDEX IF NOT EXISTS idx_articles_published_at
    ON articles(published_at);

CREATE INDEX IF NOT EXISTS idx_articles_title_key
    ON articles(title_key);

CREATE INDEX IF NOT EXISTS idx_delivery_history_telegram_id
    ON delivery_history(telegram_id);

CREATE INDEX IF NOT EXISTS idx_delivery_history_sent_at
    ON delivery_history(sent_at);
"""


def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


class Database:
    """Manages a single async SQLite connection optimized for low memory."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None
        self._tx_lock = asyncio.Lock()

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

    async def _table_columns(self, table: str) -> set[str]:
        async with self.conn.execute(f"PRAGMA table_info({table});") as cur:
            rows = await cur.fetchall()
        return {str(r["name"]) for r in rows}

    async def _init_schema(self) -> None:
        """Create tables, migrate missing columns idempotently, and record schema_version."""
        await self.conn.executescript(SCHEMA_SQL)

        user_cols = await self._table_columns("users")
        if "is_admin" not in user_cols:
            await self.conn.execute(
                "ALTER TABLE users ADD COLUMN is_admin INTEGER NOT NULL DEFAULT 0;"
            )

        pref_cols = await self._table_columns("user_preferences")
        if "keywords" not in pref_cols:
            await self.conn.execute(
                "ALTER TABLE user_preferences ADD COLUMN keywords TEXT NOT NULL DEFAULT '[]';"
            )
        if "articles_per_digest" not in pref_cols:
            await self.conn.execute(
                "ALTER TABLE user_preferences ADD COLUMN articles_per_digest INTEGER NOT NULL DEFAULT 5;"
            )
        if "quiet_start" not in pref_cols:
            await self.conn.execute(
                "ALTER TABLE user_preferences ADD COLUMN quiet_start INTEGER;"
            )
        if "quiet_end" not in pref_cols:
            await self.conn.execute(
                "ALTER TABLE user_preferences ADD COLUMN quiet_end INTEGER;"
            )

        art_cols = await self._table_columns("articles")
        if "title_key" not in art_cols:
            await self.conn.execute(
                "ALTER TABLE articles ADD COLUMN title_key TEXT NOT NULL DEFAULT '';"
            )
            await self.conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_articles_title_key ON articles(title_key);"
            )

        now = utc_now_iso()
        await self.conn.execute(
            "INSERT OR IGNORE INTO schema_version (version, applied_at) VALUES (?, ?)",
            (SCHEMA_VERSION, now),
        )
        await self.conn.commit()

    # ------------------------------------------------------------------
    # Admin helpers
    # ------------------------------------------------------------------

    async def promote_existing_user_as_admin(self) -> int | None:
        """If no admin exists in DB yet, promote the earliest user row."""
        async with self.conn.execute(
            "SELECT telegram_id FROM users WHERE is_admin = 1 LIMIT 1"
        ) as cur:
            row = await cur.fetchone()
        if row is not None:
            return int(row["telegram_id"])

        async with self.conn.execute(
            "SELECT telegram_id FROM users ORDER BY id ASC LIMIT 1"
        ) as cur:
            first = await cur.fetchone()
        if first is None:
            return None
        tid = int(first["telegram_id"])
        await self.conn.execute(
            "UPDATE users SET is_admin = 1, updated_at = ? WHERE telegram_id = ?",
            (utc_now_iso(), tid),
        )
        await self.conn.commit()
        return tid

    async def is_admin(self, telegram_id: int, env_admin_ids: frozenset[int]) -> bool:
        """Return True if user is listed in ADMIN_TELEGRAM_IDS or marked is_admin in DB."""
        if telegram_id in env_admin_ids:
            return True
        async with self.conn.execute(
            "SELECT is_admin FROM users WHERE telegram_id = ? LIMIT 1",
            (telegram_id,),
        ) as cur:
            row = await cur.fetchone()
        return bool(row and row["is_admin"])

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
        """Create a new user (and default prefs) or reactivate/update an existing one."""
        now = utc_now_iso()
        async with self.conn.execute(
            "SELECT id FROM users WHERE telegram_id = ?", (telegram_id,)
        ) as cur:
            existing = await cur.fetchone()

        if existing is None:
            await self.conn.execute(
                """
                INSERT INTO users
                    (telegram_id, username, first_name, language, timezone, active, is_admin, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, 1, 0, ?, ?)
                """,
                (telegram_id, username, first_name, language, tz, now, now),
            )
            await self.conn.execute(
                """
                INSERT OR IGNORE INTO user_preferences
                    (telegram_id, categories, countries, languages, keywords, delivery_frequency,
                     delivery_enabled, articles_per_digest, quiet_start, quiet_end,
                     last_delivery_at, created_at, updated_at)
                VALUES (?, '[]', '[]', ?, '[]', ?, 1, ?, NULL, NULL, NULL, ?, ?)
                """,
                (
                    telegram_id,
                    json.dumps([language]),
                    DEFAULT_FREQUENCY,
                    MAX_ARTICLES_PER_DIGEST,
                    now,
                    now,
                ),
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
        async with self.conn.execute(
            """
            SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                   u.is_admin,
                   p.categories, p.countries, p.languages, p.keywords, p.delivery_frequency,
                   p.delivery_enabled, p.articles_per_digest, p.quiet_start, p.quiet_end,
                   p.last_delivery_at
            FROM users u
            JOIN user_preferences p ON p.telegram_id = u.telegram_id
            WHERE u.telegram_id = ?
            """,
            (telegram_id,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return _decode_user_pref_row(row)

    async def update_categories(self, telegram_id: int, categories: list[str]) -> None:
        """Persist selected categories for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET categories = ?, updated_at = ? WHERE telegram_id = ?",
            (json.dumps(categories), utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_countries(self, telegram_id: int, countries: list[str]) -> None:
        """Persist selected countries for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET countries = ?, updated_at = ? WHERE telegram_id = ?",
            (json.dumps(countries), utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_keywords(self, telegram_id: int, keywords: list[str]) -> None:
        """Persist custom keywords for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET keywords = ?, updated_at = ? WHERE telegram_id = ?",
            (json.dumps(keywords), utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_frequency(self, telegram_id: int, frequency: str) -> None:
        """Persist delivery frequency for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET delivery_frequency = ?, updated_at = ? WHERE telegram_id = ?",
            (frequency, utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_articles_per_digest(self, telegram_id: int, count: int) -> None:
        """Persist articles_per_digest preference for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET articles_per_digest = ?, updated_at = ? WHERE telegram_id = ?",
            (int(count), utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_quiet_hours(
        self,
        telegram_id: int,
        quiet_start: int | None,
        quiet_end: int | None,
    ) -> None:
        """Persist quiet hours window (0-23 or NULL to disable)."""
        await self.conn.execute(
            """
            UPDATE user_preferences
            SET quiet_start = ?, quiet_end = ?, updated_at = ?
            WHERE telegram_id = ?
            """,
            (quiet_start, quiet_end, utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_timezone(self, telegram_id: int, tz: str) -> None:
        """Persist timezone for a user."""
        await self.conn.execute(
            "UPDATE users SET timezone = ?, updated_at = ? WHERE telegram_id = ?",
            (tz, utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def set_delivery_enabled(self, telegram_id: int, enabled: bool) -> None:
        """Enable (resume) or disable (pause) scheduled deliveries for a user."""
        await self.conn.execute(
            "UPDATE user_preferences SET delivery_enabled = ?, updated_at = ? WHERE telegram_id = ?",
            (1 if enabled else 0, utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def set_user_active(self, telegram_id: int, active: bool) -> None:
        """Mark a user active or inactive (e.g., on unsubscribe or Forbidden)."""
        await self.conn.execute(
            "UPDATE users SET active = ?, updated_at = ? WHERE telegram_id = ?",
            (1 if active else 0, utc_now_iso(), telegram_id),
        )
        await self.conn.commit()

    async def update_last_delivery_at(self, telegram_id: int, sent_at: str | None = None) -> None:
        """Update last_delivery_at after a successful digest send."""
        ts = sent_at or utc_now_iso()
        await self.conn.execute(
            "UPDATE user_preferences SET last_delivery_at = ?, updated_at = ? WHERE telegram_id = ?",
            (ts, ts, telegram_id),
        )
        await self.conn.commit()

    async def get_active_subscribers(self) -> list[dict[str, Any]]:
        """Return all active, non-paused users with their preferences."""
        async with self.conn.execute(
            """
            SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                   u.is_admin,
                   p.categories, p.countries, p.languages, p.keywords, p.delivery_frequency,
                   p.delivery_enabled, p.articles_per_digest, p.quiet_start, p.quiet_end,
                   p.last_delivery_at
            FROM users u
            JOIN user_preferences p ON p.telegram_id = u.telegram_id
            WHERE u.active = 1 AND p.delivery_enabled = 1
            """
        ) as cur:
            rows = await cur.fetchall()
        return [_decode_user_pref_row(r) for r in rows]

    async def count_distinct_keyword_feeds(self, extra_pair_user: dict[str, Any] | None = None) -> int:
        """Count distinct (kw:<keyword>, country) feeds across all active/paused users."""
        async with self.conn.execute(
            "SELECT p.keywords, p.countries FROM user_preferences p JOIN users u ON u.telegram_id = p.telegram_id WHERE u.active = 1"
        ) as cur:
            rows = await cur.fetchall()
        feeds: set[tuple[str, str]] = set()
        for r in rows:
            kws = json.loads(r["keywords"] or "[]")
            countries = expand_countries(json.loads(r["countries"] or "[]"))
            for kw in kws:
                topic = kw if is_keyword_topic(kw) else keyword_topic(kw)
                for c in countries:
                    feeds.add((topic, c))
        if extra_pair_user:
            countries = expand_countries(extra_pair_user.get("countries") or [])
            for kw in extra_pair_user.get("keywords") or []:
                topic = kw if is_keyword_topic(kw) else keyword_topic(kw)
                for c in countries:
                    feeds.add((topic, c))
        return len(feeds)

    # ------------------------------------------------------------------
    # Article & tag operations
    # ------------------------------------------------------------------

    async def save_articles_batch(
        self,
        feed_articles: list[dict[str, Any]],
        category: str,
        country: str,
        language: str,
    ) -> dict[str, int]:
        """Save all articles for one feed in a single transaction."""
        seen = 0
        new = 0
        if not feed_articles:
            return {"seen": 0, "new": 0}

        fetched_at = utc_now_iso()
        async with self._tx_lock:
            await self.conn.execute("BEGIN")
            try:
                for art in feed_articles:
                    seen += 1
                    async with self.conn.execute(
                        "SELECT id FROM articles WHERE article_guid = ? OR normalized_url = ? LIMIT 1",
                        (art["article_guid"], art["normalized_url"]),
                    ) as cur:
                        row = await cur.fetchone()

                    if row is not None:
                        article_id = int(row["id"])
                    else:
                        cur = await self.conn.execute(
                            """
                            INSERT INTO articles
                                (article_guid, normalized_url, title, title_key, article_url,
                                 description, publisher_name, publisher_url, published_at, fetched_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                art["article_guid"],
                                art["normalized_url"],
                                art["title"],
                                art.get("title_key", ""),
                                art["article_url"],
                                art.get("description", ""),
                                art.get("publisher_name", ""),
                                art.get("publisher_url", ""),
                                art.get("published_at"),
                                fetched_at,
                            ),
                        )
                        article_id = int(cur.lastrowid)
                        new += 1

                    await self.conn.execute(
                        """
                        INSERT OR IGNORE INTO article_tags (article_id, category, country, language)
                        VALUES (?, ?, ?, ?)
                        """,
                        (article_id, category, country, language),
                    )
                await self.conn.commit()
            except Exception:
                await self.conn.rollback()
                raise

        return {"seen": seen, "new": new}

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
        title_key: str = "",
    ) -> tuple[int, bool]:
        """Single-article wrapper kept for compatibility and unit tests."""
        res = await self.save_articles_batch(
            [
                {
                    "article_guid": article_guid,
                    "normalized_url": normalized_url,
                    "title": title,
                    "title_key": title_key,
                    "article_url": article_url,
                    "description": description,
                    "publisher_name": publisher_name,
                    "publisher_url": publisher_url,
                    "published_at": published_at,
                }
            ],
            category=category,
            country=country,
            language=language,
        )
        async with self.conn.execute(
            "SELECT id FROM articles WHERE article_guid = ? OR normalized_url = ? LIMIT 1",
            (article_guid, normalized_url),
        ) as cur:
            row = await cur.fetchone()
        return int(row["id"]), res["new"] == 1

    async def get_unsent_articles_for_user(
        self,
        telegram_id: int,
        categories: list[str],
        countries: list[str],
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Fetch up to `limit * 6` unsent candidates excluding duplicate title_keys.

        Pending and sent rows in delivery_history both count as delivered.
        Returns `matched_categories` (list[str]) for round-robin diversity selection.
        """
        if not categories or not countries:
            return []

        cat_placeholders = ",".join("?" for _ in categories)
        country_placeholders = ",".join("?" for _ in countries)
        candidate_limit = max(limit, limit * 6)

        query = f"""
            SELECT
                a.id,
                a.normalized_url,
                a.title,
                a.title_key,
                a.article_url,
                a.description,
                a.publisher_name,
                a.publisher_url,
                a.published_at,
                GROUP_CONCAT(DISTINCT t.category) AS matched_categories_csv
            FROM articles a
            JOIN article_tags t ON t.article_id = a.id
            LEFT JOIN delivery_history d
                ON d.article_id = a.id AND d.telegram_id = ?
            WHERE d.id IS NULL
              AND t.category IN ({cat_placeholders})
              AND t.country IN ({country_placeholders})
              AND (
                  a.title_key = ''
                  OR NOT EXISTS (
                      SELECT 1
                      FROM delivery_history dh2
                      JOIN articles a2 ON a2.id = dh2.article_id
                      WHERE dh2.telegram_id = ?
                        AND a2.title_key = a.title_key
                  )
              )
            GROUP BY a.id, a.normalized_url
            ORDER BY COALESCE(a.published_at, a.fetched_at) DESC
            LIMIT ?
        """
        params: list[Any] = [telegram_id, *categories, *countries, telegram_id, candidate_limit]
        async with self.conn.execute(query, params) as cur:
            rows = await cur.fetchall()

        results: list[dict[str, Any]] = []
        for r in rows:
            item = dict(r)
            raw_csv = item.pop("matched_categories_csv", "") or ""
            item["matched_categories"] = [c for c in raw_csv.split(",") if c]
            item["matched_category"] = item["matched_categories"][0] if item["matched_categories"] else ""
            results.append(item)
        return results

    # ------------------------------------------------------------------
    # Atomic claim-before-send delivery history
    # ------------------------------------------------------------------

    async def claim_articles(self, telegram_id: int, article_ids: list[int]) -> list[int]:
        """Atomically claim articles with status='pending'. Returns actually claimed IDs."""
        if not article_ids:
            return []
        now = utc_now_iso()
        claimed: list[int] = []
        async with self._tx_lock:
            await self.conn.execute("BEGIN IMMEDIATE")
            try:
                for article_id in article_ids:
                    cur = await self.conn.execute(
                        """
                        INSERT OR IGNORE INTO delivery_history
                            (telegram_id, article_id, sent_at, delivery_status)
                        VALUES (?, ?, ?, 'pending')
                        """,
                        (telegram_id, int(article_id), now),
                    )
                    if cur.rowcount:
                        claimed.append(int(article_id))
                await self.conn.commit()
            except Exception:
                await self.conn.rollback()
                raise
        return claimed

    async def mark_delivery_sent(self, telegram_id: int, article_ids: list[int]) -> None:
        """Promote pending delivery_history rows to 'sent'."""
        if not article_ids:
            return
        placeholders = ",".join("?" for _ in article_ids)
        await self.conn.execute(
            f"""
            UPDATE delivery_history
            SET delivery_status = 'sent', sent_at = ?
            WHERE telegram_id = ? AND article_id IN ({placeholders})
            """,
            (utc_now_iso(), telegram_id, *[int(i) for i in article_ids]),
        )
        await self.conn.commit()

    async def release_claim(self, telegram_id: int, article_ids: list[int]) -> None:
        """Delete pending rows after a definite send failure so they can be retried."""
        if not article_ids:
            return
        placeholders = ",".join("?" for _ in article_ids)
        await self.conn.execute(
            f"""
            DELETE FROM delivery_history
            WHERE telegram_id = ?
              AND delivery_status = 'pending'
              AND article_id IN ({placeholders})
            """,
            (telegram_id, *[int(i) for i in article_ids]),
        )
        await self.conn.commit()

    async def record_delivery(
        self,
        telegram_id: int,
        article_ids: list[int],
        status: str = "sent",
    ) -> int:
        """Compatibility helper inserting delivery_history rows safely."""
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
                (telegram_id, int(article_id), now, status),
            )
            inserted += cur.rowcount or 0
        await self.conn.commit()
        return inserted

    # ------------------------------------------------------------------
    # Feed state & app state
    # ------------------------------------------------------------------

    async def get_feed_state(self, feed_key: str) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT * FROM feed_state WHERE feed_key = ? LIMIT 1", (feed_key,)
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row else None

    async def update_feed_state(
        self,
        feed_key: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
        status: int | None = None,
        failed: bool = False,
        error: str | None = None,
    ) -> int:
        """Update feed_state and return the new consecutive_failures count."""
        existing = await self.get_feed_state(feed_key)
        prev_failures = int(existing["consecutive_failures"]) if existing else 0
        failures = prev_failures + 1 if failed else 0
        new_etag = etag if etag is not None else (existing.get("etag") if existing else None)
        new_lm = (
            last_modified
            if last_modified is not None
            else (existing.get("last_modified") if existing else None)
        )
        now = utc_now_iso()
        await self.conn.execute(
            """
            INSERT INTO feed_state
                (feed_key, etag, last_modified, last_fetched_at, last_status, consecutive_failures, last_error)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(feed_key) DO UPDATE SET
                etag = excluded.etag,
                last_modified = excluded.last_modified,
                last_fetched_at = excluded.last_fetched_at,
                last_status = excluded.last_status,
                consecutive_failures = excluded.consecutive_failures,
                last_error = excluded.last_error
            """,
            (feed_key, new_etag, new_lm, now, status, failures, error),
        )
        await self.conn.commit()
        return failures

    async def get_stale_feed_pairs(
        self,
        pairs: list[tuple[str, str]],
        stale_minutes: int = 30,
    ) -> list[tuple[str, str]]:
        """Return pairs with no feed_state row or last_fetched_at older than `stale_minutes`."""
        if not pairs:
            return []
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=stale_minutes)).isoformat()
        keys = [make_feed_key(t, c) for t, c in pairs]
        placeholders = ",".join("?" for _ in keys)
        async with self.conn.execute(
            f"SELECT feed_key, last_fetched_at FROM feed_state WHERE feed_key IN ({placeholders})",
            keys,
        ) as cur:
            rows = await cur.fetchall()
        fetched_map = {str(r["feed_key"]): r["last_fetched_at"] for r in rows}

        stale: list[tuple[str, str]] = []
        for topic, country in pairs:
            key = make_feed_key(topic, country)
            last = fetched_map.get(key)
            if not last or str(last) < cutoff:
                stale.append((topic, country))
        return stale

    async def prune_feed_state(
        self,
        active_feed_keys: set[str],
        retention_days: int = RETENTION_DAYS,
    ) -> int:
        """Delete feed_state rows not in `active_feed_keys` and older than `retention_days`."""
        cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()
        async with self.conn.execute(
            "SELECT feed_key, last_fetched_at FROM feed_state"
        ) as cur:
            rows = await cur.fetchall()
        to_delete = [
            str(r["feed_key"])
            for r in rows
            if str(r["feed_key"]) not in active_feed_keys
            and (not r["last_fetched_at"] or str(r["last_fetched_at"]) < cutoff)
        ]
        if not to_delete:
            return 0
        placeholders = ",".join("?" for _ in to_delete)
        cur = await self.conn.execute(
            f"DELETE FROM feed_state WHERE feed_key IN ({placeholders})",
            to_delete,
        )
        await self.conn.commit()
        return cur.rowcount or 0

    async def set_app_state(self, key: str, value: dict[str, Any]) -> None:
        now = utc_now_iso()
        await self.conn.execute(
            """
            INSERT INTO app_state (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            """,
            (key, json.dumps(value), now),
        )
        await self.conn.commit()

    async def get_app_state(self, key: str) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT value, updated_at FROM app_state WHERE key = ? LIMIT 1", (key,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return {"value": json.loads(row["value"]), "updated_at": row["updated_at"]}

    # ------------------------------------------------------------------
    # Stats & maintenance
    # ------------------------------------------------------------------

    async def get_stats(self) -> dict[str, Any]:
        """Collect operational stats for the admin /stats command."""
        async def _count(sql: str) -> int:
            async with self.conn.execute(sql) as cur:
                row = await cur.fetchone()
            return int(row[0]) if row else 0

        freq_counts: dict[str, int] = {}
        async with self.conn.execute(
            """
            SELECT p.delivery_frequency, COUNT(*) AS cnt
            FROM user_preferences p
            JOIN users u ON u.telegram_id = p.telegram_id
            WHERE u.active = 1
            GROUP BY p.delivery_frequency
            """
        ) as cur:
            for r in await cur.fetchall():
                freq_counts[str(r["delivery_frequency"])] = int(r["cnt"])

        db_size_bytes = 0
        if self.db_path != ":memory:":
            p = Path(self.db_path)
            if p.exists():
                db_size_bytes = p.stat().st_size

        return {
            "total_users": await _count("SELECT COUNT(*) FROM users"),
            "active_users": await _count("SELECT COUNT(*) FROM users WHERE active = 1"),
            "paused_users": await _count(
                "SELECT COUNT(*) FROM user_preferences p JOIN users u ON u.telegram_id = p.telegram_id WHERE u.active = 1 AND p.delivery_enabled = 0"
            ),
            "users_per_frequency": freq_counts,
            "articles": await _count("SELECT COUNT(*) FROM articles"),
            "article_tags": await _count("SELECT COUNT(*) FROM article_tags"),
            "delivery_history": await _count("SELECT COUNT(*) FROM delivery_history"),
            "db_size_bytes": db_size_bytes,
            "feeds_tracked": await _count("SELECT COUNT(*) FROM feed_state"),
            "feeds_failing": await _count("SELECT COUNT(*) FROM feed_state WHERE consecutive_failures > 0"),
            "last_collector_run": await self.get_app_state("last_collector_run"),
            "last_distributor_run": await self.get_app_state("last_distributor_run"),
        }

    async def cleanup_old_data(self, retention_days: int = RETENTION_DAYS) -> tuple[int, int]:
        """Delete articles and delivery_history older than `retention_days`."""
        cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()

        cur_articles = await self.conn.execute(
            "DELETE FROM articles WHERE COALESCE(published_at, fetched_at) < ?",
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
    data["keywords"] = json.loads(data.get("keywords") or "[]")
    data["active"] = bool(data.get("active", 0))
    data["is_admin"] = bool(data.get("is_admin", 0))
    data["delivery_enabled"] = bool(data.get("delivery_enabled", 0))
    data["articles_per_digest"] = int(data.get("articles_per_digest") or MAX_ARTICLES_PER_DIGEST)
    return data
