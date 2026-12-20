"""Async Postgres (Supabase) backend using asyncpg with advisory-lock migrations."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

from newsbot.config import (
    DB_POOL_MAX_SIZE,
    DB_POOL_MIN_SIZE,
    DEFAULT_FREQUENCY,
    DEFAULT_LANGUAGE,
    DEFAULT_TIMEZONE,
    MAX_ARTICLES_PER_DIGEST,
    RETENTION_DAYS,
    SCHEMA_VERSION,
)
from newsbot.feeds import expand_countries, is_keyword_topic, keyword_topic, make_feed_key

logger = logging.getLogger(__name__)

_VALID_SCHEMA_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

PG_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS users (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT UNIQUE NOT NULL,
    username TEXT,
    first_name TEXT,
    language TEXT NOT NULL DEFAULT 'en',
    timezone TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    active BOOLEAN NOT NULL DEFAULT TRUE,
    is_admin BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_preferences (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT UNIQUE NOT NULL
        REFERENCES users(telegram_id) ON DELETE CASCADE,
    categories JSONB NOT NULL DEFAULT '[]'::jsonb,
    countries JSONB NOT NULL DEFAULT '[]'::jsonb,
    languages JSONB NOT NULL DEFAULT '["en"]'::jsonb,
    keywords TEXT[] NOT NULL DEFAULT '{}',
    delivery_frequency TEXT NOT NULL DEFAULT 'morning_0800',
    delivery_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    articles_per_digest SMALLINT NOT NULL DEFAULT 5,
    quiet_start SMALLINT,
    quiet_end SMALLINT,
    last_delivery_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS articles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    article_guid TEXT UNIQUE NOT NULL,
    normalized_url TEXT UNIQUE NOT NULL,
    title TEXT NOT NULL,
    title_key TEXT NOT NULL DEFAULT '',
    article_url TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    publisher_name TEXT NOT NULL DEFAULT '',
    publisher_url TEXT NOT NULL DEFAULT '',
    published_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS article_tags (
    article_id BIGINT NOT NULL
        REFERENCES articles(id) ON DELETE CASCADE,
    category TEXT NOT NULL,
    country TEXT NOT NULL,
    language TEXT NOT NULL DEFAULT 'en',
    PRIMARY KEY (article_id, category, country)
);

CREATE TABLE IF NOT EXISTS delivery_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT NOT NULL,
    article_id BIGINT NOT NULL
        REFERENCES articles(id) ON DELETE CASCADE,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivery_status TEXT NOT NULL DEFAULT 'sent',
    UNIQUE (telegram_id, article_id)
);

CREATE TABLE IF NOT EXISTS feed_state (
    feed_key TEXT PRIMARY KEY,
    etag TEXT,
    last_modified TEXT,
    last_fetched_at TIMESTAMPTZ,
    last_status INTEGER,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS app_state (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Idempotent column upgrades for existing v1 databases
ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE user_preferences ADD COLUMN IF NOT EXISTS keywords TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE user_preferences ADD COLUMN IF NOT EXISTS articles_per_digest SMALLINT NOT NULL DEFAULT 5;
ALTER TABLE user_preferences ADD COLUMN IF NOT EXISTS quiet_start SMALLINT;
ALTER TABLE user_preferences ADD COLUMN IF NOT EXISTS quiet_end SMALLINT;
ALTER TABLE articles ADD COLUMN IF NOT EXISTS title_key TEXT NOT NULL DEFAULT '';

-- Indexes
CREATE INDEX IF NOT EXISTS idx_article_tags_cat_country ON article_tags (category, country);
CREATE INDEX IF NOT EXISTS idx_articles_published_at ON articles (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_articles_title_key ON articles (title_key);
CREATE INDEX IF NOT EXISTS idx_delivery_history_telegram_id ON delivery_history (telegram_id);
CREATE INDEX IF NOT EXISTS idx_delivery_history_sent_at ON delivery_history (sent_at);

-- RLS enabled with no public policies (server connects with privileged role)
ALTER TABLE schema_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE users ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_preferences ENABLE ROW LEVEL SECURITY;
ALTER TABLE articles ENABLE ROW LEVEL SECURITY;
ALTER TABLE article_tags ENABLE ROW LEVEL SECURITY;
ALTER TABLE delivery_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE feed_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE app_state ENABLE ROW LEVEL SECURITY;
"""


def _safe_key(value: str, max_bytes: int = 200) -> str:
    cleaned = (value or "").replace("\x00", "").strip()
    if not cleaned:
        return ""
    if len(cleaned.encode("utf-8")) <= max_bytes:
        return cleaned
    return "sha256:" + hashlib.sha256(cleaned.encode("utf-8")).hexdigest()


def _strip_nul(value: str) -> str:
    return (value or "").replace("\x00", "")


def _parse_ts(value: str | datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _decode_json_list(val: Any) -> list[str]:
    if val is None:
        return []
    if isinstance(val, list):
        return list(val)
    if isinstance(val, str):
        parsed = json.loads(val)
        return list(parsed) if isinstance(parsed, list) else []
    return list(val)


def _flatten_pg_user_row(row: asyncpg.Record) -> dict[str, Any]:
    return {
        "telegram_id": int(row["telegram_id"]),
        "username": row["username"],
        "first_name": row["first_name"],
        "language": row["language"] or DEFAULT_LANGUAGE,
        "timezone": row["timezone"] or DEFAULT_TIMEZONE,
        "active": bool(row["active"]),
        "is_admin": bool(row["is_admin"]),
        "categories": _decode_json_list(row["categories"]),
        "countries": _decode_json_list(row["countries"]),
        "languages": _decode_json_list(row["languages"]) or [DEFAULT_LANGUAGE],
        "keywords": list(row["keywords"] or []),
        "delivery_frequency": row["delivery_frequency"] or DEFAULT_FREQUENCY,
        "delivery_enabled": bool(row["delivery_enabled"]),
        "articles_per_digest": int(row["articles_per_digest"] or MAX_ARTICLES_PER_DIGEST),
        "quiet_start": row["quiet_start"],
        "quiet_end": row["quiet_end"],
        "last_delivery_at": _iso(row["last_delivery_at"]),
    }


class PostgresDatabase:
    """Async Postgres backend powered by asyncpg."""

    def __init__(
        self,
        database_url: str,
        *,
        min_size: int = DB_POOL_MIN_SIZE,
        max_size: int = DB_POOL_MAX_SIZE,
        schema: str | None = None,
    ) -> None:
        self.database_url = database_url
        self.min_size = min_size
        self.max_size = max_size
        if schema is not None and not _VALID_SCHEMA_RE.match(schema):
            raise ValueError(f"Invalid schema name: {schema!r}")
        self.schema = schema
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("PostgresDatabase is not connected. Call connect() first.")
        return self._pool

    async def connect(self) -> None:
        """Create the asyncpg connection pool and run idempotent advisory-locked migrations."""
        server_settings: dict[str, str] = {}
        if self.schema:
            server_settings["search_path"] = self.schema

        self._pool = await asyncpg.create_pool(
            dsn=self.database_url,
            min_size=self.min_size,
            max_size=self.max_size,
            command_timeout=30.0,
            statement_cache_size=0,  # Required for Supabase PgBouncer transaction pooler
            server_settings=server_settings or None,
        )
        await self._init_schema()
        logger.info("Postgres database pool connected (min=%d, max=%d)", self.min_size, self.max_size)

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            logger.info("Postgres database pool closed")

    async def _init_schema(self) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute("SELECT pg_advisory_lock(hashtext('newsbot_schema_migrations'))")
            try:
                if self.schema:
                    await conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{self.schema}"')
                    await conn.execute(f'SET search_path TO "{self.schema}"')
                await conn.execute(PG_SCHEMA_SQL)
                await conn.execute(
                    """
                    INSERT INTO schema_version (version, applied_at)
                    VALUES ($1, NOW())
                    ON CONFLICT (version) DO NOTHING
                    """,
                    SCHEMA_VERSION,
                )
            finally:
                await conn.execute("SELECT pg_advisory_unlock(hashtext('newsbot_schema_migrations'))")

    # ------------------------------------------------------------------
    # Admin helpers
    # ------------------------------------------------------------------

    async def promote_existing_user_as_admin(self) -> int | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT telegram_id FROM users WHERE is_admin = TRUE LIMIT 1")
            if row is not None:
                return int(row["telegram_id"])
            first = await conn.fetchrow("SELECT telegram_id FROM users ORDER BY id ASC LIMIT 1")
            if first is None:
                return None
            tid = int(first["telegram_id"])
            await conn.execute(
                "UPDATE users SET is_admin = TRUE, updated_at = NOW() WHERE telegram_id = $1",
                tid,
            )
            return tid

    async def is_admin(self, telegram_id: int, env_admin_ids: frozenset[int]) -> bool:
        if telegram_id in env_admin_ids:
            return True
        async with self.pool.acquire() as conn:
            val = await conn.fetchval(
                "SELECT is_admin FROM users WHERE telegram_id = $1 LIMIT 1",
                telegram_id,
            )
        return bool(val)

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
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                exists = await conn.fetchval(
                    "SELECT 1 FROM users WHERE telegram_id = $1 LIMIT 1",
                    telegram_id,
                )
                if not exists:
                    await conn.execute(
                        """
                        INSERT INTO users
                            (telegram_id, username, first_name, language, timezone, active, is_admin, created_at, updated_at)
                        VALUES ($1, $2, $3, $4, $5, TRUE, FALSE, NOW(), NOW())
                        """,
                        telegram_id,
                        username,
                        first_name,
                        language,
                        tz,
                    )
                    await conn.execute(
                        """
                        INSERT INTO user_preferences
                            (telegram_id, categories, countries, languages, keywords,
                             delivery_frequency, delivery_enabled, articles_per_digest,
                             created_at, updated_at)
                        VALUES ($1, '[]'::jsonb, '[]'::jsonb, $2::jsonb, '{}', $3, TRUE, $4, NOW(), NOW())
                        ON CONFLICT (telegram_id) DO NOTHING
                        """,
                        telegram_id,
                        json.dumps([language]),
                        DEFAULT_FREQUENCY,
                        MAX_ARTICLES_PER_DIGEST,
                    )
                    return True

                await conn.execute(
                    """
                    UPDATE users
                    SET username = $1, first_name = $2, active = TRUE, updated_at = NOW()
                    WHERE telegram_id = $3
                    """,
                    username,
                    first_name,
                    telegram_id,
                )
                return False

    async def get_user_with_preferences(self, telegram_id: int) -> dict[str, Any] | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                       u.is_admin,
                       p.categories, p.countries, p.languages, p.keywords, p.delivery_frequency,
                       p.delivery_enabled, p.articles_per_digest, p.quiet_start, p.quiet_end,
                       p.last_delivery_at
                FROM users u
                JOIN user_preferences p ON p.telegram_id = u.telegram_id
                WHERE u.telegram_id = $1
                """,
                telegram_id,
            )
        return _flatten_pg_user_row(row) if row else None

    async def update_categories(self, telegram_id: int, categories: list[str]) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET categories = $1::jsonb, updated_at = NOW() WHERE telegram_id = $2",
                json.dumps(categories),
                telegram_id,
            )

    async def update_countries(self, telegram_id: int, countries: list[str]) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET countries = $1::jsonb, updated_at = NOW() WHERE telegram_id = $2",
                json.dumps(countries),
                telegram_id,
            )

    async def update_keywords(self, telegram_id: int, keywords: list[str]) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET keywords = $1::text[], updated_at = NOW() WHERE telegram_id = $2",
                keywords,
                telegram_id,
            )

    async def update_frequency(self, telegram_id: int, frequency: str) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET delivery_frequency = $1, updated_at = NOW() WHERE telegram_id = $2",
                frequency,
                telegram_id,
            )

    async def update_articles_per_digest(self, telegram_id: int, count: int) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET articles_per_digest = $1, updated_at = NOW() WHERE telegram_id = $2",
                int(count),
                telegram_id,
            )

    async def update_quiet_hours(
        self,
        telegram_id: int,
        quiet_start: int | None,
        quiet_end: int | None,
    ) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET quiet_start = $1, quiet_end = $2, updated_at = NOW() WHERE telegram_id = $3",
                quiet_start,
                quiet_end,
                telegram_id,
            )

    async def update_timezone(self, telegram_id: int, tz: str) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE users SET timezone = $1, updated_at = NOW() WHERE telegram_id = $2",
                tz,
                telegram_id,
            )

    async def set_delivery_enabled(self, telegram_id: int, enabled: bool) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET delivery_enabled = $1, updated_at = NOW() WHERE telegram_id = $2",
                enabled,
                telegram_id,
            )

    async def set_user_active(self, telegram_id: int, active: bool) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE users SET active = $1, updated_at = NOW() WHERE telegram_id = $2",
                active,
                telegram_id,
            )

    async def update_last_delivery_at(self, telegram_id: int, sent_at: str | None = None) -> None:
        ts = _parse_ts(sent_at) or datetime.now(timezone.utc)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE user_preferences SET last_delivery_at = $1, updated_at = NOW() WHERE telegram_id = $2",
                ts,
                telegram_id,
            )

    async def get_active_subscribers(self) -> list[dict[str, Any]]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT u.telegram_id, u.username, u.first_name, u.language, u.timezone, u.active,
                       u.is_admin,
                       p.categories, p.countries, p.languages, p.keywords, p.delivery_frequency,
                       p.delivery_enabled, p.articles_per_digest, p.quiet_start, p.quiet_end,
                       p.last_delivery_at
                FROM users u
                JOIN user_preferences p ON p.telegram_id = u.telegram_id
                WHERE u.active = TRUE AND p.delivery_enabled = TRUE
                """
            )
        return [_flatten_pg_user_row(r) for r in rows]

    async def count_distinct_keyword_feeds(self, extra_pair_user: dict[str, Any] | None = None) -> int:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT p.keywords, p.countries
                FROM user_preferences p
                JOIN users u ON u.telegram_id = p.telegram_id
                WHERE u.active = TRUE
                """
            )
        feeds: set[tuple[str, str]] = set()
        for r in rows:
            countries = expand_countries(_decode_json_list(r["countries"]))
            for kw in r["keywords"] or []:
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
        if not feed_articles:
            return {"seen": 0, "new": 0}
        seen = 0
        new = 0
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                for art in feed_articles:
                    seen += 1
                    safe_guid = _safe_key(art["article_guid"])
                    safe_norm = _safe_key(art["normalized_url"])
                    existing_id = await conn.fetchval(
                        """
                        SELECT id FROM articles
                        WHERE article_guid = $1 OR normalized_url = $2
                        LIMIT 1
                        """,
                        safe_guid,
                        safe_norm,
                    )
                    if existing_id is not None:
                        article_id = int(existing_id)
                    else:
                        row = await conn.fetchrow(
                            """
                            INSERT INTO articles
                                (article_guid, normalized_url, title, title_key, article_url,
                                 description, publisher_name, publisher_url, published_at, fetched_at)
                            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
                            ON CONFLICT DO NOTHING
                            RETURNING id
                            """,
                            safe_guid,
                            safe_norm,
                            _strip_nul(art["title"]),
                            _strip_nul(art.get("title_key", "")),
                            _strip_nul(art["article_url"]),
                            _strip_nul(art.get("description", "")),
                            _strip_nul(art.get("publisher_name", "")),
                            _strip_nul(art.get("publisher_url", "")),
                            _parse_ts(art.get("published_at")),
                        )
                        if row is not None:
                            article_id = int(row["id"])
                            new += 1
                        else:
                            article_id = int(
                                await conn.fetchval(
                                    "SELECT id FROM articles WHERE article_guid = $1 OR normalized_url = $2 LIMIT 1",
                                    safe_guid,
                                    safe_norm,
                                )
                            )
                    await conn.execute(
                        """
                        INSERT INTO article_tags (article_id, category, country, language)
                        VALUES ($1, $2, $3, $4)
                        ON CONFLICT (article_id, category, country) DO NOTHING
                        """,
                        article_id,
                        category,
                        country,
                        language,
                    )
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
        async with self.pool.acquire() as conn:
            article_id = await conn.fetchval(
                "SELECT id FROM articles WHERE article_guid = $1 OR normalized_url = $2 LIMIT 1",
                article_guid,
                normalized_url,
            )
        return int(article_id), res["new"] == 1

    async def get_unsent_articles_for_user(
        self,
        telegram_id: int,
        categories: list[str],
        countries: list[str],
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        if not categories or not countries:
            return []
        candidate_limit = max(limit, limit * 6)
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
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
                    array_agg(DISTINCT t.category) AS matched_categories
                FROM articles a
                JOIN article_tags t ON t.article_id = a.id
                LEFT JOIN delivery_history d
                    ON d.article_id = a.id AND d.telegram_id = $1
                WHERE d.id IS NULL
                  AND t.category = ANY($2::text[])
                  AND t.country = ANY($3::text[])
                  AND (
                      a.title_key = ''
                      OR NOT EXISTS (
                          SELECT 1
                          FROM delivery_history dh2
                          JOIN articles a2 ON a2.id = dh2.article_id
                          WHERE dh2.telegram_id = $1
                            AND a2.title_key = a.title_key
                      )
                  )
                GROUP BY a.id, a.normalized_url
                ORDER BY COALESCE(a.published_at, a.fetched_at) DESC
                LIMIT $4
                """,
                telegram_id,
                categories,
                countries,
                candidate_limit,
            )
        results: list[dict[str, Any]] = []
        for r in rows:
            cats = list(r["matched_categories"] or [])
            results.append(
                {
                    "id": int(r["id"]),
                    "normalized_url": r["normalized_url"],
                    "title": r["title"],
                    "title_key": r["title_key"],
                    "article_url": r["article_url"],
                    "description": r["description"],
                    "publisher_name": r["publisher_name"],
                    "publisher_url": r["publisher_url"],
                    "published_at": _iso(r["published_at"]),
                    "matched_categories": cats,
                    "matched_category": cats[0] if cats else "",
                }
            )
        return results

    # ------------------------------------------------------------------
    # Atomic claim-before-send
    # ------------------------------------------------------------------

    async def claim_articles(self, telegram_id: int, article_ids: list[int]) -> list[int]:
        if not article_ids:
            return []
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                INSERT INTO delivery_history (telegram_id, article_id, sent_at, delivery_status)
                SELECT $1, unnest($2::bigint[]), NOW(), 'pending'
                ON CONFLICT (telegram_id, article_id) DO NOTHING
                RETURNING article_id
                """,
                telegram_id,
                [int(i) for i in article_ids],
            )
        return [int(r["article_id"]) for r in rows]

    async def mark_delivery_sent(self, telegram_id: int, article_ids: list[int]) -> None:
        if not article_ids:
            return
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE delivery_history
                SET delivery_status = 'sent', sent_at = NOW()
                WHERE telegram_id = $1 AND article_id = ANY($2::bigint[])
                """,
                telegram_id,
                [int(i) for i in article_ids],
            )

    async def release_claim(self, telegram_id: int, article_ids: list[int]) -> None:
        if not article_ids:
            return
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                DELETE FROM delivery_history
                WHERE telegram_id = $1
                  AND delivery_status = 'pending'
                  AND article_id = ANY($2::bigint[])
                """,
                telegram_id,
                [int(i) for i in article_ids],
            )

    async def record_delivery(
        self,
        telegram_id: int,
        article_ids: list[int],
        status: str = "sent",
    ) -> int:
        if not article_ids:
            return 0
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                INSERT INTO delivery_history (telegram_id, article_id, sent_at, delivery_status)
                SELECT $1, unnest($2::bigint[]), NOW(), $3
                ON CONFLICT (telegram_id, article_id) DO NOTHING
                RETURNING article_id
                """,
                telegram_id,
                [int(i) for i in article_ids],
                status,
            )
        return len(rows)

    # ------------------------------------------------------------------
    # Feed state & app state
    # ------------------------------------------------------------------

    async def get_feed_state(self, feed_key: str) -> dict[str, Any] | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM feed_state WHERE feed_key = $1", feed_key)
        if row is None:
            return None
        d = dict(row)
        d["last_fetched_at"] = _iso(d.get("last_fetched_at"))
        return d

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
        async with self.pool.acquire() as conn:
            failures = await conn.fetchval(
                """
                INSERT INTO feed_state
                    (feed_key, etag, last_modified, last_fetched_at, last_status, consecutive_failures, last_error)
                VALUES ($1, $2, $3, NOW(), $4, $5, $6)
                ON CONFLICT (feed_key) DO UPDATE SET
                    etag = COALESCE(EXCLUDED.etag, feed_state.etag),
                    last_modified = COALESCE(EXCLUDED.last_modified, feed_state.last_modified),
                    last_fetched_at = NOW(),
                    last_status = EXCLUDED.last_status,
                    consecutive_failures = CASE
                        WHEN $7 THEN feed_state.consecutive_failures + 1
                        ELSE 0
                    END,
                    last_error = EXCLUDED.last_error
                RETURNING consecutive_failures
                """,
                feed_key,
                etag,
                last_modified,
                status,
                1 if failed else 0,
                error,
                failed,
            )
        return int(failures or 0)

    async def get_stale_feed_pairs(
        self,
        pairs: list[tuple[str, str]],
        stale_minutes: int = 30,
    ) -> list[tuple[str, str]]:
        if not pairs:
            return []
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=stale_minutes)
        keys = [make_feed_key(t, c) for t, c in pairs]
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT feed_key, last_fetched_at FROM feed_state WHERE feed_key = ANY($1::text[])",
                keys,
            )
        fetched_map = {str(r["feed_key"]): r["last_fetched_at"] for r in rows}
        stale: list[tuple[str, str]] = []
        for topic, country in pairs:
            key = make_feed_key(topic, country)
            last = fetched_map.get(key)
            if last is None or last < cutoff:
                stale.append((topic, country))
        return stale

    async def prune_feed_state(
        self,
        active_feed_keys: set[str],
        retention_days: int = RETENTION_DAYS,
    ) -> int:
        cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
        async with self.pool.acquire() as conn:
            if active_feed_keys:
                res = await conn.execute(
                    """
                    DELETE FROM feed_state
                    WHERE NOT (feed_key = ANY($1::text[]))
                      AND (last_fetched_at IS NULL OR last_fetched_at < $2)
                    """,
                    list(active_feed_keys),
                    cutoff,
                )
            else:
                res = await conn.execute(
                    "DELETE FROM feed_state WHERE last_fetched_at IS NULL OR last_fetched_at < $1",
                    cutoff,
                )
        try:
            return int(res.split()[-1])
        except (ValueError, IndexError):
            return 0

    async def set_app_state(self, key: str, value: dict[str, Any]) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO app_state (key, value, updated_at)
                VALUES ($1, $2::jsonb, NOW())
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
                """,
                key,
                json.dumps(value),
            )

    async def get_app_state(self, key: str) -> dict[str, Any] | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT value, updated_at FROM app_state WHERE key = $1",
                key,
            )
        if row is None:
            return None
        val = row["value"]
        if isinstance(val, str):
            val = json.loads(val)
        return {"value": val, "updated_at": _iso(row["updated_at"])}

    # ------------------------------------------------------------------
    # Stats & maintenance
    # ------------------------------------------------------------------

    async def get_stats(self) -> dict[str, Any]:
        async with self.pool.acquire() as conn:
            total_users = int(await conn.fetchval("SELECT COUNT(*) FROM users"))
            active_users = int(await conn.fetchval("SELECT COUNT(*) FROM users WHERE active = TRUE"))
            paused_users = int(
                await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM user_preferences p
                    JOIN users u ON u.telegram_id = p.telegram_id
                    WHERE u.active = TRUE AND p.delivery_enabled = FALSE
                    """
                )
            )
            freq_rows = await conn.fetch(
                """
                SELECT p.delivery_frequency, COUNT(*) AS cnt
                FROM user_preferences p
                JOIN users u ON u.telegram_id = p.telegram_id
                WHERE u.active = TRUE
                GROUP BY p.delivery_frequency
                """
            )
            articles = int(await conn.fetchval("SELECT COUNT(*) FROM articles"))
            article_tags = int(await conn.fetchval("SELECT COUNT(*) FROM article_tags"))
            delivery_history = int(await conn.fetchval("SELECT COUNT(*) FROM delivery_history"))
            db_size_bytes = int(await conn.fetchval("SELECT pg_database_size(current_database())"))
            feeds_tracked = int(await conn.fetchval("SELECT COUNT(*) FROM feed_state"))
            feeds_failing = int(
                await conn.fetchval("SELECT COUNT(*) FROM feed_state WHERE consecutive_failures > 0")
            )
        return {
            "total_users": total_users,
            "active_users": active_users,
            "paused_users": paused_users,
            "users_per_frequency": {str(r["delivery_frequency"]): int(r["cnt"]) for r in freq_rows},
            "articles": articles,
            "article_tags": article_tags,
            "delivery_history": delivery_history,
            "db_size_bytes": db_size_bytes,
            "feeds_tracked": feeds_tracked,
            "feeds_failing": feeds_failing,
            "last_collector_run": await self.get_app_state("last_collector_run"),
            "last_distributor_run": await self.get_app_state("last_distributor_run"),
        }

    async def cleanup_old_data(self, retention_days: int = RETENTION_DAYS) -> tuple[int, int]:
        cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)
        async with self.pool.acquire() as conn:
            res_a = await conn.execute(
                "DELETE FROM articles WHERE COALESCE(published_at, fetched_at) < $1",
                cutoff,
            )
            res_h = await conn.execute(
                "DELETE FROM delivery_history WHERE sent_at < $1",
                cutoff,
            )
        try:
            del_a = int(res_a.split()[-1])
        except (ValueError, IndexError):
            del_a = 0
        try:
            del_h = int(res_h.split()[-1])
        except (ValueError, IndexError):
            del_h = 0
        return del_a, del_h

    async def checkpoint_and_vacuum(self) -> str:
        return "managed-by-postgres"
