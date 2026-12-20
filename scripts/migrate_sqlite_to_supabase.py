"""One-off idempotent migration: copy users & user_preferences from SQLite to Postgres.

Usage:
    set DATABASE_URL=postgresql://...
    python scripts/migrate_sqlite_to_supabase.py data/newsbot.db
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import asyncpg


def _parse_ts(raw: str | None) -> datetime | None:
    if not raw:
        return None
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


async def migrate(sqlite_path: str, database_url: str) -> None:
    if not Path(sqlite_path).exists():
        raise FileNotFoundError(f"SQLite file not found: {sqlite_path}")

    sconn = sqlite3.connect(sqlite_path)
    sconn.row_factory = sqlite3.Row
    try:
        users = sconn.execute("SELECT * FROM users").fetchall()
        prefs = sconn.execute("SELECT * FROM user_preferences").fetchall()
    finally:
        sconn.close()

    pconn = await asyncpg.connect(dsn=database_url, statement_cache_size=0)
    try:
        async with pconn.transaction():
            for u in users:
                await pconn.execute(
                    """
                    INSERT INTO users
                        (telegram_id, username, first_name, language, timezone, active, created_at, updated_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT (telegram_id) DO UPDATE SET
                        username = EXCLUDED.username,
                        first_name = EXCLUDED.first_name,
                        language = EXCLUDED.language,
                        timezone = EXCLUDED.timezone,
                        active = EXCLUDED.active,
                        updated_at = EXCLUDED.updated_at
                    """,
                    int(u["telegram_id"]),
                    u["username"],
                    u["first_name"],
                    u["language"] or "en",
                    u["timezone"] or "Asia/Kolkata",
                    bool(u["active"]),
                    _parse_ts(u["created_at"]) or datetime.now(timezone.utc),
                    _parse_ts(u["updated_at"]) or datetime.now(timezone.utc),
                )

            for p in prefs:
                cats = json.loads(p["categories"] or "[]")
                countries = json.loads(p["countries"] or "[]")
                langs = json.loads(p["languages"] or '["en"]')
                keys = set(p.keys())
                keywords = json.loads(p["keywords"] or "[]") if "keywords" in keys else []
                apd = int(p["articles_per_digest"] or 5) if "articles_per_digest" in keys else 5
                qs = p["quiet_start"] if "quiet_start" in keys else None
                qe = p["quiet_end"] if "quiet_end" in keys else None

                await pconn.execute(
                    """
                    INSERT INTO user_preferences
                        (telegram_id, categories, countries, languages, keywords,
                         delivery_frequency, delivery_enabled, articles_per_digest,
                         quiet_start, quiet_end, last_delivery_at, created_at, updated_at)
                    VALUES ($1, $2::jsonb, $3::jsonb, $4::jsonb, $5::text[],
                            $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (telegram_id) DO UPDATE SET
                        categories = EXCLUDED.categories,
                        countries = EXCLUDED.countries,
                        languages = EXCLUDED.languages,
                        keywords = EXCLUDED.keywords,
                        delivery_frequency = EXCLUDED.delivery_frequency,
                        delivery_enabled = EXCLUDED.delivery_enabled,
                        articles_per_digest = EXCLUDED.articles_per_digest,
                        quiet_start = EXCLUDED.quiet_start,
                        quiet_end = EXCLUDED.quiet_end,
                        last_delivery_at = EXCLUDED.last_delivery_at,
                        updated_at = EXCLUDED.updated_at
                    """,
                    int(p["telegram_id"]),
                    json.dumps(cats),
                    json.dumps(countries),
                    json.dumps(langs),
                    keywords,
                    p["delivery_frequency"] or "morning_0800",
                    bool(p["delivery_enabled"]),
                    apd,
                    qs,
                    qe,
                    _parse_ts(p["last_delivery_at"]),
                    _parse_ts(p["created_at"]) or datetime.now(timezone.utc),
                    _parse_ts(p["updated_at"]) or datetime.now(timezone.utc),
                )
    finally:
        await pconn.close()

    print(f"Migrated {len(users)} users and {len(prefs)} preference rows.")


def main() -> None:
    sqlite_path = sys.argv[1] if len(sys.argv) > 1 else "data/newsbot.db"
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not database_url:
        raise SystemExit("ERROR: DATABASE_URL environment variable is required.")
    asyncio.run(migrate(sqlite_path, database_url))


if __name__ == "__main__":
    main()
