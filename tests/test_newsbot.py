"""Unit and integration tests for the personalized Telegram news bot."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import pytest_asyncio

from newsbot.collector import clean_description, normalize_url
from newsbot.config import RETENTION_DAYS, WORLDWIDE_EXPANSION
from newsbot.db import Database
from newsbot.distributor import format_digest_html, is_delivery_due
from newsbot.feeds import build_rss_url, build_unique_pairs, expand_countries
from newsbot.maintenance import run_maintenance
from newsbot.supabase_db import SupabaseDatabase, create_database


@pytest_asyncio.fixture
async def db(tmp_path: Path):
    """Provide a temporary SQLite database initialized with schema."""
    database = Database(str(tmp_path / "test_newsbot.db"))
    await database.connect()
    try:
        yield database
    finally:
        await database.close()


def test_url_builder_format() -> None:
    url = build_rss_url("Finance", "India")
    assert url == (
        "https://news.google.com/rss/search"
        "?q=finance+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en"
    )

    with pytest.raises(ValueError):
        build_rss_url("NonExistent", "India")
    with pytest.raises(ValueError):
        build_rss_url("Technology", "Worldwide")


def test_url_normalization() -> None:
    raw = "HTTPS://Example.COM/News/Story/?utm_source=rss&id=42&utm_medium=email#section-1"
    assert normalize_url(raw) == "https://example.com/News/Story?id=42"

    trailing = "https://EXAMPLE.com/article///"
    assert normalize_url(trailing) == "https://example.com/article"


def test_unique_pair_builder_and_worldwide_expansion() -> None:
    expanded = expand_countries(["Worldwide", "India", "Germany"])
    assert expanded == list(WORLDWIDE_EXPANSION) + ["Germany"]

    subscribers = [
        {
            "active": True,
            "delivery_enabled": True,
            "categories": ["Technology", "Finance"],
            "countries": ["Worldwide"],
        },
        {
            "active": True,
            "delivery_enabled": True,
            "categories": ["Technology"],
            "countries": ["India", "Germany"],
        },
        {
            "active": False,
            "delivery_enabled": True,
            "categories": ["Space"],
            "countries": ["Japan"],
        },
        {
            "active": True,
            "delivery_enabled": False,
            "categories": ["Sports"],
            "countries": ["France"],
        },
    ]

    pairs = build_unique_pairs(subscribers)
    expected = {
        ("Technology", "United States"),
        ("Technology", "United Kingdom"),
        ("Technology", "India"),
        ("Technology", "Australia"),
        ("Technology", "Germany"),
        ("Finance", "United States"),
        ("Finance", "United Kingdom"),
        ("Finance", "India"),
        ("Finance", "Australia"),
    }
    assert pairs == expected


def test_clean_description_truncates_and_strips_html() -> None:
    raw = "<p>Hello <b>world</b> &amp; friends!</p> " + ("x" * 400)
    cleaned = clean_description(raw, max_length=300)
    assert "<" not in cleaned
    assert "&amp;" not in cleaned
    assert cleaned.startswith("Hello world & friends!")
    assert len(cleaned) <= 300
    assert cleaned.endswith("…")


def test_is_delivery_due_digest_timezone() -> None:
    user = {
        "active": True,
        "delivery_enabled": True,
        "categories": ["Technology"],
        "countries": ["India"],
        "delivery_frequency": "morning_0800",
        "timezone": "Asia/Kolkata",
        "last_delivery_at": None,
    }
    # 02:00 UTC == 07:30 IST -> not due yet
    assert not is_delivery_due(user, datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc))
    # 02:45 UTC == 08:15 IST -> due
    assert is_delivery_due(user, datetime(2026, 12, 20, 2, 45, tzinfo=timezone.utc))
    # Delivered at 02:35 UTC == 08:05 IST -> not due again today
    user["last_delivery_at"] = datetime(2026, 12, 20, 2, 35, tzinfo=timezone.utc).isoformat()
    assert not is_delivery_due(user, datetime(2026, 12, 20, 3, 0, tzinfo=timezone.utc))


def test_format_digest_html_escapes_and_limits() -> None:
    articles = [
        {
            "matched_category": "Tech & <AI>",
            "title": "A < B & C",
            "article_url": "https://example.com/a?x=1&y=2",
            "publisher_name": "News <Co>",
            "description": "Summary & details " * 60,
        }
        for _ in range(5)
    ]
    msg = format_digest_html(articles, heading="Digest")
    assert "Tech &amp; &lt;AI&gt;" in msg
    assert "A &lt; B &amp; C" in msg
    assert "Open article" in msg
    assert len(msg) <= 4096


@pytest.mark.asyncio
async def test_delivery_matching_and_dedupe_tags(db: Database) -> None:
    await db.upsert_user(101, "alice", "Alice")
    await db.update_categories(101, ["Technology"])
    await db.update_countries(101, ["Worldwide"])

    now = datetime.now(timezone.utc)
    older = (now - timedelta(hours=2)).isoformat()
    newer = (now - timedelta(hours=1)).isoformat()

    # Same article seen in two feeds -> ONE article row, TWO tags
    id1, is_new1 = await db.save_article_with_tag(
        article_guid="guid-1",
        normalized_url="https://example.com/1",
        title="Article 1",
        article_url="https://example.com/1",
        description="Desc 1",
        publisher_name="Pub",
        publisher_url="https://pub.example",
        published_at=older,
        category="Technology",
        country="India",
        language="en",
    )
    id1_dup, is_new1_dup = await db.save_article_with_tag(
        article_guid="guid-1-alt",
        normalized_url="https://example.com/1",
        title="Article 1",
        article_url="https://example.com/1",
        description="Desc 1",
        publisher_name="Pub",
        publisher_url="https://pub.example",
        published_at=older,
        category="Finance",
        country="United States",
        language="en",
    )
    assert is_new1 is True
    assert is_new1_dup is False
    assert id1 == id1_dup

    # Matching newer article
    id2, _ = await db.save_article_with_tag(
        article_guid="guid-2",
        normalized_url="https://example.com/2",
        title="Article 2",
        article_url="https://example.com/2",
        description="Desc 2",
        publisher_name="Pub",
        publisher_url="https://pub.example",
        published_at=newer,
        category="Technology",
        country="United States",
        language="en",
    )

    # Non-matching country (Germany) and non-matching category (Sports)
    await db.save_article_with_tag(
        article_guid="guid-3",
        normalized_url="https://example.com/3",
        title="Article 3",
        article_url="https://example.com/3",
        description="Desc 3",
        publisher_name="Pub",
        publisher_url="https://pub.example",
        published_at=newer,
        category="Technology",
        country="Germany",
        language="en",
    )
    await db.save_article_with_tag(
        article_guid="guid-4",
        normalized_url="https://example.com/4",
        title="Article 4",
        article_url="https://example.com/4",
        description="Desc 4",
        publisher_name="Pub",
        publisher_url="https://pub.example",
        published_at=newer,
        category="Sports",
        country="India",
        language="en",
    )

    results = await db.get_unsent_articles_for_user(
        telegram_id=101,
        categories=["Technology"],
        countries=expand_countries(["Worldwide"]),
        limit=5,
    )
    assert [r["id"] for r in results] == [id2, id1]

    # Mark sent and verify they are no longer returned
    inserted = await db.record_delivery(101, [id2, id1])
    assert inserted == 2
    results_after = await db.get_unsent_articles_for_user(
        telegram_id=101,
        categories=["Technology"],
        countries=expand_countries(["Worldwide"]),
        limit=5,
    )
    assert results_after == []


@pytest.mark.asyncio
async def test_duplicate_delivery_constraint(db: Database) -> None:
    await db.upsert_user(202, "bob", "Bob")
    article_id, _ = await db.save_article_with_tag(
        article_guid="guid-dup",
        normalized_url="https://example.com/dup",
        title="Dup Test",
        article_url="https://example.com/dup",
        description="",
        publisher_name="",
        publisher_url="",
        published_at=datetime.now(timezone.utc).isoformat(),
        category="Technology",
        country="India",
        language="en",
    )

    assert await db.record_delivery(202, [article_id]) == 1
    # Second insert for same (telegram_id, article_id) is ignored by UNIQUE constraint
    assert await db.record_delivery(202, [article_id]) == 0

    cur = await db.conn.execute(
        "SELECT COUNT(*) FROM delivery_history WHERE telegram_id = ? AND article_id = ?",
        (202, article_id),
    )
    assert (await cur.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_seven_day_cleanup_and_cascade(db: Database) -> None:
    await db.upsert_user(303, "carol", "Carol")
    now = datetime.now(timezone.utc)
    old_ts = (now - timedelta(days=RETENTION_DAYS + 1)).isoformat()
    fresh_ts = (now - timedelta(days=1)).isoformat()

    old_id, _ = await db.save_article_with_tag(
        article_guid="guid-old",
        normalized_url="https://example.com/old",
        title="Old Article",
        article_url="https://example.com/old",
        description="",
        publisher_name="",
        publisher_url="",
        published_at=old_ts,
        category="Technology",
        country="India",
        language="en",
    )
    fresh_id, _ = await db.save_article_with_tag(
        article_guid="guid-fresh",
        normalized_url="https://example.com/fresh",
        title="Fresh Article",
        article_url="https://example.com/fresh",
        description="",
        publisher_name="",
        publisher_url="",
        published_at=fresh_ts,
        category="Technology",
        country="India",
        language="en",
    )

    await db.record_delivery(303, [old_id, fresh_id])
    # Force old delivery_history row timestamp to be older than retention limit
    await db.conn.execute(
        "UPDATE delivery_history SET sent_at = ? WHERE article_id = ?",
        (old_ts, old_id),
    )
    await db.conn.commit()

    result = await run_maintenance(db, retention_days=RETENTION_DAYS)
    assert result["deleted_articles"] == 1
    assert result["integrity_check"] == "ok"

    # Old article and its cascaded tags + delivery history are gone
    cur = await db.conn.execute("SELECT id FROM articles")
    remaining_articles = [r[0] for r in await cur.fetchall()]
    assert remaining_articles == [fresh_id]

    cur = await db.conn.execute("SELECT article_id FROM article_tags")
    remaining_tags = [r[0] for r in await cur.fetchall()]
    assert remaining_tags == [fresh_id]

    cur = await db.conn.execute("SELECT article_id FROM delivery_history")
    remaining_history = [r[0] for r in await cur.fetchall()]
    assert remaining_history == [fresh_id]


def test_create_database_fallback() -> None:
    local_db = create_database("data/test.db", supabase_url="", supabase_key="")
    assert isinstance(local_db, Database)

    supa_db = create_database(
        "data/test.db",
        supabase_url="https://example.supabase.co",
        supabase_key="service-role-key",
    )
    assert isinstance(supa_db, SupabaseDatabase)
