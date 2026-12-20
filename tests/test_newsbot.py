"""Unit and integration tests for the upgraded personalized Telegram news bot."""

from __future__ import annotations

import asyncio
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

from newsbot.alerts import AlertManager
from newsbot.collector import (
    _fetch_pair_list,
    clean_description,
    compute_title_key,
    fetch_pairs,
    normalize_url,
    safe_unique_key,
    strip_nul,
    strip_publisher_suffix,
)
from newsbot.config import FIRST_FETCH_CAP, LATEST_MAX_PAGES, RETENTION_DAYS, WORLDWIDE_EXPANSION
from newsbot.db import Database
from newsbot.distributor import (
    RateLimiter,
    deliver_to_user,
    format_compact_pages,
    format_description_for_display,
    format_digest_html,
    is_delivery_due,
    is_in_quiet_hours,
    pick_diverse,
    strip_html_keep_urls,
)
from newsbot.feeds import (
    build_rss_url,
    build_unique_pairs,
    expand_countries,
    keyword_topic,
    make_feed_key,
    sanitize_keyword,
)
from newsbot.handlers import send_latest_page, validate_timezone
from newsbot.maintenance import run_maintenance
from newsbot.pg_db import PostgresDatabase
from newsbot.supabase_db import SupabaseDatabase, create_database


@pytest_asyncio.fixture
async def db(tmp_path: Path):
    database = Database(str(tmp_path / "test_newsbot.db"))
    await database.connect()
    try:
        yield database
    finally:
        await database.close()


@pytest_asyncio.fixture(scope="session")
async def pg_db():
    test_url = os.getenv("TEST_DATABASE_URL", "").strip()
    if not test_url:
        pytest.skip("TEST_DATABASE_URL is not set")
    schema = f"newsbot_test_{uuid.uuid4().hex[:12]}"
    database = PostgresDatabase(test_url, min_size=1, max_size=3, schema=schema)
    await database.connect()
    try:
        yield database
    finally:
        async with database.pool.acquire() as conn:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await database.close()


# ------------------------------------------------------------------
# Pure-function tests (no DB required)
# ------------------------------------------------------------------


def test_url_builder_categories_and_keywords() -> None:
    url = build_rss_url("Finance", "India")
    assert url == (
        "https://news.google.com/rss/search"
        "?q=finance+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en"
    )
    kw_url = build_rss_url(keyword_topic("nvidia blackwell"), "United States")
    assert "q=nvidia+blackwell+when:1d&hl=en-US&gl=US&ceid=US:en" in kw_url

    with pytest.raises(ValueError):
        build_rss_url("NonExistent", "India")
    with pytest.raises(ValueError):
        build_rss_url("Technology", "Worldwide")


def test_url_normalization() -> None:
    raw = "HTTPS://Example.COM/News/Story/?utm_source=rss&id=42&utm_medium=email#section-1"
    assert normalize_url(raw) == "https://example.com/News/Story?id=42"
    assert normalize_url("https://EXAMPLE.com/article///") == "https://example.com/article"


def test_keyword_sanitization() -> None:
    assert sanitize_keyword("  Nvidia  Blackwell ") == "nvidia blackwell"
    assert sanitize_keyword("ISRO-2026") == "isro-2026"
    assert sanitize_keyword("தமிழ்") == "தமிழ்"
    assert sanitize_keyword("a") is None
    assert sanitize_keyword("x" * 41) is None
    assert sanitize_keyword("apple OR samsung") is None
    assert sanitize_keyword("ai AND chips") is None
    assert sanitize_keyword("site:example.com ai") is None
    assert sanitize_keyword('"exact phrase"') is None
    assert sanitize_keyword("(test)") is None
    assert sanitize_keyword("---") is None


def test_unique_pair_builder_with_keywords_and_worldwide() -> None:
    expanded = expand_countries(["Worldwide", "India", "Germany"])
    assert expanded == list(WORLDWIDE_EXPANSION) + ["Germany"]

    subscribers = [
        {
            "active": True,
            "delivery_enabled": True,
            "categories": ["Technology"],
            "keywords": ["nvidia"],
            "countries": ["Worldwide"],
        },
        {
            "active": False,
            "delivery_enabled": True,
            "categories": ["Space"],
            "keywords": ["spacex"],
            "countries": ["Japan"],
        },
    ]
    pairs = build_unique_pairs(subscribers)
    assert ("Technology", "United States") in pairs
    assert ("kw:nvidia", "India") in pairs
    assert ("kw:nvidia", "Australia") in pairs
    assert ("kw:spacex", "Japan") not in pairs
    assert len(pairs) == 8  # 2 topics * 4 Worldwide countries


def test_title_key_and_suffix_stripping() -> None:
    cleaned, pub = strip_publisher_suffix("OpenAI launches new model - Reuters", "Reuters")
    assert cleaned == "OpenAI launches new model"
    assert pub == "Reuters"

    cleaned2, pub2 = strip_publisher_suffix("Markets hit record high - Financial Times", "")
    assert cleaned2 == "Markets hit record high"
    assert pub2 == "Financial Times"

    assert (
        compute_title_key("OpenAI Launches: New Model! - Reuters", "Reuters")
        == compute_title_key("openai launches new model - Bloomberg", "")
    )


def test_clean_and_duplicate_descriptions() -> None:
    raw = "<p>Hello <b>world</b> &amp; friends!</p> " + ("x" * 400)
    cleaned = clean_description(raw, max_length=300)
    assert "<" not in cleaned
    assert len(cleaned) <= 300

    assert format_description_for_display("Big news today - Reuters", "Big news today", "Reuters") == ""
    assert format_description_for_display("Big news today Reuters", "Big news today", "Reuters") == ""
    short = format_description_for_display("A" * 200, "Different headline", "Pub")
    assert len(short) == 150
    assert short.endswith("…")


def test_is_delivery_due_window_and_quiet_hours() -> None:
    user = {
        "active": True,
        "delivery_enabled": True,
        "categories": ["Technology"],
        "keywords": [],
        "countries": ["India"],
        "delivery_frequency": "morning_0800",
        "timezone": "Asia/Kolkata",
        "last_delivery_at": None,
        "quiet_start": None,
        "quiet_end": None,
    }
    # 07:30 IST -> too early
    assert not is_delivery_due(user, datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc))
    # 08:15 IST -> due
    assert is_delivery_due(user, datetime(2026, 12, 20, 2, 45, tzinfo=timezone.utc))
    # 11:15 IST -> past 3-hour window -> skipped
    assert not is_delivery_due(user, datetime(2026, 12, 20, 5, 45, tzinfo=timezone.utc))

    # Quiet hours wrap past midnight (22 -> 7)
    assert is_in_quiet_hours(22, 22, 7) is True
    assert is_in_quiet_hours(23, 22, 7) is True
    assert is_in_quiet_hours(0, 22, 7) is True
    assert is_in_quiet_hours(6, 22, 7) is True
    assert is_in_quiet_hours(7, 22, 7) is False
    assert is_in_quiet_hours(14, 22, 7) is False

    # Quiet hours apply to interval frequencies only
    interval_user = dict(
        user,
        delivery_frequency="every_30m",
        quiet_start=22,
        quiet_end=7,
    )
    # 23:00 IST == 17:30 UTC -> suppressed
    assert not is_delivery_due(interval_user, datetime(2026, 12, 20, 17, 30, tzinfo=timezone.utc))
    # 08:00 IST == 02:30 UTC -> allowed
    assert is_delivery_due(interval_user, datetime(2026, 12, 20, 2, 30, tzinfo=timezone.utc))


def test_pick_diverse_round_robin_and_caps() -> None:
    candidates = [
        {"id": 1, "title_key": "story a", "publisher_name": "Pub1", "matched_categories": ["Tech"]},
        {"id": 2, "title_key": "story a", "publisher_name": "Pub2", "matched_categories": ["Tech"]},  # dup title_key
        {"id": 3, "title_key": "story b", "publisher_name": "Pub1", "matched_categories": ["Tech"]},
        {"id": 4, "title_key": "story c", "publisher_name": "Pub1", "matched_categories": ["Tech"]},  # 3rd from Pub1
        {"id": 5, "title_key": "story d", "publisher_name": "Pub2", "matched_categories": ["Finance"]},
        {"id": 6, "title_key": "story e", "publisher_name": "Pub3", "matched_categories": ["Finance"]},
    ]
    picked = pick_diverse(candidates, ["Tech", "Finance"], limit=4, per_publisher=2)
    assert [p["id"] for p in picked] == [1, 5, 3, 6]


def test_truncation_never_breaks_html_and_splits_pages() -> None:
    articles = [
        {
            "matched_category": "Technology",
            "title": f"Article {i} <important> & update",
            "article_url": f"https://example.com/{i}",
            "publisher_name": "NewsCo",
            "description": "Details " * 80,
        }
        for i in range(15)
    ]
    msg = format_digest_html(articles, heading="Digest", max_len=600)
    assert len(msg) <= 600
    assert msg.count("<b>") == msg.count("</b>")
    assert msg.count("<a ") == msg.count("</a>")

    pages = format_compact_pages(articles, heading="Latest", max_len=500)
    assert len(pages) > 1
    for p in pages:
        assert len(p) <= 500
        assert p.count("<b>") == p.count("</b>")

    plain = strip_html_keep_urls('<b>Hello</b> <a href="https://a.example">Open</a>')
    assert "Hello" in plain and "https://a.example" in plain and "<" not in plain


def test_safe_unique_key_and_strip_nul() -> None:
    short = "https://example.com/short"
    assert safe_unique_key(short) == short

    long_guid = "https://news.google.com/rss/articles/" + ("A" * 3000)
    hashed = safe_unique_key(long_guid)
    assert hashed.startswith("sha256:")
    assert len(hashed) == 71  # Well under Postgres 2704-byte btree limit
    assert hashed == safe_unique_key(long_guid)  # Deterministic

    assert strip_nul("hello\x00world") == "helloworld"


def test_latest_ten_items_fit_single_message() -> None:
    # Realistic Google News URLs (~350 chars each)
    articles = [
        {
            "matched_category": "Artificial Intelligence",
            "title": f"Major AI breakthrough announced by research lab number {i}",
            "article_url": "https://news.google.com/rss/articles/" + ("x" * 240) + f"{i}",
            "publisher_name": "TechCrunch",
        }
        for i in range(10)
    ]
    pages = format_compact_pages(articles, heading="Latest News (Page 1)")
    assert len(pages) == 1
    assert len(pages[0]) <= 4096
    assert pages[0].count("<a ") == 10


def test_timezone_validator() -> None:
    assert validate_timezone("Asia/Kolkata") == "Asia/Kolkata"
    assert validate_timezone("UTC") == "UTC"
    assert validate_timezone("Invalid/Zone_XYZ") is None
    assert validate_timezone("") is None


def test_rate_limiter_prune_and_alert_debounce() -> None:
    rl = RateLimiter(prune_age=60.0)
    rl._last_per_chat = {1: 100.0, 2: 200.0}
    assert rl.prune(now=170.0) == 1
    assert 1 not in rl._last_per_chat and 2 in rl._last_per_chat

    am = AlertManager(bot=None, admin_ids=[123], debounce_seconds=3600)
    assert am.should_send("k", now=100.0) is True
    assert am.should_send("k", now=200.0) is False
    assert am.should_send("k", now=3800.0) is True


def test_create_database_priority() -> None:
    assert isinstance(create_database("data/t.db"), Database)
    assert isinstance(
        create_database("data/t.db", supabase_url="https://x.supabase.co", supabase_key="k"),
        SupabaseDatabase,
    )
    assert isinstance(
        create_database("data/t.db", database_url="postgresql://user:pass@host/db"),
        PostgresDatabase,
    )


# ------------------------------------------------------------------
# Async SQLite tests
# ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_claim_before_send_concurrent_race(db: Database) -> None:
    await db.upsert_user(101, "alice", "Alice")
    aid, _ = await db.save_article_with_tag(
        article_guid="g1",
        normalized_url="https://example.com/1",
        title="Headline 1",
        title_key="headline 1",
        article_url="https://example.com/1",
        description="",
        publisher_name="Pub",
        publisher_url="",
        published_at=datetime.now(timezone.utc).isoformat(),
        category="Technology",
        country="India",
        language="en",
    )

    c1, c2 = await asyncio.gather(
        db.claim_articles(101, [aid]),
        db.claim_articles(101, [aid]),
    )
    assert sorted([len(c1), len(c2)]) == [0, 1]


@pytest.mark.asyncio
async def test_stale_user_recheck_skips_paused_user(db: Database) -> None:
    await db.upsert_user(102, "bob", "Bob")
    await db.update_categories(102, ["Technology"])
    await db.update_countries(102, ["India"])
    await db.save_article_with_tag(
        article_guid="g-stale",
        normalized_url="https://example.com/stale",
        title="Fresh Story",
        title_key="fresh story",
        article_url="https://example.com/stale",
        description="",
        publisher_name="Pub",
        publisher_url="",
        published_at=datetime.now(timezone.utc).isoformat(),
        category="Technology",
        country="India",
        language="en",
    )

    snapshot = await db.get_user_with_preferences(102)
    # Pause user after snapshot
    await db.set_delivery_enabled(102, False)

    bot = MagicMock()
    bot.send_message = AsyncMock()
    sent = await deliver_to_user(bot, db, RateLimiter(0, 0), snapshot)
    assert sent == 0
    bot.send_message.assert_not_called()


@pytest.mark.asyncio
async def test_latest_paging_cap_empty_and_double_tap(db: Database) -> None:
    await db.upsert_user(103, "carol", "Carol")
    await db.update_categories(103, ["Technology"])
    await db.update_countries(103, ["India"])

    now = datetime.now(timezone.utc)
    batch = [
        {
            "article_guid": f"guid-{i}",
            "normalized_url": f"https://example.com/item-{i}",
            "title": f"Unique Headline {i}",
            "title_key": f"unique headline {i}",
            "article_url": f"https://example.com/item-{i}",
            "description": "",
            "publisher_name": f"Pub{i}",
            "publisher_url": "",
            "published_at": (now - timedelta(minutes=i)).isoformat(),
        }
        for i in range(15)
    ]
    res = await db.save_articles_batch(batch, "Technology", "India", "en")
    assert res == {"seen": 15, "new": 15}

    sent_msgs: list[str] = []

    async def capture_send(text: str, parse_mode: str, markup: object) -> None:
        sent_msgs.append(text)

    # Page 1: 10 articles
    ok1, n1 = await send_latest_page(db=db, user_id=103, send_fn=capture_send, page_number=1)
    assert ok1 is True and n1 == 10

    # Page 2: remaining 5 articles (different from page 1)
    ok2, n2 = await send_latest_page(db=db, user_id=103, send_fn=capture_send, page_number=2)
    assert ok2 is True and n2 == 5

    # Page 3: empty -> caught up
    ok3, n3 = await send_latest_page(db=db, user_id=103, send_fn=capture_send, page_number=3)
    assert ok3 is False and n3 == 0
    assert "caught up" in sent_msgs[-1].lower()

    # Cap check
    ok_cap, _ = await send_latest_page(
        db=db, user_id=103, send_fn=capture_send, page_number=LATEST_MAX_PAGES + 1
    )
    assert ok_cap is False
    assert "session limit" in sent_msgs[-1].lower()


@pytest.mark.asyncio
async def test_feed_state_304_and_throttle_abort(db: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    key = make_feed_key("Technology", "India")
    await db.update_feed_state(key, etag='"abc"', last_modified="Mon, 01 Jan 2026 00:00:00 GMT", status=200)

    # Mock 304 response
    async def mock_get_304(self, url, headers=None):
        assert headers and headers.get("If-None-Match") == '"abc"'
        return httpx.Response(304, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", mock_get_304)
    stats = await _fetch_pair_list(db, [("Technology", "India")])
    assert stats["feeds_not_modified"] == 1
    assert stats["feeds_failed"] == 0

    # Mock 429 throttle abort after 3 consecutive responses
    calls = 0

    async def mock_get_429(self, url, headers=None):
        nonlocal calls
        calls += 1
        return httpx.Response(429, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", mock_get_429)
    monkeypatch.setattr("newsbot.collector.asyncio.sleep", AsyncMock())
    many_pairs = [
        ("Technology", "India"),
        ("Finance", "India"),
        ("Science", "India"),
        ("Space", "India"),
        ("Health", "India"),
    ]
    abort_stats = await _fetch_pair_list(db, many_pairs)
    assert abort_stats["throttle_aborted"] == 1
    assert calls == 3

    # First-fetch cap: 3 were just updated by the 429 test above, add 8 more never-fetched pairs
    extra_pairs = [
        ("Space", "India"),
        ("Health", "India"),
        ("Sports", "India"),
        ("Politics", "India"),
        ("Business", "India"),
        ("Education", "India"),
        ("Environment", "India"),
        ("Startups", "India"),
        ("Cryptocurrency", "India"),
    ]
    stale = await db.get_stale_feed_pairs(many_pairs + extra_pairs)
    assert len(stale) >= FIRST_FETCH_CAP

    # Verify fetch_pairs enforces FIRST_FETCH_CAP
    calls = 0
    monkeypatch.setattr(httpx.AsyncClient, "get", mock_get_304)

    async def mock_get_200_empty(self, url, headers=None):
        nonlocal calls
        calls += 1
        return httpx.Response(200, content=b"<rss></rss>", request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx.AsyncClient, "get", mock_get_200_empty)
    ff_stats = await fetch_pairs(db, stale, cap=FIRST_FETCH_CAP)
    assert ff_stats["feeds_total"] == FIRST_FETCH_CAP
    assert calls == FIRST_FETCH_CAP


@pytest.mark.asyncio
async def test_seven_day_cleanup_and_admin_stats(db: Database) -> None:
    await db.upsert_user(303, "carol", "Carol")
    promoted = await db.promote_existing_user_as_admin()
    assert promoted == 303
    assert await db.is_admin(303, frozenset()) is True

    now = datetime.now(timezone.utc)
    old_ts = (now - timedelta(days=RETENTION_DAYS + 1)).isoformat()
    fresh_ts = (now - timedelta(days=1)).isoformat()

    old_id, _ = await db.save_article_with_tag(
        article_guid="guid-old",
        normalized_url="https://example.com/old",
        title="Old Article",
        title_key="old article",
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
        title_key="fresh article",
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
    await db.conn.execute(
        "UPDATE delivery_history SET sent_at = ? WHERE article_id = ?",
        (old_ts, old_id),
    )
    await db.conn.commit()

    result = await run_maintenance(db, retention_days=RETENTION_DAYS)
    assert result["deleted_articles"] == 1
    assert result["integrity_check"] == "ok"

    stats = await db.get_stats()
    assert stats["total_users"] == 1
    assert stats["articles"] == 1


# ------------------------------------------------------------------
# Optional Postgres integration tests (skipped unless TEST_DATABASE_URL set)
# ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_postgres_claim_and_matching(pg_db: PostgresDatabase) -> None:
    await pg_db.upsert_user(9999999999, "pguser", "PG")
    await pg_db.update_categories(9999999999, ["Technology"])
    await pg_db.update_countries(9999999999, ["India"])

    aid, _ = await pg_db.save_article_with_tag(
        article_guid="pg-g1",
        normalized_url="https://example.com/pg1",
        title="PG Headline",
        title_key="pg headline",
        article_url="https://example.com/pg1",
        description="",
        publisher_name="Pub",
        publisher_url="",
        published_at=datetime.now(timezone.utc).isoformat(),
        category="Technology",
        country="India",
        language="en",
    )
    c1, c2 = await asyncio.gather(
        pg_db.claim_articles(9999999999, [aid]),
        pg_db.claim_articles(9999999999, [aid]),
    )
    assert sorted([len(c1), len(c2)]) == [0, 1]
    await pg_db.mark_delivery_sent(9999999999, [aid])
    assert await pg_db.get_unsent_articles_for_user(9999999999, ["Technology"], ["India"], 5) == []
