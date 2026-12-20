"""Centralized Google News RSS collector with batching, feed_state, 304, and dedupe."""

from __future__ import annotations

import asyncio
import hashlib
import html
import logging
import random
import re
import time
from calendar import timegm
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import httpx

from newsbot.config import (
    BACKOFF_BASE_SECONDS,
    FEED_FAILURE_ALERT_THRESHOLD,
    FETCH_JITTER_MAX,
    FETCH_JITTER_MIN,
    FETCH_TIMEOUT_SECONDS,
    FIRST_FETCH_CAP,
    MAX_DESCRIPTION_LENGTH,
    RETENTION_DAYS,
    RETRY_DELAY_MAX,
    RETRY_DELAY_MIN,
    THROTTLE_ABORT_LIMIT,
    USER_AGENT,
)
from newsbot.feeds import (
    build_rss_url,
    build_unique_pairs,
    get_country_language,
    make_feed_key,
)

logger = logging.getLogger(__name__)

# Shared lock so scheduled collector and on-demand first-fetch never hit Google in parallel.
feed_fetch_lock = asyncio.Lock()

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_TRAILING_PUB_RE = re.compile(r"\s+-\s+([^-]{2,40})$")
_NON_ALNUM_RE = re.compile(r"[^\w]+", re.UNICODE)
_MAX_UNIQUE_KEY_BYTES = 200


def strip_nul(value: str) -> str:
    """Remove NUL bytes that PostgreSQL TEXT columns reject."""
    return value.replace("\x00", "") if value else ""


def safe_unique_key(value: str, max_bytes: int = _MAX_UNIQUE_KEY_BYTES) -> str:
    """Keep short keys readable; SHA-256 hash long values to stay well under Postgres btree limits."""
    cleaned = strip_nul((value or "").strip())
    if not cleaned:
        return ""
    if len(cleaned.encode("utf-8")) <= max_bytes:
        return cleaned
    return "sha256:" + hashlib.sha256(cleaned.encode("utf-8")).hexdigest()

_logged_conditional_headers: bool = False


def normalize_url(url: str) -> str:
    """Normalize an article URL for deduplication."""
    raw = (url or "").strip()
    if not raw:
        return ""
    parts = urlsplit(raw)
    scheme = parts.scheme.lower()
    netloc = parts.netloc.lower()
    path = parts.path.rstrip("/")
    query_items = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.lower().startswith("utm_")
    ]
    query = urlencode(query_items, doseq=True)
    return urlunsplit((scheme, netloc, path, query, ""))


def strip_publisher_suffix(title: str, publisher_name: str = "") -> tuple[str, str]:
    """Strip trailing ' - Publisher' suffix from a Google News headline.

    Returns (cleaned_title, publisher_name_with_fallback).
    """
    cleaned = _WHITESPACE_RE.sub(" ", (title or "")).strip()
    pub = _WHITESPACE_RE.sub(" ", (publisher_name or "")).strip()

    if pub:
        suffix = f" - {pub}"
        if cleaned.lower().endswith(suffix.lower()) and len(cleaned) > len(suffix):
            return cleaned[: -len(suffix)].strip(), pub

    match = _TRAILING_PUB_RE.search(cleaned)
    if match:
        extracted_pub = match.group(1).strip()
        candidate_title = cleaned[: match.start()].strip()
        if candidate_title:
            return candidate_title, pub or extracted_pub

    return cleaned, pub


def compute_title_key(title: str, publisher_name: str = "") -> str:
    """Compute a normalized story key from a headline for same-story dedupe."""
    cleaned_title, _ = strip_publisher_suffix(title, publisher_name)
    lowered = cleaned_title.lower()
    normalized = _NON_ALNUM_RE.sub(" ", lowered).strip()
    return _WHITESPACE_RE.sub(" ", normalized)


def clean_description(raw_html: str, max_length: int = MAX_DESCRIPTION_LENGTH) -> str:
    """Strip HTML tags/entities, collapse whitespace, and truncate safely."""
    if not raw_html:
        return ""
    text = _HTML_TAG_RE.sub(" ", raw_html)
    text = html.unescape(text)
    text = _WHITESPACE_RE.sub(" ", text).strip()
    if len(text) > max_length:
        text = text[: max_length - 1].rstrip() + "…"
    return text


def parse_entry_published_at(entry: Any) -> datetime | None:
    """Extract a timezone-aware UTC datetime from a feedparser entry."""
    parsed = getattr(entry, "published_parsed", None) or getattr(entry, "updated_parsed", None)
    if parsed is None:
        return None
    try:
        ts = timegm(parsed)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, TypeError, ValueError):
        return None


def _extract_article(entry: Any) -> dict[str, Any] | None:
    """Extract, clean, and normalize fields from a single feedparser entry."""
    raw_title = strip_nul(
        _WHITESPACE_RE.sub(" ", html.unescape(getattr(entry, "title", "") or "")).strip()
    )
    link = strip_nul((getattr(entry, "link", "") or "").strip())
    if not raw_title or not link:
        return None

    normalized = normalize_url(link)
    if not normalized:
        return None

    source = getattr(entry, "source", None)
    raw_publisher = strip_nul(
        str(getattr(source, "title", "") or "").strip() if source is not None else ""
    )
    publisher_url = strip_nul(
        str(getattr(source, "href", "") or "").strip() if source is not None else ""
    )

    title, publisher_name = strip_publisher_suffix(raw_title, raw_publisher)
    title_key = compute_title_key(title, publisher_name)

    raw_guid = strip_nul((getattr(entry, "id", None) or getattr(entry, "guid", None) or normalized).strip())
    guid = safe_unique_key(raw_guid)
    normalized_key = safe_unique_key(normalized)
    description = strip_nul(
        clean_description(getattr(entry, "summary", "") or getattr(entry, "description", "") or "")
    )
    published_dt = parse_entry_published_at(entry)
    return {
        "article_guid": guid,
        "normalized_url": normalized_key,
        "title": title,
        "title_key": title_key,
        "article_url": link,
        "description": description,
        "publisher_name": publisher_name,
        "publisher_url": publisher_url,
        "published_dt": published_dt,
        "published_at": published_dt.isoformat() if published_dt else None,
    }


async def _get_with_retry(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
) -> httpx.Response:
    """Perform GET with one retry (2-3s delay) on transient httpx.HTTPError."""
    try:
        return await client.get(url, headers=headers)
    except httpx.HTTPError:
        await asyncio.sleep(random.uniform(RETRY_DELAY_MIN, RETRY_DELAY_MAX))
        return await client.get(url, headers=headers)


async def _fetch_pair_list(
    db: Any,
    pairs: list[tuple[str, str]],
    *,
    alert_manager: Any | None = None,
    label: str = "Collector",
) -> dict[str, int]:
    """Sequentially fetch a list of (topic, country) pairs with feed_state and throttle abort."""
    global _logged_conditional_headers

    stats = {
        "feeds_total": len(pairs),
        "feeds_not_modified": 0,
        "feeds_failed": 0,
        "feeds_skipped": 0,
        "throttle_aborted": 0,
        "articles_new": 0,
        "articles_seen": 0,
        "articles_too_old": 0,
    }
    if not pairs:
        return stats

    cutoff = datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)
    base_headers = {"User-Agent": USER_AGENT}
    consecutive_throttles = 0

    async with httpx.AsyncClient(
        timeout=FETCH_TIMEOUT_SECONDS,
        headers=base_headers,
        follow_redirects=True,
    ) as client:
        for idx, (category, country) in enumerate(pairs):
            if idx > 0:
                await asyncio.sleep(random.uniform(FETCH_JITTER_MIN, FETCH_JITTER_MAX))

            url = build_rss_url(category, country)
            language = get_country_language(country)
            feed_key = make_feed_key(category, country)

            state = await db.get_feed_state(feed_key)
            req_headers: dict[str, str] = {}
            if state:
                if state.get("etag"):
                    req_headers["If-None-Match"] = str(state["etag"])
                if state.get("last_modified"):
                    req_headers["If-Modified-Since"] = str(state["last_modified"])

            try:
                response = await _get_with_retry(client, url, req_headers)
            except httpx.HTTPError as exc:
                consecutive_throttles = 0
                stats["feeds_failed"] += 1
                failures = await db.update_feed_state(
                    feed_key, status=None, failed=True, error=str(exc)[:300]
                )
                logger.warning("%s: HTTP error for %s: %s", label, feed_key, exc)
                if alert_manager and failures >= FEED_FAILURE_ALERT_THRESHOLD:
                    await alert_manager.notify(
                        f"feed_fail:{feed_key}",
                        f"Feed {feed_key} failed {failures} consecutive cycles: {exc}",
                    )
                continue

            if not _logged_conditional_headers and response.status_code == 200:
                _logged_conditional_headers = True
                has_etag = "etag" in response.headers
                has_lm = "last-modified" in response.headers
                logger.info(
                    "%s: Google News RSS conditional headers — ETag=%s Last-Modified=%s",
                    label,
                    has_etag,
                    has_lm,
                )

            etag = response.headers.get("etag")
            last_modified = response.headers.get("last-modified")

            if response.status_code == 304:
                consecutive_throttles = 0
                stats["feeds_not_modified"] += 1
                await db.update_feed_state(
                    feed_key,
                    etag=etag,
                    last_modified=last_modified,
                    status=304,
                    failed=False,
                    error=None,
                )
                continue

            if response.status_code in (429, 503):
                consecutive_throttles += 1
                stats["feeds_skipped"] += 1
                failures = await db.update_feed_state(
                    feed_key,
                    status=response.status_code,
                    failed=True,
                    error=f"HTTP {response.status_code}",
                )
                backoff = BACKOFF_BASE_SECONDS + random.uniform(0.5, 2.0)
                logger.warning(
                    "%s: received %d for %s (%d/%d consecutive), backing off %.1fs",
                    label,
                    response.status_code,
                    feed_key,
                    consecutive_throttles,
                    THROTTLE_ABORT_LIMIT,
                    backoff,
                )
                if alert_manager and failures >= FEED_FAILURE_ALERT_THRESHOLD:
                    await alert_manager.notify(
                        f"feed_fail:{feed_key}",
                        f"Feed {feed_key} throttled/failed {failures} consecutive cycles (HTTP {response.status_code})",
                    )
                if consecutive_throttles >= THROTTLE_ABORT_LIMIT:
                    stats["throttle_aborted"] = 1
                    logger.error(
                        "%s: aborting cycle after %d consecutive 429/503 responses",
                        label,
                        consecutive_throttles,
                    )
                    break
                await asyncio.sleep(backoff)
                continue

            consecutive_throttles = 0

            if response.status_code >= 400:
                stats["feeds_failed"] += 1
                failures = await db.update_feed_state(
                    feed_key,
                    status=response.status_code,
                    failed=True,
                    error=f"HTTP {response.status_code}",
                )
                logger.warning("%s: bad status %d for %s", label, response.status_code, feed_key)
                if alert_manager and failures >= FEED_FAILURE_ALERT_THRESHOLD:
                    await alert_manager.notify(
                        f"feed_fail:{feed_key}",
                        f"Feed {feed_key} failed {failures} consecutive cycles (HTTP {response.status_code})",
                    )
                continue

            try:
                parsed = feedparser.parse(response.content)
            except Exception as exc:  # pragma: no cover - defensive guard
                stats["feeds_failed"] += 1
                await db.update_feed_state(
                    feed_key, status=response.status_code, failed=True, error=str(exc)[:300]
                )
                logger.warning("%s: parse failed for %s: %s", label, feed_key, exc)
                continue

            batch: list[dict[str, Any]] = []
            for entry in getattr(parsed, "entries", []) or []:
                article = _extract_article(entry)
                if article is None:
                    continue
                published_dt = article["published_dt"]
                if published_dt is not None and published_dt < cutoff:
                    stats["articles_too_old"] += 1
                    continue
                batch.append(article)

            try:
                res = await db.save_articles_batch(batch, category, country, language)
                stats["articles_seen"] += res["seen"]
                stats["articles_new"] += res["new"]
                await db.update_feed_state(
                    feed_key,
                    etag=etag,
                    last_modified=last_modified,
                    status=response.status_code,
                    failed=False,
                    error=None,
                )
            except Exception as exc:
                stats["feeds_failed"] += 1
                await db.update_feed_state(
                    feed_key, status=response.status_code, failed=True, error=str(exc)[:300]
                )
                logger.exception("%s: failed to save batch for %s: %s", label, feed_key, exc)
                if alert_manager:
                    await alert_manager.notify(
                        "db_error:collector",
                        f"Collector DB write error for {feed_key}: {exc}",
                    )

    return stats


async def fetch_pairs(
    db: Any,
    pairs: list[tuple[str, str]],
    *,
    alert_manager: Any | None = None,
    cap: int = FIRST_FETCH_CAP,
) -> dict[str, int]:
    """On-demand first-fetch for a capped list of (topic, country) pairs under shared lock."""
    limited = list(dict.fromkeys(pairs))[:cap]
    if not limited:
        return {"feeds_total": 0, "articles_new": 0}
    async with feed_fetch_lock:
        logger.info("First-fetch: fetching %d new/stale pairs", len(limited))
        return await _fetch_pair_list(
            db, limited, alert_manager=alert_manager, label="First-fetch"
        )


async def collect_feeds(db: Any, alert_manager: Any | None = None) -> dict[str, int]:
    """Fetch each unique active (topic, country) RSS feed sequentially and store articles."""
    started = time.monotonic()
    async with feed_fetch_lock:
        try:
            subscribers = await db.get_active_subscribers()
        except Exception as exc:
            logger.exception("Collector: failed to load subscribers: %s", exc)
            if alert_manager:
                await alert_manager.notify("db_error:collector_subs", f"DB error loading subscribers: {exc}")
            return {"feeds_total": 0, "feeds_failed": 0, "articles_new": 0}

        pairs = sorted(build_unique_pairs(subscribers))
        if not pairs:
            logger.info("Collector: no active (topic, country) pairs to fetch")
            stats = {
                "feeds_total": 0,
                "feeds_not_modified": 0,
                "feeds_failed": 0,
                "feeds_skipped": 0,
                "throttle_aborted": 0,
                "articles_new": 0,
                "articles_seen": 0,
                "articles_too_old": 0,
            }
        else:
            logger.info("Collector: starting cycle for %d unique feeds", len(pairs))
            stats = await _fetch_pair_list(
                db, pairs, alert_manager=alert_manager, label="Collector"
            )

        duration_s = round(time.monotonic() - started, 2)
        try:
            await db.set_app_state(
                "last_collector_run",
                {
                    "at": datetime.now(timezone.utc).isoformat(),
                    "duration_s": duration_s,
                    "stats": stats,
                },
            )
        except Exception as exc:
            logger.warning("Collector: could not persist last_collector_run: %s", exc)

        logger.info(
            "Collector: finished in %.2fs — feeds=%d 304=%d failed=%d skipped=%d aborted=%d seen=%d new=%d too_old=%d",
            duration_s,
            stats["feeds_total"],
            stats["feeds_not_modified"],
            stats["feeds_failed"],
            stats["feeds_skipped"],
            stats["throttle_aborted"],
            stats["articles_seen"],
            stats["articles_new"],
            stats["articles_too_old"],
        )
        return stats
