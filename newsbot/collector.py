"""Centralized Google News RSS collector with normalization, dedupe, and tagging."""

from __future__ import annotations

import asyncio
import html
import logging
import random
import re
from calendar import timegm
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import httpx

from newsbot.config import (
    BACKOFF_BASE_SECONDS,
    FETCH_JITTER_MAX,
    FETCH_JITTER_MIN,
    FETCH_TIMEOUT_SECONDS,
    MAX_DESCRIPTION_LENGTH,
    RETENTION_DAYS,
    USER_AGENT,
)
from newsbot.db import Database
from newsbot.feeds import build_rss_url, build_unique_pairs, get_country_language

logger = logging.getLogger(__name__)

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")


def normalize_url(url: str) -> str:
    """Normalize an article URL for deduplication.

    - Lowercases scheme and host
    - Strips fragments (#...)
    - Removes utm_* tracking parameters
    - Strips trailing slashes from the path
    """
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
    """Extract and normalize fields from a single feedparser entry."""
    title = _WHITESPACE_RE.sub(" ", html.unescape(getattr(entry, "title", "") or "")).strip()
    link = (getattr(entry, "link", "") or "").strip()
    if not title or not link:
        return None

    normalized = normalize_url(link)
    if not normalized:
        return None

    guid = (getattr(entry, "id", None) or getattr(entry, "guid", None) or normalized).strip()
    description = clean_description(
        getattr(entry, "summary", "") or getattr(entry, "description", "") or ""
    )

    source = getattr(entry, "source", None)
    publisher_name = ""
    publisher_url = ""
    if source is not None:
        publisher_name = str(getattr(source, "title", "") or "").strip()
        publisher_url = str(getattr(source, "href", "") or "").strip()

    published_dt = parse_entry_published_at(entry)
    return {
        "article_guid": guid,
        "normalized_url": normalized,
        "title": title,
        "article_url": link,
        "description": description,
        "publisher_name": publisher_name,
        "publisher_url": publisher_url,
        "published_dt": published_dt,
        "published_at": published_dt.isoformat() if published_dt else None,
    }


async def collect_feeds(db: Database) -> dict[str, int]:
    """Fetch each unique active (category, country) RSS feed sequentially and store articles."""
    subscribers = await db.get_active_subscribers()
    pairs = sorted(build_unique_pairs(subscribers))
    stats = {
        "feeds_total": len(pairs),
        "feeds_failed": 0,
        "feeds_skipped": 0,
        "articles_new": 0,
        "articles_seen": 0,
        "articles_too_old": 0,
    }

    if not pairs:
        logger.info("Collector: no active (category, country) pairs to fetch")
        return stats

    logger.info("Collector: starting cycle for %d unique feeds", len(pairs))
    cutoff = datetime.now(timezone.utc) - timedelta(days=RETENTION_DAYS)
    headers = {"User-Agent": USER_AGENT}

    async with httpx.AsyncClient(
        timeout=FETCH_TIMEOUT_SECONDS,
        headers=headers,
        follow_redirects=True,
    ) as client:
        for idx, (category, country) in enumerate(pairs):
            if idx > 0:
                await asyncio.sleep(random.uniform(FETCH_JITTER_MIN, FETCH_JITTER_MAX))

            url = build_rss_url(category, country)
            language = get_country_language(country)

            try:
                response = await client.get(url)
            except httpx.HTTPError as exc:
                stats["feeds_failed"] += 1
                logger.warning(
                    "Collector: HTTP error for (%s, %s): %s", category, country, exc
                )
                continue

            if response.status_code in (429, 503):
                stats["feeds_skipped"] += 1
                backoff = BACKOFF_BASE_SECONDS + random.uniform(0.5, 2.0)
                logger.warning(
                    "Collector: received %d for (%s, %s), backing off %.1fs and skipping",
                    response.status_code,
                    category,
                    country,
                    backoff,
                )
                await asyncio.sleep(backoff)
                continue

            if response.status_code >= 400:
                stats["feeds_failed"] += 1
                logger.warning(
                    "Collector: bad status %d for (%s, %s)",
                    response.status_code,
                    category,
                    country,
                )
                continue

            try:
                parsed = feedparser.parse(response.content)
            except Exception as exc:  # pragma: no cover - defensive guard
                stats["feeds_failed"] += 1
                logger.warning(
                    "Collector: parse failed for (%s, %s): %s", category, country, exc
                )
                continue

            entries = getattr(parsed, "entries", []) or []
            for entry in entries:
                article = _extract_article(entry)
                if article is None:
                    continue

                published_dt = article["published_dt"]
                if published_dt is not None and published_dt < cutoff:
                    stats["articles_too_old"] += 1
                    continue

                stats["articles_seen"] += 1
                try:
                    _, is_new = await db.save_article_with_tag(
                        article_guid=article["article_guid"],
                        normalized_url=article["normalized_url"],
                        title=article["title"],
                        article_url=article["article_url"],
                        description=article["description"],
                        publisher_name=article["publisher_name"],
                        publisher_url=article["publisher_url"],
                        published_at=article["published_at"],
                        category=category,
                        country=country,
                        language=language,
                    )
                    if is_new:
                        stats["articles_new"] += 1
                except Exception as exc:
                    logger.exception(
                        "Collector: failed to save article %s: %s",
                        article["normalized_url"],
                        exc,
                    )

    logger.info(
        "Collector: finished — feeds=%d failed=%d skipped=%d seen=%d new=%d too_old=%d",
        stats["feeds_total"],
        stats["feeds_failed"],
        stats["feeds_skipped"],
        stats["articles_seen"],
        stats["articles_new"],
        stats["articles_too_old"],
    )
    return stats
