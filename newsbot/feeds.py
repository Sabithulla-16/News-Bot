"""Category, keyword, and country mappings plus Google News RSS URL builder."""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable
from urllib.parse import quote_plus

from newsbot.config import WORLDWIDE_EXPANSION

KEYWORD_PREFIX = "kw:"

# Category -> Google News search query (`q=`)
CATEGORY_QUERIES: dict[str, str] = {
    "Technology": "technology OR tech",
    "Artificial Intelligence": '"artificial intelligence" OR AI OR "machine learning"',
    "Business": "business OR economy",
    "Finance": "finance OR markets",
    "Startups": "startups OR venture capital",
    "Politics": "politics OR government",
    "World News": "world news OR international",
    "Sports": "sports OR championship",
    "Science": "science OR research",
    "Health": "health OR medicine",
    "Entertainment": "entertainment OR movies OR music",
    "Cryptocurrency": "cryptocurrency OR bitcoin OR crypto",
    "Education": "education OR university",
    "Environment": "environment OR climate change",
    "Space": "space OR NASA OR astronomy",
}

# Country -> (hl, gl, ceid)
COUNTRY_EDITIONS: dict[str, tuple[str, str, str]] = {
    "India": ("en-IN", "IN", "IN:en"),
    "United States": ("en-US", "US", "US:en"),
    "United Kingdom": ("en-GB", "GB", "GB:en"),
    "Germany": ("en-DE", "DE", "DE:en"),
    "France": ("en-FR", "FR", "FR:en"),
    "Japan": ("en-JP", "JP", "JP:en"),
    "China": ("en-CN", "CN", "CN:en"),
    "Singapore": ("en-SG", "SG", "SG:en"),
    "Australia": ("en-AU", "AU", "AU:en"),
    "Canada": ("en-CA", "CA", "CA:en"),
}

_WHITESPACE_RE = re.compile(r"\s+")
_OPERATOR_TOKEN_RE = re.compile(r"\b(or|and|not)\b", re.IGNORECASE)
_SEARCH_OPERATOR_RE = re.compile(
    r"(when:|site:|intitle:|inurl:|intext:|filetype:|related:|cache:|source:)",
    re.IGNORECASE,
)


def is_keyword_topic(topic: str) -> bool:
    """Return True if a topic identifier represents a custom keyword feed."""
    return topic.startswith(KEYWORD_PREFIX)


def keyword_topic(keyword: str) -> str:
    """Convert a sanitized keyword into its internal topic name."""
    return f"{KEYWORD_PREFIX}{keyword}"


def keyword_display(topic: str) -> str:
    """Format a topic for user-facing display (keywords prefixed with magnifying glass)."""
    if is_keyword_topic(topic):
        return f"🔎 {topic[len(KEYWORD_PREFIX):]}"
    return topic


def sanitize_keyword(raw: str) -> str | None:
    """Validate and normalize a user-supplied custom keyword.

    Rules:
    - Lowercase, trim, collapse spaces
    - Length 2..40 characters
    - Letters (including non-Latin), digits, spaces, and hyphens only
    - Reject Google search operators (OR, AND, NOT, quotes, parens, when:, site:, etc.)
    """
    text = _WHITESPACE_RE.sub(" ", (raw or "").strip())
    if not text:
        return None
    if _SEARCH_OPERATOR_RE.search(text):
        return None
    if _OPERATOR_TOKEN_RE.search(text):
        return None
    lowered = text.lower()
    if len(lowered) < 2 or len(lowered) > 40:
        return None
    for ch in lowered:
        if ch in (" ", "-") or unicodedata.category(ch)[0] in ("L", "N", "M"):
            continue
        return None
    if not any(unicodedata.category(ch)[0] in ("L", "N") for ch in lowered):
        return None
    return lowered


def make_feed_key(topic: str, country: str) -> str:
    """Build the canonical feed_state primary key."""
    return f"{topic}|{country}"


def expand_countries(countries: Iterable[str]) -> list[str]:
    """Expand 'Worldwide' into its regional editions and remove duplicates."""
    result: list[str] = []
    seen: set[str] = set()
    for country in countries:
        targets = WORLDWIDE_EXPANSION if country == "Worldwide" else (country,)
        for target in targets:
            if target in COUNTRY_EDITIONS and target not in seen:
                seen.add(target)
                result.append(target)
    return result


def build_rss_url(category: str, country: str) -> str:
    """Build a Google News RSS search URL for a (category_or_keyword, country) pair.

    Format:
        https://news.google.com/rss/search?q=<query>+when:1d&hl=<hl>&gl=<gl>&ceid=<gl>:<lang>
    """
    if is_keyword_topic(category):
        raw_kw = category[len(KEYWORD_PREFIX):].strip()
        if not raw_kw:
            raise ValueError(f"Invalid empty keyword topic: {category!r}")
        raw_query = raw_kw
    elif category in CATEGORY_QUERIES:
        raw_query = CATEGORY_QUERIES[category]
    else:
        raise ValueError(f"Unknown category: {category!r}")

    if country not in COUNTRY_EDITIONS:
        raise ValueError(f"Unknown or unexpanded country: {country!r}")

    query = quote_plus(raw_query)
    hl, gl, ceid = COUNTRY_EDITIONS[country]
    return (
        f"https://news.google.com/rss/search"
        f"?q={query}+when:1d&hl={hl}&gl={gl}&ceid={ceid}"
    )


def get_country_language(country: str) -> str:
    """Return the language code portion of a country's ceid (e.g. 'en')."""
    _, _, ceid = COUNTRY_EDITIONS.get(country, ("en-US", "US", "US:en"))
    return ceid.split(":", 1)[1] if ":" in ceid else "en"


def user_topics(user: dict) -> list[str]:
    """Return a user's ordered topics: built-in categories followed by kw:<keyword> topics."""
    cats = [c for c in (user.get("categories") or []) if c in CATEGORY_QUERIES]
    kws = []
    for kw in (user.get("keywords") or []):
        topic = kw if is_keyword_topic(kw) else keyword_topic(kw)
        if topic not in kws:
            kws.append(topic)
    return cats + kws


def build_user_pairs(user: dict) -> set[tuple[str, str]]:
    """Build the set of (topic, country) pairs for a single user (Worldwide expanded)."""
    topics = user_topics(user)
    expanded = expand_countries(user.get("countries") or [])
    return {(topic, country) for topic in topics for country in expanded}


def build_unique_pairs(subscribers: Iterable[dict]) -> set[tuple[str, str]]:
    """Build the set of unique (topic, country) pairs from active, non-paused users."""
    pairs: set[tuple[str, str]] = set()
    for sub in subscribers:
        if not sub.get("active", True) or not sub.get("delivery_enabled", True):
            continue
        pairs.update(build_user_pairs(sub))
    return pairs
