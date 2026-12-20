"""Category/country mappings and Google News RSS URL builder."""

from __future__ import annotations

from collections.abc import Iterable
from urllib.parse import quote_plus

from newsbot.config import WORLDWIDE_EXPANSION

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
    """Build a Google News RSS search URL for a (category, country) pair.

    Format:
        https://news.google.com/rss/search?q=<query>+when:1d&hl=<hl>&gl=<gl>&ceid=<gl>:<lang>
    """
    if category not in CATEGORY_QUERIES:
        raise ValueError(f"Unknown category: {category!r}")
    if country not in COUNTRY_EDITIONS:
        raise ValueError(f"Unknown or unexpanded country: {country!r}")

    query = quote_plus(CATEGORY_QUERIES[category])
    hl, gl, ceid = COUNTRY_EDITIONS[country]
    return (
        f"https://news.google.com/rss/search"
        f"?q={query}+when:1d&hl={hl}&gl={gl}&ceid={ceid}"
    )


def get_country_language(country: str) -> str:
    """Return the language code portion of a country's ceid (e.g. 'en')."""
    _, _, ceid = COUNTRY_EDITIONS.get(country, ("en-US", "US", "US:en"))
    return ceid.split(":", 1)[1] if ":" in ceid else "en"


def build_unique_pairs(subscribers: Iterable[dict]) -> set[tuple[str, str]]:
    """Build the set of unique (category, country) pairs from active, non-paused users."""
    pairs: set[tuple[str, str]] = set()
    for sub in subscribers:
        if not sub.get("active", True) or not sub.get("delivery_enabled", True):
            continue
        categories = [c for c in sub.get("categories", []) if c in CATEGORY_QUERIES]
        expanded = expand_countries(sub.get("countries", []))
        for cat in categories:
            for country in expanded:
                pairs.add((cat, country))
    return pairs
