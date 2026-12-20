"""Configuration, environment loading, constants, and structured logging."""

from __future__ import annotations

import logging
import os
from logging.handlers import RotatingFileHandler
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# Secrets & paths
BOT_TOKEN: str = os.getenv("BOT_TOKEN", "").strip()
DB_PATH: str = os.getenv("DB_PATH", "data/newsbot.db").strip()
LOG_FILE: str = os.getenv("LOG_FILE", "logs/newsbot.log").strip()
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").strip().upper()

# Optional Supabase (PostgREST) configuration — falls back to local SQLite if unset
SUPABASE_URL: str = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_SERVICE_ROLE_KEY: str = (
    os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
    or os.getenv("SUPABASE_KEY", "").strip()
)

# Retention & defaults
RETENTION_DAYS: int = 7
DEFAULT_TIMEZONE: str = "Asia/Kolkata"
DEFAULT_LANGUAGE: str = "en"
DEFAULT_FREQUENCY: str = "morning_0800"
SCHEMA_VERSION: int = 1

# Collection settings
COLLECT_INTERVAL_MINUTES: int = 30
FETCH_TIMEOUT_SECONDS: float = 10.0
FETCH_JITTER_MIN: float = 1.0
FETCH_JITTER_MAX: float = 3.0
BACKOFF_BASE_SECONDS: float = 2.0
MAX_DESCRIPTION_LENGTH: int = 300
USER_AGENT: str = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

# Distribution settings
DISTRIBUTE_INTERVAL_MINUTES: int = 5
MAX_ARTICLES_PER_DIGEST: int = 5
MAX_MESSAGE_LENGTH: int = 4096
GLOBAL_SEND_DELAY_SECONDS: float = 0.05  # ~20 msgs/sec (safe under 25/sec cap)
PER_CHAT_SEND_DELAY_SECONDS: float = 1.0
DISTRIBUTOR_BATCH_SIZE: int = 50
SEND_SPREAD_MAX_SECONDS: float = 5.0

# Maintenance settings (daily 03:00)
MAINTENANCE_HOUR: int = 3
MAINTENANCE_MINUTE: int = 0

# Logging settings
LOG_MAX_BYTES: int = 5 * 1024 * 1024  # 5 MB
LOG_BACKUP_COUNT: int = 3

# Exact category list
CATEGORIES: tuple[str, ...] = (
    "Technology",
    "Artificial Intelligence",
    "Business",
    "Finance",
    "Startups",
    "Politics",
    "World News",
    "Sports",
    "Science",
    "Health",
    "Entertainment",
    "Cryptocurrency",
    "Education",
    "Environment",
    "Space",
)

# Exact country list
COUNTRIES: tuple[str, ...] = (
    "Worldwide",
    "India",
    "United States",
    "United Kingdom",
    "Germany",
    "France",
    "Japan",
    "China",
    "Singapore",
    "Australia",
    "Canada",
)

# "Worldwide" expands to US, GB, IN, AU editions
WORLDWIDE_EXPANSION: tuple[str, ...] = (
    "United States",
    "United Kingdom",
    "India",
    "Australia",
)

# Delivery frequencies: key -> display label
DELIVERY_FREQUENCIES: dict[str, str] = {
    "every_30m": "Every 30 min",
    "every_1h": "Every 1 hour",
    "every_3h": "Every 3 hours",
    "morning_0800": "Morning digest (08:00)",
    "evening_1800": "Evening digest (18:00)",
}

COMMON_TIMEZONES: tuple[str, ...] = (
    "Asia/Kolkata",
    "UTC",
    "America/New_York",
    "America/Los_Angeles",
    "Europe/London",
    "Europe/Berlin",
    "Asia/Singapore",
    "Asia/Tokyo",
    "Australia/Sydney",
)


def setup_logging(log_file: str = LOG_FILE, level: str = LOG_LEVEL) -> logging.Logger:
    """Configure structured logging to both console and a rotating file."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level, logging.INFO))

    if root.handlers:
        return logging.getLogger("newsbot")

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    root.addHandler(console_handler)

    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=LOG_MAX_BYTES,
        backupCount=LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    root.addHandler(file_handler)

    # Keep verbose third-party loggers quiet on a 1 GB VM
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("apscheduler").setLevel(logging.INFO)
    logging.getLogger("telegram").setLevel(logging.WARNING)

    return logging.getLogger("newsbot")
