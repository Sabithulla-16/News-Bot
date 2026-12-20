"""Daily database retention cleanup, feed_state pruning, and VACUUM (no backups)."""

from __future__ import annotations

import logging
from typing import Any

from newsbot.config import RETENTION_DAYS
from newsbot.feeds import build_unique_pairs, make_feed_key

logger = logging.getLogger(__name__)


async def run_maintenance(db: Any, retention_days: int = RETENTION_DAYS) -> dict[str, object]:
    """Purge data older than `retention_days`, prune stale feed_state, VACUUM, check integrity."""
    logger.info("Maintenance: starting cleanup (retention=%d days)", retention_days)
    deleted_articles, deleted_history = await db.cleanup_old_data(retention_days=retention_days)

    pruned_feeds = 0
    try:
        subscribers = await db.get_active_subscribers()
        active_keys = {make_feed_key(t, c) for t, c in build_unique_pairs(subscribers)}
        pruned_feeds = await db.prune_feed_state(active_keys, retention_days=retention_days)
    except Exception as exc:
        logger.warning("Maintenance: feed_state prune failed: %s", exc)

    integrity_result = await db.checkpoint_and_vacuum()
    logger.info(
        "Maintenance: deleted_articles=%d deleted_history=%d pruned_feeds=%d integrity_check=%s",
        deleted_articles,
        deleted_history,
        pruned_feeds,
        integrity_result,
    )
    return {
        "deleted_articles": deleted_articles,
        "deleted_history": deleted_history,
        "pruned_feeds": pruned_feeds,
        "integrity_check": integrity_result,
    }
