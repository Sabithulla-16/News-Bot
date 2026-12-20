"""Daily database retention cleanup and VACUUM (no backups)."""

from __future__ import annotations

import logging

from newsbot.config import RETENTION_DAYS
from newsbot.db import Database

logger = logging.getLogger(__name__)


async def run_maintenance(db: Database, retention_days: int = RETENTION_DAYS) -> dict[str, object]:
    """Purge data older than `retention_days`, checkpoint WAL, VACUUM, and check integrity."""
    logger.info("Maintenance: starting cleanup (retention=%d days)", retention_days)
    deleted_articles, deleted_history = await db.cleanup_old_data(retention_days=retention_days)
    integrity_result = await db.checkpoint_and_vacuum()
    logger.info(
        "Maintenance: deleted_articles=%d deleted_history=%d integrity_check=%s",
        deleted_articles,
        deleted_history,
        integrity_result,
    )
    return {
        "deleted_articles": deleted_articles,
        "deleted_history": deleted_history,
        "integrity_check": integrity_result,
    }
