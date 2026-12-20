"""Debounced Telegram admin alerts for operational errors."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable

from telegram import Bot
from telegram.error import TelegramError

from newsbot.config import ALERT_DEBOUNCE_SECONDS

logger = logging.getLogger(__name__)


class AlertManager:
    """Sends debounced error alerts to configured admin Telegram IDs."""

    def __init__(
        self,
        bot: Bot | None,
        admin_ids: Iterable[int],
        debounce_seconds: int = ALERT_DEBOUNCE_SECONDS,
    ) -> None:
        self.bot = bot
        self.admin_ids: tuple[int, ...] = tuple(dict.fromkeys(int(i) for i in admin_ids))
        self.debounce_seconds = debounce_seconds
        self._last_sent: dict[str, float] = {}

    def should_send(self, key: str, now: float | None = None) -> bool:
        """Return True if an alert with `key` is outside its debounce window."""
        stamp = time.monotonic() if now is None else now
        last = self._last_sent.get(key)
        if last is not None and (stamp - last) < self.debounce_seconds:
            return False
        self._last_sent[key] = stamp
        return True

    async def notify(self, key: str, message: str) -> None:
        """Send a debounced alert to all admins. Never raises."""
        if not self.bot or not self.admin_ids:
            return
        if not self.should_send(key):
            return

        text = f"[NewsBot Alert]\n{message}"[:3900]
        for admin_id in self.admin_ids:
            try:
                await self.bot.send_message(chat_id=admin_id, text=text)
            except TelegramError as exc:
                logger.warning("AlertManager: failed to alert admin %d: %s", admin_id, exc)
            except Exception as exc:  # pragma: no cover - defensive guard
                logger.warning("AlertManager: unexpected error alerting %d: %s", admin_id, exc)
