"""Low-egress async Supabase (PostgREST) database backend.

Uses the already-installed `httpx` client directly against `/rest/v1` so there
is no extra SDK memory overhead and every query explicitly projects only the
columns needed. Writes use `Prefer: return=minimal` to avoid response egress.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx

from newsbot.config import (
    DEFAULT_FREQUENCY,
    DEFAULT_LANGUAGE,
    DEFAULT_TIMEZONE,
    RETENTION_DAYS,
)
from newsbot.db import Database, utc_now_iso

logger = logging.getLogger(__name__)


class SupabaseDatabase:
    """Async Supabase backend matching the local SQLite `Database` interface."""

    def __init__(self, url: str, service_role_key: str) -> None:
        self.url = url.rstrip("/")
        self.rest_url = f"{self.url}/rest/v1"
        self.service_role_key = service_role_key
        self._client: httpx.AsyncClient | None = None

    @property
    def client(self) -> httpx.AsyncClient:
        """Return the active HTTP client or raise if not connected."""
        if self._client is None:
            raise RuntimeError("SupabaseDatabase is not connected. Call connect() first.")
        return self._client

    async def connect(self) -> None:
        """Initialize the shared async HTTP client with service-role auth."""
        headers = {
            "apikey": self.service_role_key,
            "Authorization": f"Bearer {self.service_role_key}",
            "Content-Type": "application/json",
        }
        self._client = httpx.AsyncClient(
            base_url=self.rest_url,
            headers=headers,
            timeout=15.0,
        )
        # Tiny connectivity check (0 rows of payload)
        resp = await self._client.get("/schema_version", params={"select": "version", "limit": "1"})
        resp.raise_for_status()
        logger.info("Supabase database connected: %s", self.url)

    async def close(self) -> None:
        """Close the underlying HTTP client."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None
            logger.info("Supabase database closed")

    # ------------------------------------------------------------------
    # User & preference operations
    # ------------------------------------------------------------------

    async def upsert_user(
        self,
        telegram_id: int,
        username: str | None,
        first_name: str | None,
        language: str = DEFAULT_LANGUAGE,
        tz: str = DEFAULT_TIMEZONE,
    ) -> bool:
        """Create a new user (+ default prefs) or update/reactivate an existing one."""
        now = utc_now_iso()
        check = await self.client.get(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}", "select": "id", "limit": "1"},
        )
        check.raise_for_status()
        exists = bool(check.json())

        if not exists:
            r_user = await self.client.post(
                "/users",
                headers={"Prefer": "return=minimal"},
                json={
                    "telegram_id": telegram_id,
                    "username": username,
                    "first_name": first_name,
                    "language": language,
                    "timezone": tz,
                    "active": True,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            r_user.raise_for_status()

            r_pref = await self.client.post(
                "/user_preferences",
                params={"on_conflict": "telegram_id"},
                headers={"Prefer": "return=minimal,resolution=ignore-duplicates"},
                json={
                    "telegram_id": telegram_id,
                    "categories": [],
                    "countries": [],
                    "languages": [language],
                    "delivery_frequency": DEFAULT_FREQUENCY,
                    "delivery_enabled": True,
                    "last_delivery_at": None,
                    "created_at": now,
                    "updated_at": now,
                },
            )
            r_pref.raise_for_status()
            return True

        r_upd = await self.client.patch(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={
                "username": username,
                "first_name": first_name,
                "active": True,
                "updated_at": now,
            },
        )
        r_upd.raise_for_status()
        return False

    async def get_user_with_preferences(self, telegram_id: int) -> dict[str, Any] | None:
        """Fetch a single user joined with preferences using minimal column projection."""
        resp = await self.client.get(
            "/users",
            params={
                "telegram_id": f"eq.{telegram_id}",
                "select": (
                    "telegram_id,username,first_name,language,timezone,active,"
                    "user_preferences(categories,countries,languages,"
                    "delivery_frequency,delivery_enabled,last_delivery_at)"
                ),
                "limit": "1",
            },
        )
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            return None
        return _flatten_user_row(rows[0])

    async def update_categories(self, telegram_id: int, categories: list[str]) -> None:
        """Persist selected categories for a user."""
        resp = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"categories": categories, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def update_countries(self, telegram_id: int, countries: list[str]) -> None:
        """Persist selected countries for a user."""
        resp = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"countries": countries, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def update_frequency(self, telegram_id: int, frequency: str) -> None:
        """Persist delivery frequency for a user."""
        resp = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"delivery_frequency": frequency, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def update_timezone(self, telegram_id: int, tz: str) -> None:
        """Persist timezone for a user."""
        resp = await self.client.patch(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"timezone": tz, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def set_delivery_enabled(self, telegram_id: int, enabled: bool) -> None:
        """Enable (resume) or disable (pause) scheduled deliveries for a user."""
        resp = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"delivery_enabled": enabled, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def set_user_active(self, telegram_id: int, active: bool) -> None:
        """Mark a user active or inactive."""
        resp = await self.client.patch(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"active": active, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def update_last_delivery_at(self, telegram_id: int, sent_at: str | None = None) -> None:
        """Update last_delivery_at after a successful digest send."""
        ts = sent_at or utc_now_iso()
        resp = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"last_delivery_at": ts, "updated_at": ts},
        )
        resp.raise_for_status()

    async def get_active_subscribers(self) -> list[dict[str, Any]]:
        """Return active, non-paused users with only the fields needed for scheduling."""
        resp = await self.client.get(
            "/users",
            params={
                "active": "eq.true",
                "user_preferences.delivery_enabled": "eq.true",
                "select": (
                    "telegram_id,timezone,active,"
                    "user_preferences!inner(categories,countries,"
                    "delivery_frequency,delivery_enabled,last_delivery_at)"
                ),
            },
        )
        resp.raise_for_status()
        return [_flatten_user_row(r) for r in resp.json()]

    # ------------------------------------------------------------------
    # Article & tag operations
    # ------------------------------------------------------------------

    async def save_article_with_tag(
        self,
        *,
        article_guid: str,
        normalized_url: str,
        title: str,
        article_url: str,
        description: str,
        publisher_name: str,
        publisher_url: str,
        published_at: str | None,
        category: str,
        country: str,
        language: str,
    ) -> tuple[int, bool]:
        """Insert article if new (deduped by guid or normalized_url) and attach a tag."""
        lookup = await self.client.get(
            "/articles",
            params={
                "or": f"(article_guid.eq.{article_guid},normalized_url.eq.{normalized_url})",
                "select": "id",
                "limit": "1",
            },
        )
        lookup.raise_for_status()
        rows = lookup.json()
        is_new = False

        if rows:
            article_id = int(rows[0]["id"])
        else:
            resp = await self.client.post(
                "/articles",
                params={"select": "id"},
                headers={"Prefer": "return=representation"},
                json={
                    "article_guid": article_guid,
                    "normalized_url": normalized_url,
                    "title": title,
                    "article_url": article_url,
                    "description": description,
                    "publisher_name": publisher_name,
                    "publisher_url": publisher_url,
                    "published_at": published_at,
                    "fetched_at": utc_now_iso(),
                },
            )
            if resp.status_code == 409:
                # Race condition fallback: re-read id only
                retry = await self.client.get(
                    "/articles",
                    params={
                        "or": f"(article_guid.eq.{article_guid},normalized_url.eq.{normalized_url})",
                        "select": "id",
                        "limit": "1",
                    },
                )
                retry.raise_for_status()
                article_id = int(retry.json()[0]["id"])
            else:
                resp.raise_for_status()
                article_id = int(resp.json()[0]["id"])
                is_new = True

        tag_resp = await self.client.post(
            "/article_tags",
            params={"on_conflict": "article_id,category,country"},
            headers={"Prefer": "return=minimal,resolution=ignore-duplicates"},
            json={
                "article_id": article_id,
                "category": category,
                "country": country,
                "language": language,
            },
        )
        tag_resp.raise_for_status()
        return article_id, is_new

    async def get_unsent_articles_for_user(
        self,
        telegram_id: int,
        categories: list[str],
        countries: list[str],
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Call server-side RPC so filtering happens in Postgres with minimal egress."""
        if not categories or not countries:
            return []
        resp = await self.client.post(
            "/rpc/get_unsent_articles_for_user",
            json={
                "p_telegram_id": telegram_id,
                "p_categories": categories,
                "p_countries": countries,
                "p_limit": limit,
            },
        )
        resp.raise_for_status()
        return list(resp.json())

    async def record_delivery(
        self,
        telegram_id: int,
        article_ids: list[int],
        status: str = "sent",
    ) -> int:
        """Bulk-insert delivery_history rows in a single minimal-egress request."""
        if not article_ids:
            return 0
        now = utc_now_iso()
        payload = [
            {
                "telegram_id": telegram_id,
                "article_id": article_id,
                "sent_at": now,
                "delivery_status": status,
            }
            for article_id in article_ids
        ]
        resp = await self.client.post(
            "/delivery_history",
            params={"on_conflict": "telegram_id,article_id"},
            headers={"Prefer": "return=minimal,resolution=ignore-duplicates"},
            json=payload,
        )
        resp.raise_for_status()
        return len(payload)

    # ------------------------------------------------------------------
    # Maintenance (server-side RPC — no backups)
    # ------------------------------------------------------------------

    async def cleanup_old_data(self, retention_days: int = RETENTION_DAYS) -> tuple[int, int]:
        """Run server-side 7-day retention cleanup RPC."""
        resp = await self.client.post(
            "/rpc/cleanup_old_data",
            json={"p_retention_days": retention_days},
        )
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            return 0, 0
        row = rows[0]
        return int(row.get("deleted_articles", 0)), int(row.get("deleted_history", 0))

    async def checkpoint_and_vacuum(self) -> str:
        """Managed Postgres handles autovacuum and checkpoints automatically."""
        return "managed-by-supabase"


def _flatten_user_row(row: dict[str, Any]) -> dict[str, Any]:
    """Flatten PostgREST nested `user_preferences` into the dict shape handlers expect."""
    raw_prefs = row.get("user_preferences")
    prefs = raw_prefs[0] if isinstance(raw_prefs, list) and raw_prefs else (raw_prefs or {})
    return {
        "telegram_id": row["telegram_id"],
        "username": row.get("username"),
        "first_name": row.get("first_name"),
        "language": row.get("language", DEFAULT_LANGUAGE),
        "timezone": row.get("timezone", DEFAULT_TIMEZONE),
        "active": bool(row.get("active", False)),
        "categories": list(prefs.get("categories") or []),
        "countries": list(prefs.get("countries") or []),
        "languages": list(prefs.get("languages") or [DEFAULT_LANGUAGE]),
        "delivery_frequency": prefs.get("delivery_frequency", DEFAULT_FREQUENCY),
        "delivery_enabled": bool(prefs.get("delivery_enabled", False)),
        "last_delivery_at": prefs.get("last_delivery_at"),
    }


def create_database(
    db_path: str,
    supabase_url: str = "",
    supabase_key: str = "",
) -> Database | SupabaseDatabase:
    """Return SupabaseDatabase when Supabase keys are configured, else local SQLite."""
    if supabase_url and supabase_key:
        logger.info("Using Supabase backend (%s)", supabase_url)
        return SupabaseDatabase(supabase_url, supabase_key)
    logger.info("Supabase keys not set — using local SQLite (%s)", db_path)
    return Database(db_path)
