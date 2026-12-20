"""Low-egress async Supabase (PostgREST) database backend & backend factory."""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from newsbot.config import (
    DEFAULT_FREQUENCY,
    DEFAULT_LANGUAGE,
    DEFAULT_TIMEZONE,
    MAX_ARTICLES_PER_DIGEST,
    RETENTION_DAYS,
)
from newsbot.db import Database, utc_now_iso
from newsbot.feeds import expand_countries, is_keyword_topic, keyword_topic, make_feed_key
from newsbot.pg_db import PostgresDatabase

logger = logging.getLogger(__name__)


def _safe_key(value: str, max_bytes: int = 200) -> str:
    cleaned = (value or "").replace("\x00", "").strip()
    if not cleaned:
        return ""
    if len(cleaned.encode("utf-8")) <= max_bytes:
        return cleaned
    return "sha256:" + hashlib.sha256(cleaned.encode("utf-8")).hexdigest()


def _strip_nul(value: str) -> str:
    return (value or "").replace("\x00", "")


class SupabaseDatabase:
    """Async Supabase PostgREST backend matching the full Database interface."""

    def __init__(self, url: str, service_role_key: str) -> None:
        self.url = url.rstrip("/")
        self.rest_url = f"{self.url}/rest/v1"
        self.service_role_key = service_role_key
        self._client: httpx.AsyncClient | None = None

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("SupabaseDatabase is not connected. Call connect() first.")
        return self._client

    async def connect(self) -> None:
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
        resp = await self._client.get("/schema_version", params={"select": "version", "limit": "1"})
        resp.raise_for_status()
        logger.info("Supabase PostgREST database connected: %s", self.url)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
            logger.info("Supabase PostgREST database closed")

    # ------------------------------------------------------------------
    # Admin helpers
    # ------------------------------------------------------------------

    async def promote_existing_user_as_admin(self) -> int | None:
        try:
            r = await self.client.get(
                "/users",
                params={"is_admin": "eq.true", "select": "telegram_id", "limit": "1"},
            )
            if r.status_code == 200 and r.json():
                return int(r.json()[0]["telegram_id"])
            first = await self.client.get(
                "/users",
                params={"select": "telegram_id", "order": "id.asc", "limit": "1"},
            )
            if first.status_code != 200 or not first.json():
                return None
            tid = int(first.json()[0]["telegram_id"])
            await self.client.patch(
                "/users",
                params={"telegram_id": f"eq.{tid}"},
                headers={"Prefer": "return=minimal"},
                json={"is_admin": True, "updated_at": utc_now_iso()},
            )
            return tid
        except httpx.HTTPError:
            return None

    async def is_admin(self, telegram_id: int, env_admin_ids: frozenset[int]) -> bool:
        if telegram_id in env_admin_ids:
            return True
        try:
            r = await self.client.get(
                "/users",
                params={
                    "telegram_id": f"eq.{telegram_id}",
                    "select": "is_admin",
                    "limit": "1",
                },
            )
            if r.status_code == 200 and r.json():
                return bool(r.json()[0].get("is_admin"))
        except httpx.HTTPError:
            pass
        return False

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
        resp = await self.client.get(
            "/users",
            params={
                "telegram_id": f"eq.{telegram_id}",
                "select": (
                    "telegram_id,username,first_name,language,timezone,active,is_admin,"
                    "user_preferences(categories,countries,languages,keywords,"
                    "delivery_frequency,delivery_enabled,articles_per_digest,"
                    "quiet_start,quiet_end,last_delivery_at)"
                ),
                "limit": "1",
            },
        )
        resp.raise_for_status()
        rows = resp.json()
        return _flatten_user_row(rows[0]) if rows else None

    async def update_categories(self, telegram_id: int, categories: list[str]) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"categories": categories, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_countries(self, telegram_id: int, countries: list[str]) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"countries": countries, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_keywords(self, telegram_id: int, keywords: list[str]) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"keywords": keywords, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_frequency(self, telegram_id: int, frequency: str) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"delivery_frequency": frequency, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_articles_per_digest(self, telegram_id: int, count: int) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"articles_per_digest": int(count), "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_quiet_hours(
        self,
        telegram_id: int,
        quiet_start: int | None,
        quiet_end: int | None,
    ) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={
                "quiet_start": quiet_start,
                "quiet_end": quiet_end,
                "updated_at": utc_now_iso(),
            },
        )
        r.raise_for_status()

    async def update_timezone(self, telegram_id: int, tz: str) -> None:
        r = await self.client.patch(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"timezone": tz, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def set_delivery_enabled(self, telegram_id: int, enabled: bool) -> None:
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"delivery_enabled": enabled, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def set_user_active(self, telegram_id: int, active: bool) -> None:
        r = await self.client.patch(
            "/users",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"active": active, "updated_at": utc_now_iso()},
        )
        r.raise_for_status()

    async def update_last_delivery_at(self, telegram_id: int, sent_at: str | None = None) -> None:
        ts = sent_at or utc_now_iso()
        r = await self.client.patch(
            "/user_preferences",
            params={"telegram_id": f"eq.{telegram_id}"},
            headers={"Prefer": "return=minimal"},
            json={"last_delivery_at": ts, "updated_at": ts},
        )
        r.raise_for_status()

    async def get_active_subscribers(self) -> list[dict[str, Any]]:
        resp = await self.client.get(
            "/users",
            params={
                "active": "eq.true",
                "user_preferences.delivery_enabled": "eq.true",
                "select": (
                    "telegram_id,timezone,active,"
                    "user_preferences!inner(categories,countries,keywords,"
                    "delivery_frequency,delivery_enabled,articles_per_digest,"
                    "quiet_start,quiet_end,last_delivery_at)"
                ),
            },
        )
        resp.raise_for_status()
        return [_flatten_user_row(r) for r in resp.json()]

    async def count_distinct_keyword_feeds(self, extra_pair_user: dict[str, Any] | None = None) -> int:
        resp = await self.client.get(
            "/users",
            params={
                "active": "eq.true",
                "select": "user_preferences!inner(keywords,countries)",
            },
        )
        resp.raise_for_status()
        feeds: set[tuple[str, str]] = set()
        for row in resp.json():
            prefs = _extract_prefs(row)
            countries = expand_countries(prefs.get("countries") or [])
            for kw in prefs.get("keywords") or []:
                topic = kw if is_keyword_topic(kw) else keyword_topic(kw)
                for c in countries:
                    feeds.add((topic, c))
        if extra_pair_user:
            countries = expand_countries(extra_pair_user.get("countries") or [])
            for kw in extra_pair_user.get("keywords") or []:
                topic = kw if is_keyword_topic(kw) else keyword_topic(kw)
                for c in countries:
                    feeds.add((topic, c))
        return len(feeds)

    # ------------------------------------------------------------------
    # Article & tag operations
    # ------------------------------------------------------------------

    async def save_articles_batch(
        self,
        feed_articles: list[dict[str, Any]],
        category: str,
        country: str,
        language: str,
    ) -> dict[str, int]:
        seen = 0
        new = 0
        for art in feed_articles:
            seen += 1
            try:
                _, is_new = await self.save_article_with_tag(
                    article_guid=art["article_guid"],
                    normalized_url=art["normalized_url"],
                    title=art["title"],
                    title_key=art.get("title_key", ""),
                    article_url=art["article_url"],
                    description=art.get("description", ""),
                    publisher_name=art.get("publisher_name", ""),
                    publisher_url=art.get("publisher_url", ""),
                    published_at=art.get("published_at"),
                    category=category,
                    country=country,
                    language=language,
                )
                if is_new:
                    new += 1
            except httpx.HTTPStatusError as exc:
                logger.warning(
                    "Supabase: skipping bad article in (%s, %s) status=%d body=%s",
                    category,
                    country,
                    exc.response.status_code,
                    exc.response.text[:300],
                )
            except Exception as exc:
                logger.warning(
                    "Supabase: skipping article in (%s, %s): %s",
                    category,
                    country,
                    exc,
                )
        return {"seen": seen, "new": new}

    async def _find_article_id(self, guid: str, norm_url: str) -> int | None:
        for col, val in (("article_guid", guid), ("normalized_url", norm_url)):
            r = await self.client.get(
                "/articles",
                params={col: f"eq.{val}", "select": "id", "limit": "1"},
            )
            r.raise_for_status()
            rows = r.json()
            if rows:
                return int(rows[0]["id"])
        return None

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
        title_key: str = "",
    ) -> tuple[int, bool]:
        safe_guid = _safe_key(article_guid)
        safe_norm = _safe_key(normalized_url)
        existing_id = await self._find_article_id(safe_guid, safe_norm)
        is_new = False

        if existing_id is not None:
            article_id = existing_id
        else:
            payload: dict[str, Any] = {
                "article_guid": safe_guid,
                "normalized_url": safe_norm,
                "title": _strip_nul(title),
                "title_key": _strip_nul(title_key),
                "article_url": _strip_nul(article_url),
                "description": _strip_nul(description),
                "publisher_name": _strip_nul(publisher_name),
                "publisher_url": _strip_nul(publisher_url),
                "published_at": published_at,
                "fetched_at": utc_now_iso(),
            }
            resp = await self.client.post(
                "/articles",
                params={"select": "id"},
                headers={"Prefer": "return=representation"},
                json=payload,
            )
            if resp.status_code == 409:
                retry_id = await self._find_article_id(safe_guid, safe_norm)
                if retry_id is None:
                    resp.raise_for_status()
                article_id = int(retry_id)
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
        if not categories or not countries:
            return []
        candidate_limit = max(limit, limit * 6)
        resp = await self.client.post(
            "/rpc/get_unsent_articles_for_user",
            json={
                "p_telegram_id": telegram_id,
                "p_categories": categories,
                "p_countries": countries,
                "p_limit": candidate_limit,
            },
        )
        resp.raise_for_status()
        items = list(resp.json())
        for item in items:
            if "matched_categories" not in item:
                mc = item.get("matched_category")
                item["matched_categories"] = [mc] if mc else []
            elif item["matched_categories"] and "matched_category" not in item:
                item["matched_category"] = item["matched_categories"][0]
        return items

    # ------------------------------------------------------------------
    # Atomic claim-before-send
    # ------------------------------------------------------------------

    async def claim_articles(self, telegram_id: int, article_ids: list[int]) -> list[int]:
        if not article_ids:
            return []
        resp = await self.client.post(
            "/rpc/claim_articles",
            json={
                "p_telegram_id": telegram_id,
                "p_article_ids": [int(i) for i in article_ids],
            },
        )
        resp.raise_for_status()
        return [int(r["article_id"]) for r in resp.json()]

    async def mark_delivery_sent(self, telegram_id: int, article_ids: list[int]) -> None:
        if not article_ids:
            return
        ids_csv = ",".join(str(int(i)) for i in article_ids)
        resp = await self.client.patch(
            "/delivery_history",
            params={
                "telegram_id": f"eq.{telegram_id}",
                "article_id": f"in.({ids_csv})",
            },
            headers={"Prefer": "return=minimal"},
            json={"delivery_status": "sent", "sent_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def release_claim(self, telegram_id: int, article_ids: list[int]) -> None:
        if not article_ids:
            return
        ids_csv = ",".join(str(int(i)) for i in article_ids)
        resp = await self.client.delete(
            "/delivery_history",
            params={
                "telegram_id": f"eq.{telegram_id}",
                "delivery_status": "eq.pending",
                "article_id": f"in.({ids_csv})",
            },
            headers={"Prefer": "return=minimal"},
        )
        resp.raise_for_status()

    async def record_delivery(
        self,
        telegram_id: int,
        article_ids: list[int],
        status: str = "sent",
    ) -> int:
        if not article_ids:
            return 0
        now = utc_now_iso()
        payload = [
            {
                "telegram_id": telegram_id,
                "article_id": int(article_id),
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
    # Feed state & app state
    # ------------------------------------------------------------------

    async def get_feed_state(self, feed_key: str) -> dict[str, Any] | None:
        resp = await self.client.get(
            "/feed_state",
            params={"feed_key": f"eq.{feed_key}", "limit": "1"},
        )
        if resp.status_code != 200:
            return None
        rows = resp.json()
        return rows[0] if rows else None

    async def update_feed_state(
        self,
        feed_key: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
        status: int | None = None,
        failed: bool = False,
        error: str | None = None,
    ) -> int:
        existing = await self.get_feed_state(feed_key)
        prev = int(existing["consecutive_failures"]) if existing else 0
        failures = prev + 1 if failed else 0
        payload = {
            "feed_key": feed_key,
            "etag": etag if etag is not None else (existing.get("etag") if existing else None),
            "last_modified": (
                last_modified
                if last_modified is not None
                else (existing.get("last_modified") if existing else None)
            ),
            "last_fetched_at": utc_now_iso(),
            "last_status": status,
            "consecutive_failures": failures,
            "last_error": error,
        }
        resp = await self.client.post(
            "/feed_state",
            params={"on_conflict": "feed_key"},
            headers={"Prefer": "return=minimal,resolution=merge-duplicates"},
            json=payload,
        )
        resp.raise_for_status()
        return failures

    async def get_stale_feed_pairs(
        self,
        pairs: list[tuple[str, str]],
        stale_minutes: int = 30,
    ) -> list[tuple[str, str]]:
        if not pairs:
            return []
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=stale_minutes)).isoformat()
        keys = [make_feed_key(t, c) for t, c in pairs]
        keys_param = ",".join(f'"{k}"' for k in keys)
        resp = await self.client.get(
            "/feed_state",
            params={
                "feed_key": f"in.({keys_param})",
                "select": "feed_key,last_fetched_at",
            },
        )
        if resp.status_code != 200:
            return list(pairs)
        fetched_map = {str(r["feed_key"]): r.get("last_fetched_at") for r in resp.json()}
        return [
            (t, c)
            for t, c in pairs
            if not fetched_map.get(make_feed_key(t, c))
            or str(fetched_map[make_feed_key(t, c)]) < cutoff
        ]

    async def prune_feed_state(
        self,
        active_feed_keys: set[str],
        retention_days: int = RETENTION_DAYS,
    ) -> int:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).isoformat()
        resp = await self.client.get(
            "/feed_state",
            params={"select": "feed_key,last_fetched_at"},
        )
        if resp.status_code != 200:
            return 0
        to_delete = [
            str(r["feed_key"])
            for r in resp.json()
            if str(r["feed_key"]) not in active_feed_keys
            and (not r.get("last_fetched_at") or str(r["last_fetched_at"]) < cutoff)
        ]
        if not to_delete:
            return 0
        keys_param = ",".join(f'"{k}"' for k in to_delete)
        del_resp = await self.client.delete(
            "/feed_state",
            params={"feed_key": f"in.({keys_param})"},
            headers={"Prefer": "return=minimal"},
        )
        del_resp.raise_for_status()
        return len(to_delete)

    async def set_app_state(self, key: str, value: dict[str, Any]) -> None:
        resp = await self.client.post(
            "/app_state",
            params={"on_conflict": "key"},
            headers={"Prefer": "return=minimal,resolution=merge-duplicates"},
            json={"key": key, "value": value, "updated_at": utc_now_iso()},
        )
        resp.raise_for_status()

    async def get_app_state(self, key: str) -> dict[str, Any] | None:
        resp = await self.client.get(
            "/app_state",
            params={"key": f"eq.{key}", "select": "value,updated_at", "limit": "1"},
        )
        if resp.status_code != 200:
            return None
        rows = resp.json()
        return rows[0] if rows else None

    # ------------------------------------------------------------------
    # Stats & maintenance
    # ------------------------------------------------------------------

    async def _head_count(self, path: str, params: dict[str, str] | None = None) -> int:
        p = dict(params or {})
        p["select"] = "id" if path in ("/users", "/articles", "/delivery_history") else "*"
        resp = await self.client.head(
            path,
            params=p,
            headers={"Prefer": "count=exact"},
        )
        content_range = resp.headers.get("content-range", "")
        if "/" in content_range:
            total = content_range.split("/", 1)[1]
            if total.isdigit():
                return int(total)
        return 0

    async def get_stats(self) -> dict[str, Any]:
        freq_counts: dict[str, int] = {}
        r_freq = await self.client.get(
            "/users",
            params={
                "active": "eq.true",
                "select": "user_preferences!inner(delivery_frequency)",
            },
        )
        if r_freq.status_code == 200:
            for row in r_freq.json():
                prefs = _extract_prefs(row)
                f = str(prefs.get("delivery_frequency") or "morning_0800")
                freq_counts[f] = freq_counts.get(f, 0) + 1

        return {
            "total_users": await self._head_count("/users"),
            "active_users": await self._head_count("/users", {"active": "eq.true"}),
            "paused_users": await self._head_count(
                "/user_preferences", {"delivery_enabled": "eq.false"}
            ),
            "users_per_frequency": freq_counts,
            "articles": await self._head_count("/articles"),
            "article_tags": await self._head_count("/article_tags"),
            "delivery_history": await self._head_count("/delivery_history"),
            "db_size_bytes": 0,
            "feeds_tracked": await self._head_count("/feed_state"),
            "feeds_failing": await self._head_count(
                "/feed_state", {"consecutive_failures": "gt.0"}
            ),
            "last_collector_run": await self.get_app_state("last_collector_run"),
            "last_distributor_run": await self.get_app_state("last_distributor_run"),
        }

    async def cleanup_old_data(self, retention_days: int = RETENTION_DAYS) -> tuple[int, int]:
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
        return "managed-by-supabase"


def _extract_prefs(row: dict[str, Any]) -> dict[str, Any]:
    raw_prefs = row.get("user_preferences")
    return raw_prefs[0] if isinstance(raw_prefs, list) and raw_prefs else (raw_prefs or {})


def _flatten_user_row(row: dict[str, Any]) -> dict[str, Any]:
    prefs = _extract_prefs(row)
    return {
        "telegram_id": int(row["telegram_id"]),
        "username": row.get("username"),
        "first_name": row.get("first_name"),
        "language": row.get("language", DEFAULT_LANGUAGE),
        "timezone": row.get("timezone", DEFAULT_TIMEZONE),
        "active": bool(row.get("active", False)),
        "is_admin": bool(row.get("is_admin", False)),
        "categories": list(prefs.get("categories") or []),
        "countries": list(prefs.get("countries") or []),
        "languages": list(prefs.get("languages") or [DEFAULT_LANGUAGE]),
        "keywords": list(prefs.get("keywords") or []),
        "delivery_frequency": prefs.get("delivery_frequency", DEFAULT_FREQUENCY),
        "delivery_enabled": bool(prefs.get("delivery_enabled", False)),
        "articles_per_digest": int(prefs.get("articles_per_digest") or MAX_ARTICLES_PER_DIGEST),
        "quiet_start": prefs.get("quiet_start"),
        "quiet_end": prefs.get("quiet_end"),
        "last_delivery_at": prefs.get("last_delivery_at"),
    }


def create_database(
    db_path: str,
    database_url: str = "",
    supabase_url: str = "",
    supabase_key: str = "",
) -> Database | PostgresDatabase | SupabaseDatabase:
    """Select Postgres (asyncpg) -> Supabase (PostgREST) -> local SQLite."""
    if database_url:
        logger.info("Using Postgres (asyncpg) backend")
        return PostgresDatabase(database_url)
    if supabase_url and supabase_key:
        logger.info("Using Supabase PostgREST backend (%s)", supabase_url)
        return SupabaseDatabase(supabase_url, supabase_key)
    logger.info("No Postgres/Supabase config found — using local SQLite (%s)", db_path)
    return Database(db_path)
