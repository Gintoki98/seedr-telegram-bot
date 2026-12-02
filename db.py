"""PostgreSQL storage for per-user Seedr tokens.

Set DATABASE_URL (e.g. postgres://user:pass@host:5432/dbname) and the bot
stores each Telegram user's OAuth tokens in Postgres instead of a local
JSON file — so logins survive redeploys on Coolify.

If DATABASE_URL is unset, the JSON store in auth.py is used instead.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Optional

import asyncpg

log = logging.getLogger("seedr-db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_users (
    tg_id         BIGINT PRIMARY KEY,
    access_token  TEXT NOT NULL DEFAULT '',
    refresh_token TEXT NOT NULL DEFAULT '',
    expires_in    INTEGER NOT NULL DEFAULT 3600,
    scope         TEXT NOT NULL DEFAULT '',
    obtained_at   DOUBLE PRECISION NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS rss_rules (
    id           SERIAL PRIMARY KEY,
    tg_id        BIGINT NOT NULL,
    encoder      TEXT NOT NULL,
    title        TEXT NOT NULL DEFAULT '',
    target_chat  TEXT NOT NULL,
    target_name  TEXT NOT NULL DEFAULT '',
    created_at   DOUBLE PRECISION NOT NULL,
    UNIQUE (tg_id, encoder, title, target_chat)
);

-- One row per matched release; the UNIQUE(tg_id, guid) key doubles as the
-- "already seen" marker, so no separate seen-items table is needed. Done and
-- errored rows are kept as history (viewable via /rss).
CREATE TABLE IF NOT EXISTS rss_queue (
    id             SERIAL PRIMARY KEY,
    tg_id          BIGINT NOT NULL,
    rule_id        INTEGER,
    guid           TEXT NOT NULL,
    title          TEXT NOT NULL,
    torrent_url    TEXT NOT NULL,
    size_bytes     BIGINT NOT NULL DEFAULT 0,
    status         TEXT NOT NULL DEFAULT 'pending',
    target_chat    TEXT NOT NULL DEFAULT '',
    seedr_task_id  TEXT,
    error_message  TEXT,
    added_at       DOUBLE PRECISION NOT NULL,
    updated_at     DOUBLE PRECISION NOT NULL,
    UNIQUE (tg_id, guid)
);
CREATE INDEX IF NOT EXISTS rss_queue_tg_status_idx ON rss_queue (tg_id, status);

-- Per-user RSS preferences (currently: the default upload channel).
CREATE TABLE IF NOT EXISTS rss_settings (
    tg_id               BIGINT PRIMARY KEY,
    default_target      TEXT NOT NULL DEFAULT '',
    default_target_name TEXT NOT NULL DEFAULT '',
    updated_at          DOUBLE PRECISION NOT NULL
);
"""


class Database:
    """Connection pool + schema; also exposes the token CRUD the auth layer needs."""

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: Optional[asyncpg.Pool] = None

    async def connect(self) -> None:
        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=10)
        await self.init_schema()
        log.info("Postgres connected (%s)", self.dsn.split("@")[-1])

    async def init_schema(self) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(SCHEMA)

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()

    # store interface: same method names as auth.TokenStore
    # ------------------------------------------------------------ tokens

    async def get(self, tg_id: int) -> Optional[dict]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM bot_users WHERE tg_id = $1", tg_id)
        return dict(row) if row else None

    async def set(self, tg_id: int, data: dict) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO bot_users (tg_id, access_token, refresh_token, expires_in, scope, obtained_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (tg_id) DO UPDATE SET
                    access_token = EXCLUDED.access_token,
                    refresh_token = EXCLUDED.refresh_token,
                    expires_in = EXCLUDED.expires_in,
                    scope = EXCLUDED.scope,
                    obtained_at = EXCLUDED.obtained_at
                """,
                tg_id,
                data.get("access_token", ""),
                data.get("refresh_token", ""),
                int(data.get("expires_in", 3600)),
                data.get("scope", ""),
                float(data.get("obtained_at", 0)),
            )

    async def remove(self, tg_id: int) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute("DELETE FROM bot_users WHERE tg_id = $1", tg_id)

    # ----------------------------------------------------------------- rss

    async def add_rule(
        self,
        tg_id: int,
        encoder: str,
        title: str,
        target_chat: str,
        target_name: str = "",
    ) -> Optional[int]:
        """Returns the new rule id, or None if that exact rule already exists."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO rss_rules (tg_id, encoder, title, target_chat, target_name, created_at)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (tg_id, encoder, title, target_chat) DO NOTHING
                RETURNING id
                """,
                tg_id,
                encoder.strip(),
                title.strip(),
                target_chat,
                target_name,
                time.time(),
            )
        return row["id"] if row else None

    async def remove_rule(self, tg_id: int, rule_id: int) -> bool:
        async with self.pool.acquire() as conn:
            result = await conn.execute(
                "DELETE FROM rss_rules WHERE tg_id = $1 AND id = $2", tg_id, rule_id
            )
        return result.endswith("1")

    async def list_rules(self, tg_id: int) -> list[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM rss_rules WHERE tg_id = $1 ORDER BY id", tg_id
            )
        return [dict(r) for r in rows]

    async def list_all_rules(self) -> list[dict]:
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM rss_rules ORDER BY id")
        return [dict(r) for r in rows]

    async def enqueue_item(
        self,
        tg_id: int,
        rule_id: Optional[int],
        guid: str,
        title: str,
        torrent_url: str,
        size_bytes: int,
        target_chat: str,
    ) -> Optional[int]:
        """Queue a matched release. None = already queued (UNIQUE tg_id+guid)."""
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO rss_queue
                    (tg_id, rule_id, guid, title, torrent_url, size_bytes, status,
                     target_chat, added_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, $8, $8)
                ON CONFLICT (tg_id, guid) DO NOTHING
                RETURNING id
                """,
                tg_id,
                rule_id,
                guid,
                title,
                torrent_url,
                size_bytes,
                target_chat,
                time.time(),
            )
        return row["id"] if row else None

    async def get_item(self, item_id: int) -> Optional[dict]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM rss_queue WHERE id = $1", item_id)
        return dict(row) if row else None

    async def get_pending_items(self) -> list[dict]:
        """Rows that a restart should (re)start: everything not done/errored.
        Safe at startup (no worker exists yet) and for users whose worker
        task is dead (the reconcile loop's guard)."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM rss_queue WHERE status NOT IN ('done', 'error') ORDER BY added_at"
            )
        return [dict(r) for r in rows]

    async def get_user_items(self, tg_id: int) -> list[dict]:
        """Non-terminal items plus the most recent history, for /rss."""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM rss_queue WHERE tg_id = $1
                ORDER BY (status IN ('done', 'error')) ASC, updated_at DESC
                LIMIT 40
                """,
                tg_id,
            )
        return [dict(r) for r in rows]

    async def update_item_status(
        self,
        item_id: int,
        status: str,
        *,
        error_message: Optional[str] = None,
        seedr_task_id: Optional[str] = None,
    ) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                UPDATE rss_queue
                SET status = $2,
                    error_message = $3,
                    seedr_task_id = COALESCE($4, seedr_task_id),
                    updated_at = $5
                WHERE id = $1
                """,
                item_id,
                status,
                error_message,
                str(seedr_task_id) if seedr_task_id is not None else None,
                time.time(),
            )

    # -------------------------------------------------------------- rss settings

    async def get_settings(self, tg_id: int) -> Optional[dict]:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM rss_settings WHERE tg_id = $1", tg_id)
        return dict(row) if row else None

    async def set_default_target(self, tg_id: int, target: str, name: str = "") -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO rss_settings (tg_id, default_target, default_target_name, updated_at)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (tg_id) DO UPDATE SET
                    default_target = EXCLUDED.default_target,
                    default_target_name = EXCLUDED.default_target_name,
                    updated_at = EXCLUDED.updated_at
                """,
                tg_id,
                target,
                name,
                time.time(),
            )

    async def clear_default_target(self, tg_id: int) -> None:
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE rss_settings SET default_target = '', default_target_name = '',"
                " updated_at = $2 WHERE tg_id = $1",
                tg_id,
                time.time(),
            )

    async def import_json_store(self, path: Path) -> int:
        """One-time migration from the legacy users.json file.

        Imports ONLY users that don't exist yet: Seedr rotates refresh tokens,
        so overwriting a live row with an old snapshot would replay a used
        refresh token and get the whole token family revoked.
        """
        if not path.exists():
            return 0
        try:
            store = json.loads(path.read_text())
        except Exception:
            return 0
        count = 0
        for tg_id, entry in store.items():
            try:
                if await self.get(int(tg_id)) is not None:
                    continue
                await self.set(int(tg_id), entry)
                count += 1
            except (ValueError, TypeError):
                continue
        if count:
            log.info("Imported %d user(s) from %s", count, path)
        return count


async def build_store() -> "object":
    """Return a token store: Postgres when DATABASE_URL is set, else JSON."""
    dsn = os.environ.get("DATABASE_URL", "").strip()
    if dsn:
        db = Database(dsn)
        await db.connect()
        await db.import_json_store(Path(os.environ.get("TOKEN_STORE", "users.json")))
        return db
    from auth import TokenStore

    return TokenStore(Path(os.environ.get("TOKEN_STORE", "users.json")))