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

    async def import_json_store(self, path: Path) -> int:
        """One-time migration from the legacy users.json file."""
        if not path.exists():
            return 0
        try:
            store = json.loads(path.read_text())
        except Exception:
            return 0
        count = 0
        for tg_id, entry in store.items():
            try:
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