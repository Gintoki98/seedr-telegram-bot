"""Per-user Seedr authentication.

Flow: Telegram user runs /login → the bot starts an OAuth 2.0 *device* flow
(POST /oauth/device/code), shows the verification URL + short code, and polls
POST /oauth/device/token until the user approves it in their browser (logged
into their own Seedr account). The resulting access + refresh tokens are
stored per Telegram user id and refreshed automatically when they expire.

Storage is a JSON file (users.json) — swap for a database if you outgrow it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Optional

from seedr_api import SeedrClient, SeedrError

log = logging.getLogger("seedr-auth")

TOKEN_STORE = Path(os.environ.get("TOKEN_STORE", "users.json"))

SCOPES = (
    "profile account.read settings.read "
    "files.read files.write tasks.read tasks.write archives.manage"
)


class TokenStore:
    """Tiny JSON-backed store: {telegram_user_id: token_dict}."""

    def __init__(self, path: Path = TOKEN_STORE):
        self.path = path
        self._lock = asyncio.Lock()

    def _read(self) -> dict:
        if not self.path.exists():
            return {}
        try:
            return json.loads(self.path.read_text())
        except Exception:
            return {}

    async def get(self, tg_id: int) -> Optional[dict]:
        async with self._lock:
            return self._read().get(str(tg_id))

    async def set(self, tg_id: int, data: dict) -> None:
        async with self._lock:
            store = self._read()
            store[str(tg_id)] = data
            self._write(store)

    async def remove(self, tg_id: int) -> None:
        async with self._lock:
            store = self._read()
            store.pop(str(tg_id), None)
            self._write(store)

    def _write(self, store: dict) -> None:
        fd, tmp = tempfile.mkstemp(dir=str(self.path.parent), suffix=".tmp")
        with os.fdopen(fd, "w") as fh:
            json.dump(store, fh)
        os.replace(tmp, self.path)


class SeedrAuth:
    """Device-flow login + token refresh for the bot's users."""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        store: Optional[TokenStore] = None,
    ):
        self.client_id = client_id
        self.client_secret = client_secret
        self.store = store or TokenStore()
        self._clients: dict[int, SeedrClient] = {}
        self._refresh_locks: dict[int, asyncio.Lock] = {}

    def _lock(self, tg_id: int) -> asyncio.Lock:
        if tg_id not in self._refresh_locks:
            self._refresh_locks[tg_id] = asyncio.Lock()
        return self._refresh_locks[tg_id]

    # ------------------------------------------------------------- oauth

    async def start_device_flow(self) -> dict:
        """Request a device code. Returns the flow state to show the user."""
        from aiohttp import ClientSession

        async with ClientSession() as s:
            async with s.post(
                "https://v2.seedr.cc/api/v0.1/p/oauth/device/code",
                data={"client_id": self.client_id, "scope": SCOPES},
            ) as r:
                data = await r.json(content_type=None)
                if r.status != 200:
                    raise SeedrError(r.status, str(data)[:200], data)
        return {
            "device_code": data["device_code"],
            "user_code": data["user_code"],
            "verification_uri": data["verification_uri"],
            "verification_uri_complete": data.get(
                "verification_uri_complete",
                f"{data['verification_uri']}?code={data['user_code']}",
            ),
            "interval": data.get("interval", 5),
            "expires_in": data.get("expires_in", 1800),
        }

    async def poll_for_token(
        self, device_code: str, *, interval: int = 5, timeout: int = 1800
    ) -> dict:
        """Poll the token endpoint until the user approves, denies, or it expires."""
        from aiohttp import ClientSession

        deadline = time.monotonic() + timeout
        async with ClientSession() as s:
            while time.monotonic() < deadline:
                await asyncio.sleep(interval)
                async with s.post(
                    "https://v2.seedr.cc/api/v0.1/p/oauth/token",
                    data={
                        "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                        "device_code": device_code,
                        "client_id": self.client_id,
                    },
                ) as r:
                    data = await r.json(content_type=None)
                    if r.status == 200:
                        return data
                    error = (data or {}).get("error") or (data or {}).get("reason_phrase", "")
                    if error == "authorization_pending":
                        continue
                    if error == "slow_down":
                        interval += 5
                        continue
                    if error == "expired_token":
                        raise SeedrError(400, "The login code expired.")
                    if error == "access_denied":
                        raise SeedrError(400, "Access was denied.")
                    raise SeedrError(r.status, f"{error or data}")
        raise SeedrError(400, "Login timed out.")

    async def _token_request(self, data: dict) -> dict:
        from aiohttp import ClientSession

        async with ClientSession() as s:
            async with s.post(
                "https://v2.seedr.cc/api/v0.1/p/oauth/token", data=data
            ) as r:
                body = await r.json(content_type=None)
                if r.status != 200:
                    raise SeedrError(
                        r.status,
                        (body or {}).get("error") or (body or {}).get("reason_phrase") or str(body)[:200],
                        body,
                    )
                return body

    async def refresh(self, tg_id: int) -> str:
        """Refresh the stored token for a user; returns the new access token.

        Seedr rotates refresh tokens on every use: replaying an old one revokes
        the whole token family, so refreshing is serialized per user and a
        rejected refresh drops the stored row (the user must /login again).
        """
        async with self._lock(tg_id):
            entry = await self.store.get(tg_id)
            refresh_token = (entry or {}).get("refresh_token")
            if not refresh_token:
                raise SeedrError(401, "not_logged_in")
            try:
                data = await self._token_request(
                    {
                        "grant_type": "refresh_token",
                        "refresh_token": refresh_token,
                        "client_id": self.client_id,
                    }
                )
            except SeedrError as exc:
                # dead/rotated token: forget it so /login is offered again
                await self.store.remove(tg_id)
                self._clients.pop(tg_id, None)
                raise SeedrError(
                    exc.status,
                    "Your Seedr session expired — send /login to reconnect.",
                    exc.payload,
                ) from exc
            entry.update(data)
            entry["obtained_at"] = time.time()
            await self.store.set(tg_id, entry)
            # clients are bound to the token *provider*, not a static token, so a
            # refresh needs no client replacement — every request re-reads it
            return data["access_token"]

    async def revoke(self, tg_id: int) -> None:
        """Revoke the user's token server-side and forget them locally."""
        entry = await self.store.get(tg_id)
        token = (entry or {}).get("refresh_token") or (entry or {}).get("access_token")
        await self._revoke_token(token)
        await self.store.remove(tg_id)
        self._clients.pop(tg_id, None)

    async def _revoke_token(self, token: Optional[str]) -> None:
        if not token:
            return
        from aiohttp import ClientSession

        async with ClientSession() as s:
            await s.post(
                "https://v2.seedr.cc/api/v0.1/p/oauth/token/revoke_rfc7009",
                data={"token": token, "client_id": self.client_id},
            )

    # ------------------------------------------------------------- use

    async def is_logged_in(self, tg_id: int) -> bool:
        entry = await self.store.get(tg_id)
        return bool(entry and (entry.get("access_token") or entry.get("refresh_token")))

    async def access_token(self, tg_id: int) -> Optional[str]:
        """Current access token for a user, refreshing when (nearly) expired.

        Raises SeedrError when the refresh fails (the row is dropped by
        refresh()), so callers can tell "not logged in" from "session dead".
        """
        entry = await self.store.get(tg_id)
        if not entry:
            return None
        expires_in = entry.get("expires_in", 3600)
        obtained_at = entry.get("obtained_at", 0)
        if time.time() >= obtained_at + expires_in - 120:
            return await self.refresh(tg_id)
        return entry.get("access_token")

    async def client_for(self, tg_id: int) -> Optional[SeedrClient]:
        """A SeedrClient bound to this Telegram user (refreshes automatically)."""
        entry = await self.store.get(tg_id)
        if not entry:
            return None
        if tg_id not in self._clients:
            self._clients[tg_id] = SeedrClient(
                token_provider=lambda: self.access_token(tg_id)
            )
        return self._clients[tg_id]

    async def close(self) -> None:
        for client in self._clients.values():
            await client.close()
        self._clients.clear()