"""Async client for the Seedr cloud API (v2.seedr.cc/api/v0.1/p).

Verified against the live API:
  - Personal Access Token auth via `Authorization: Bearer <PAT>`
  - Add magnets, list/poll tasks, browse folders, download files, ZIP folders
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import quote

import aiohttp

BASE_URL = "https://v2.seedr.cc/api/v0.1/p"

# Task states returned by GET /tasks/{id}
TASK_FINISHED = "finished"
TASK_ERROR = "error"


class SeedrError(Exception):
    """Raised when the Seedr API returns a non-2xx response."""

    def __init__(self, status: int, reason: str, payload: Any = None):
        self.status = status
        self.reason = reason
        self.payload = payload
        super().__init__(f"Seedr API error {status}: {reason}")


@dataclass
class SeedrFile:
    id: int
    name: str
    size: int
    folder_id: int
    is_video: bool = False
    is_audio: bool = False
    last_update: str = ""

    @property
    def is_media(self) -> bool:
        return self.is_video or self.is_audio


@dataclass
class SeedrFolder:
    id: int
    name: str
    size: int
    last_update: str = ""


@dataclass
class SeedrTask:
    id: int
    name: str
    state: str          # queued | downloading | finished | error | ...
    progress: int       # 0-100
    size: int = 0
    error: Optional[str] = None
    folder_id: Optional[int] = None
    folder_created_id: Optional[int] = None
    raw: dict = field(default_factory=dict)

    @property
    def done(self) -> bool:
        return self.state in (TASK_FINISHED, TASK_ERROR)

    @property
    def folder(self) -> Optional[int]:
        """Folder the torrent's contents landed in (folder_created_id is the
        freshly created one; fall back to the parent folder id)."""
        return self.folder_created_id or self.folder_id


class SeedrClient:
    """Async Seedr API client.

    Either a static token (PAT) or a `token_provider` coroutine returning a
    current access token — the provider is called per request, which lets the
    caller refresh OAuth tokens transparently.
    """

    def __init__(
        self,
        token: Optional[str] = None,
        *,
        token_provider: Optional[Callable[[], Awaitable[str]]] = None,
        session: Optional[aiohttp.ClientSession] = None,
    ):
        self.token = token
        self.token_provider = token_provider
        self._session = session
        self._owns_session = session is None

    async def __aenter__(self) -> "SeedrClient":
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def close(self) -> None:
        if self._session and self._owns_session:
            await self._session.close()

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    # ------------------------------------------------------------- helpers

    async def auth_headers(self) -> dict:
        if self.token_provider is not None:
            token = await self.token_provider()
            return {"Authorization": f"Bearer {token}"} if token else {}
        return {"Authorization": f"Bearer {self.token}"} if self.token else {}

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        data: Any = None,
        params: Optional[dict] = None,
        expect: tuple = (200, 201, 204),
    ) -> Any:
        headers = await self.auth_headers()
        async with self.session.request(
            method, BASE_URL + path, json=json, data=data, params=params, headers=headers
        ) as resp:
            text = await resp.text()
            if resp.status not in expect:
                try:
                    payload = await resp.json()
                except Exception:
                    payload = text[:300]
                reason = payload.get("reason_phrase", text[:200]) if isinstance(payload, dict) else text[:200]
                raise SeedrError(resp.status, reason, payload)
            if not text:
                return {}
            return await resp.json(content_type=None)

    # ------------------------------------------------------------- account

    async def get_user(self) -> dict:
        """Profile + account/quota info."""
        return await self._request("GET", "/user")

    async def get_quota(self) -> dict:
        data = await self.get_user()
        storage = data.get("account", {}).get("storage", {})
        return {
            "used": storage.get("used", 0),
            "limit": storage.get("limit", 0),
            "premium": data.get("account", {}).get("is_premium", False),
            "max_torrents": data.get("account", {}).get("features", {}).get("max_torrents"),
        }

    # ---------------------------------------------------------------- tasks

    async def add_magnet(self, magnet: str) -> dict:
        """Add a magnet link. Returns the raw response (has user_torrent_id)."""
        return await self._request("POST", "/tasks", data={"magnet": magnet})

    async def add_torrent_file(self, filename: str, content: bytes) -> dict:
        """Upload a .torrent. The multipart field must be named `file` — the
        obvious `torrent` name is rejected with no_torrent_passed."""
        form = aiohttp.FormData()
        form.add_field("file", content, filename=filename, content_type="application/x-bittorrent")
        return await self._request("POST", "/tasks", data=form)

    async def list_tasks(self) -> list[SeedrTask]:
        data = await self._request("GET", "/tasks")
        return [self._parse_task(t) for t in data.get("tasks", [])]

    async def get_task(self, task_id: int | str) -> SeedrTask:
        data = await self._request("GET", f"/tasks/{task_id}")
        return self._parse_task(data.get("task", data))

    async def get_task_contents(self, task_id: int | str) -> dict:
        """Files produced by a (finished) task."""
        return await self._request("GET", f"/tasks/{task_id}/contents")

    async def find_task_by_hash(self, torrent_hash: str) -> Optional[SeedrTask]:
        """Locate a task by torrent hash (used when a task id 404s)."""
        if not torrent_hash:
            return None
        for t in await self.list_tasks():
            payload = (t.raw or {}).get("torrent_payload") or {}
            if payload.get("hash") == torrent_hash or (t.raw or {}).get("hash") == torrent_hash:
                return t
        return None

    async def delete_task(self, task_id: int | str) -> dict:
        return await self._request("DELETE", f"/tasks/{task_id}", expect=(200, 204))

    async def delete_file(self, file_id: int | str) -> dict:
        return await self._request("DELETE", f"/fs/file/{file_id}", expect=(200, 204))

    async def delete_folder(self, folder_id: int | str) -> dict:
        return await self._request("DELETE", f"/fs/folder/{folder_id}", expect=(200, 204))

    async def wait_for_task(
        self,
        task_id: int | str,
        *,
        timeout: float = 600,
        poll_interval: float = 4.0,
        on_update: Optional[Callable[[SeedrTask], Awaitable[None]]] = None,
    ) -> SeedrTask:
        """Poll a task until it finishes or errors."""
        deadline = time.monotonic() + timeout
        task = await self.get_task(task_id)
        while not task.done:
            if time.monotonic() > deadline:
                return task
            await asyncio.sleep(poll_interval)
            try:
                task = await self.get_task(task_id)
            except SeedrError:
                continue
            if on_update:
                await on_update(task)
        return task

    @staticmethod
    def _parse_task(t: dict) -> SeedrTask:
        return SeedrTask(
            id=t.get("id"),
            name=t.get("name", "?"),
            state=t.get("state", "?"),
            progress=t.get("progress", 0) or 0,
            size=t.get("size", 0) or 0,
            error=t.get("error") or t.get("error_detail"),
            folder_id=t.get("folder_id"),
            folder_created_id=t.get("folder_created_id"),
            raw=t,
        )

    # ---------------------------------------------------------------- files

    async def get_root(self) -> dict:
        return await self._request("GET", "/fs/root")

    async def list_root(self) -> tuple[list[SeedrFolder], list[SeedrFile]]:
        return await self._list("/fs/root/contents")

    async def list_folder(self, folder_id: int | str) -> tuple[list[SeedrFolder], list[SeedrFile]]:
        return await self._list(f"/fs/folder/{folder_id}/contents")

    async def get_folder(self, folder_id: int | str) -> dict:
        """Folder metadata (path, size, parent)."""
        return await self._request("GET", f"/fs/folder/{folder_id}")

    async def get_file(self, file_id: int | str) -> dict:
        """File metadata (name, size, is_video, is_available, ...)."""
        return await self._request("GET", f"/fs/file/{file_id}")

    def make_file(self, data: dict) -> SeedrFile:
        return SeedrFile(
            id=data["id"],
            name=data.get("name", str(data["id"])),
            size=data.get("size", 0) or 0,
            folder_id=data.get("folder_id"),
            is_video=data.get("is_video", False),
            is_audio=data.get("is_audio", False),
            last_update=data.get("last_update", ""),
        )

    async def _list(self, path: str) -> tuple[list[SeedrFolder], list[SeedrFile]]:
        data = await self._request("GET", path)
        folders = [
            SeedrFolder(
                id=f["id"],
                name=f.get("path", f"folder {f['id']}"),
                size=f.get("size", 0),
                last_update=f.get("last_update", ""),
            )
            for f in data.get("folders", [])
        ]
        files = [
            SeedrFile(
                id=f["id"],
                name=f.get("name", f"file {f['id']}"),
                size=f.get("size", 0),
                folder_id=f.get("folder_id"),
                is_video=f.get("is_video", False),
                is_audio=f.get("is_audio", False),
                last_update=f.get("last_update", ""),
            )
            for f in data.get("files", [])
        ]
        return folders, files

    # ------------------------------------------------------------- download

    async def file_download_url(self, file_id: int | str) -> tuple[str, str]:
        """Signed temporary URL + suggested filename for a file."""
        data = await self._request("GET", f"/download/file/{file_id}/url")
        return data["url"], data.get("name", str(file_id))

    async def create_archive(self, folder_ids: list[int]) -> str:
        """Create a ZIP of one or more folders; returns a signed download URL.

        Item format is strictly {"id": <id>, "type": "folder"|"file"}}
        (bare ids or {"folder_id": ...} silently fail later server-side).
        """
        items = [{"id": fid, "type": "folder"} for fid in folder_ids]
        data = await self._request(
            "PUT", f"/download/archive/init/{uuid_str()}", json={"archive_arr": items}
        )
        return data["url"]

    async def download_url(
        self,
        url: str,
        dest: str,
        *,
        headers: Optional[dict] = None,
        on_progress: Optional[Callable[[int, Optional[int]], Awaitable[None]]] = None,
        chunk_size: int = 256 * 1024,
    ) -> str:
        """Stream `url` into `dest`, reporting (downloaded, total) via callback."""
        hdrs = headers if headers is not None else await self.auth_headers()
        downloaded = 0
        async with self.session.get(
            url, headers=hdrs, timeout=aiohttp.ClientTimeout(total=None, sock_read=120)
        ) as resp:
            if resp.status != 200:
                body = (await resp.text())[:200]
                raise SeedrError(resp.status, f"download failed: {body}")
            total = resp.content_length
            with open(dest, "wb") as fh:
                async for chunk in resp.content.iter_chunked(chunk_size):
                    fh.write(chunk)
                    downloaded += len(chunk)
                    if on_progress:
                        await on_progress(downloaded, total)
        return dest


def uuid_str() -> str:
    import uuid

    return str(uuid.uuid4())


def human_size(n: Optional[int]) -> str:
    if n is None:
        return "?"
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def progress_bar(percent: int, width: int = 10) -> str:
    filled = round(percent / 100 * width)
    return "█" * filled + "░" * (width - filled)