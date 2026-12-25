"""RSS auto-download worker: Seedr -> local temp -> Telegram -> cleanup.

One queue and one serial worker per user (free Seedr accounts allow a single
active torrent). For each queued release:

  1. wait until the user has connected a Seedr account (/login) — no error
  2. wait until the account has room for the release (+ safety margin)
  3. fetch the .torrent from the RSS link and add it to Seedr (retrying on
     free-plan queue-full 413s)
  4. wait for the task to finish (bounded by RSS_TASK_TIMEOUT_SECONDS)
  5. for each resulting file: stream it to a temp file, upload it to the
     rule's target chat, then delete it from Seedr (frees space for the next)
  6. delete the emptied folder + the task, mark the item done

Any failure marks the item `error` with a reason and DMs the rule owner.
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
import uuid
from pathlib import Path
from typing import Dict, Optional

import aiohttp

from seedr_api import SeedrError, human_size, progress_bar

logger = logging.getLogger("seedr-rss-worker")

USER_AGENT = "Mozilla/5.0 (compatible; SeedrRssBot/1.0; +https://github.com/Gintoki98/seedr-telegram-bot)"

_INVALID_CHARS_RE = re.compile(r'[\\/:*?"<>|]')
MAX_TG_BYTES = 2 * 1024**3  # MTProto bot upload ceiling (4 GB with Premium)
EDIT_INTERVAL = 4.0

# Seedr sometimes answers a generic 500 (or 429/503) when the service is busy,
# especially when several users add the same release around the same RSS poll.
# These are worth retrying with backoff instead of failing the item outright.
TRANSIENT_SEEDR_STATUSES = frozenset({408, 409, 425, 429, 500, 502, 503, 504})
SEEDR_RETRY_ATTEMPTS = 8


def safe_name(name: str, limit: int = 80) -> str:
    name = _INVALID_CHARS_RE.sub("_", name).strip() or "file"
    return name[:limit]


def pretty_filename(name: str, fallback: str = "file") -> str:
    """A display filename for Telegram uploads.

    Keeps the release's real name intact — spaces, brackets, hashes and all —
    while stripping anything that would be unsafe as a single path component.
    Very long names are shortened by UTF-8 bytes, preserving the extension.
    """
    name = str(name or "").replace("\\", "/").rsplit("/", 1)[-1].strip()
    name = re.sub(r"[\x00-\x1f\x7f]+", " ", name)
    name = _INVALID_CHARS_RE.sub("_", name).strip().rstrip(". ")
    if not name:
        return fallback

    max_bytes = 200
    if len(name.encode("utf-8")) <= max_bytes:
        return name

    stem, dot, ext = name.rpartition(".")
    if not dot or not stem or len(ext.encode("utf-8")) > 32:
        stem, ext = name, ""
    else:
        ext = dot + ext
    budget = max(0, max_bytes - len(ext.encode("utf-8")))
    stem = stem.encode("utf-8")[:budget].decode("utf-8", errors="ignore").rstrip(". ")
    return f"{stem or fallback}{ext}"


def to_chat_id(value) -> object:
    """Telethon treats an all-digit string as a phone number; force chat ids to int."""
    if isinstance(value, int):
        return value
    v = str(value).strip()
    return int(v) if v.lstrip("-").isdigit() else v


class Throttler:
    def __init__(self, interval: float = EDIT_INTERVAL):
        self.interval = interval
        self._last = 0.0

    async def maybe(self, msg, text: str):
        now = time.monotonic()
        if now - self._last >= self.interval:
            self._last = now
            try:
                await msg.edit(text, parse_mode="html", link_preview=False)
            except Exception as exc:  # noqa: BLE001
                logger.debug("edit failed: %s", exc)


class RssQueueManager:
    """Owns one queue + worker task per user and keeps them alive."""

    def __init__(self, db, telegram_client, auth, download_dir: Path, config):
        self.db = db
        self.client = telegram_client
        self.auth = auth
        self.download_dir = download_dir
        self.config = config
        self.queues: Dict[int, asyncio.Queue] = {}
        self.tasks: Dict[int, asyncio.Task] = {}
        # Serialize torrent-add calls across all users: releasing one item per
        # account is fine, but a burst of simultaneous adds for the same new
        # episode is the pattern most likely to trip Seedr 429/500 responses.
        self._add_slot = asyncio.Semaphore(1)

    # ------------------------------------------------------------ lifecycle

    def ensure_user(self, tg_id: int) -> asyncio.Queue:
        if tg_id not in self.queues:
            self.queues[tg_id] = asyncio.Queue()
            self.tasks[tg_id] = asyncio.create_task(
                self._worker_loop(tg_id), name=f"rss-worker-{tg_id}"
            )
            logger.info("RSS worker started for user %s", tg_id)
        return self.queues[tg_id]

    async def enqueue(self, tg_id: int, item_id: int) -> None:
        await self.ensure_user(tg_id).put(item_id)

    async def requeue_pending(self) -> None:
        for item in await self.db.get_pending_items():
            await self.enqueue(item["tg_id"], item["id"])

    async def reconcile_loop(self, stop_event: asyncio.Event, interval: int = 300) -> None:
        """Self-healing: re-enqueue items whose worker task died with the process."""
        while not stop_event.is_set():
            try:
                for item in await self.db.get_pending_items():
                    tg_id = item["tg_id"]
                    task = self.tasks.get(tg_id)
                    if task is None or task.done():
                        await self.enqueue(tg_id, item["id"])
                        logger.info("Reconciled pending item %s for user %s", item["id"], tg_id)
            except Exception:
                logger.exception("RSS reconcile failed")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def shutdown(self) -> None:
        for task in self.tasks.values():
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)

    # ------------------------------------------------------------ seedr retry

    @staticmethod
    def _is_transient_seedr_error(exc: BaseException) -> bool:
        if isinstance(exc, SeedrError):
            return exc.status in TRANSIENT_SEEDR_STATUSES
        return isinstance(exc, (OSError, aiohttp.ClientError))

    async def _retry_seedr_call(self, label: str, factory, item_id: int | None = None, attempts: int = 4):
        """Await ``factory()`` retrying transient Seedr/network failures."""
        attempt = 0
        while True:
            try:
                return await factory()
            except (SeedrError, OSError, aiohttp.ClientError) as exc:
                if isinstance(exc, SeedrError) and exc.status not in TRANSIENT_SEEDR_STATUSES:
                    raise
                attempt += 1
                if attempt >= attempts:
                    raise
                delay = min(300, 10 * (2 ** (attempt - 1))) + random.uniform(0, 3)
                logger.warning(
                    "Seedr %s failed (attempt %s/%s): %s — retrying in %.0fs",
                    label, attempt, attempts, exc, delay,
                )
                if item_id is not None:
                    try:
                        await self.db.update_item_status(item_id, "retrying_seedr")
                    except Exception:
                        logger.debug("Could not mark item %s as retrying_seedr", item_id)
                await asyncio.sleep(delay)

    def _get_add_slot(self) -> asyncio.Semaphore:
        slot = getattr(self, "_add_slot", None)
        if slot is None:
            slot = asyncio.Semaphore(1)
            self._add_slot = slot
        return slot

    # --------------------------------------------------------------- worker

    async def _worker_loop(self, tg_id: int) -> None:
        queue = self.queues[tg_id]
        while True:
            try:
                item_id = await asyncio.wait_for(queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            try:
                await self._process_item(item_id)
            except Exception:
                logger.exception("Unhandled error processing RSS item %s", item_id)
            finally:
                queue.task_done()

    async def _process_item(self, item_id: int) -> None:
        from db import Database  # local import to avoid a cycle at module load

        if not isinstance(self.db, Database):  # pragma: no cover - defensive
            return
        item = await self.db.get_item(item_id)
        if item is None or item["status"] in ("done", "error"):
            return

        tg_id = item["tg_id"]
        title = item["title"]
        logger.info("Processing RSS item %s (user %s): %s", item_id, tg_id, title)

        try:
            # 1) the user's own Seedr account
            while not await self.auth.is_logged_in(tg_id):
                await self.db.update_item_status(item_id, "waiting_login")
                logger.info("Item %s waiting for user %s to /login", item_id, tg_id)
                await asyncio.sleep(30)
            sc = await self.auth.client_for(tg_id)
            if sc is None:
                raise SeedrError(401, "Your Seedr account is not connected (use /login).")

            # 2) room in the account
            await self.db.update_item_status(item_id, "waiting_space")
            await self._wait_for_space(sc, item["size_bytes"], item_id)

            # 3) add the torrent to Seedr (magnet link or .torrent file)
            await self.db.update_item_status(item_id, "adding_torrent")
            source = item["torrent_url"]
            files = None
            task = None
            task_id = None
            if source.startswith("magnet:"):
                res = await self._add_source_with_retry(sc, source, "magnet", item_id)
            else:
                torrent_bytes = await self._download_torrent(source)
                res = await self._add_source_with_retry(sc, torrent_bytes, "torrent", item_id)
            task_id = res.get("user_torrent_id") or res.get("id")
            await self.db.update_item_status(item_id, "downloading_seedr", seedr_task_id=task_id)

            if res.get("already_added") and res.get("folder_id"):
                # the release is already in the account (possibly with its task
                # since deleted) — deliver straight from its folder
                logger.info("Item %s already in Seedr (folder %s); skipping task tracking",
                            item_id, res["folder_id"])
                _, files = await self._retry_seedr_call(
                    "folder listing",
                    lambda: sc.list_folder(res["folder_id"]),
                    item_id=item_id,
                )
                files = [
                    {"id": f.id, "name": f.name, "size": f.size,
                     "is_video": f.is_video, "is_audio": f.is_audio}
                    for f in files
                ]
                already_added_folder = res["folder_id"]
            else:
                # 4) wait for Seedr to finish downloading
                try:
                    task = await self._retry_seedr_call(
                        "task polling",
                        lambda: sc.wait_for_task(
                            task_id, timeout=self.config.task_timeout, poll_interval=20
                        ),
                        item_id=item_id,
                    )
                except SeedrError as exc:
                    if exc.status != 404:
                        raise
                    # the task row vanished (reaped/merged) but the torrent may
                    # have completed — find its task again by hash
                    logger.warning("Task %s returned 404; looking it up by hash", task_id)
                    task = await sc.find_task_by_hash(res.get("torrent_hash") or "")
                    if task is None:
                        raise SeedrError(
                            404, "Seedr lost the task before it finished (no task with that hash)"
                        ) from exc
                if task.state == "error":
                    raise SeedrError(400, task.error or "the torrent failed in Seedr")
                files = await self._task_files(sc, task)
                already_added_folder = None

            if not files:
                raise SeedrError(400, "the release produced no files in Seedr")

            # 5) deliver each file, then delete it from Seedr
            deliver_folder = already_added_folder or (task.folder if task else None)
            for f in files:
                await self.db.update_item_status(item_id, "uploading_telegram")
                await self._deliver(sc, item, f, deliver_folder)
                try:
                    await sc.delete_file(f["id"])
                    logger.info("Deleted file %s from Seedr (space freed)", f["id"])
                except SeedrError:
                    logger.warning("Could not delete file %s from Seedr", f["id"])

            # 6) clean up the folder + the task itself
            folder_id = already_added_folder or (task.folder if task else None)
            if folder_id:
                try:
                    await sc.delete_folder(folder_id)
                    logger.info("Deleted folder %s from Seedr", folder_id)
                except SeedrError:
                    logger.debug("Could not delete folder %s", folder_id)
            if task_id and not already_added_folder:
                try:
                    await sc.delete_task(task_id)
                except SeedrError:
                    logger.debug("Could not delete task %s", task_id)

            await self.db.update_item_status(item_id, "done")
            logger.info("RSS item %s done: %s", item_id, title)

        except Exception as exc:
            logger.error("RSS item %s failed: %s", item_id, exc)
            await self.db.update_item_status(item_id, "error", error_message=str(exc)[:500])
            try:
                await self.client.send_message(
                    tg_id,
                    f"❌ <b>Auto-download failed</b>\n<b>{title}</b>\n\n<code>{str(exc)[:300]}</code>\n\n"
                    "Check /rss for the full queue.",
                    parse_mode="html",
                    link_preview=False,
                )
            except Exception:
                logger.debug("Could not DM failure notice to %s", tg_id)

    # -------------------------------------------------------------- helpers

    async def _wait_for_space(self, sc, needed_bytes: int, item_id: int | None = None) -> None:
        margin = self.config.space_safety_margin
        while True:
            if item_id is not None:
                await self.db.update_item_status(item_id, "waiting_space")
            try:
                quota = await self._retry_seedr_call(
                    "quota lookup", lambda: sc.get_quota(), item_id=item_id, attempts=4
                )
            except (SeedrError, OSError, aiohttp.ClientError) as exc:
                if isinstance(exc, SeedrError) and exc.status not in TRANSIENT_SEEDR_STATUSES:
                    raise
                logger.warning(
                    "Quota lookup still failing for item %s (%s); waiting 60s and retrying",
                    item_id, exc,
                )
                await asyncio.sleep(60)
                continue
            free = quota["limit"] - quota["used"]
            if free >= needed_bytes + margin:
                return
            logger.info(
                "Not enough space in Seedr (free %s, need %s + margin); waiting",
                human_size(free), human_size(needed_bytes),
            )
            await asyncio.sleep(60)

    async def _download_torrent(self, url: str) -> bytes:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                url, headers={"User-Agent": USER_AGENT}, timeout=aiohttp.ClientTimeout(total=60)
            ) as resp:
                resp.raise_for_status()
                return await resp.read()

    def _is_queue_full(self, exc: SeedrError) -> bool:
        payload = exc.payload or {}
        reason = payload.get("reason_phrase", "") if isinstance(payload, dict) else ""
        return exc.status == 413 and "queue_full" in f"{reason} {exc.reason}"

    async def _add_source_with_retry(self, sc, source, kind: str, item_id: int) -> dict:
        """Add a magnet or .torrent bytes to Seedr; returns the raw response.

        * Free accounts get 413 queue_full_added_to_wishlist while a torrent is
          active — wait and retry (indefinitely, as before).
        * Transient Seedr/network failures (500, 429, 503, timeouts…) get
          bounded exponential retries instead of failing the item on the
          first busy response. Add calls are serialized across users via a
          single slot, so a new episode matched by several testers does not
          burst Seedr with simultaneous adds.
        """
        transient_attempts = 0
        while True:
            try:
                async with self._get_add_slot():
                    if kind == "magnet":
                        return await sc.add_magnet(source)
                    return await sc.add_torrent_file("release.torrent", source)
            except (SeedrError, OSError, aiohttp.ClientError) as exc:
                if isinstance(exc, SeedrError) and self._is_queue_full(exc):
                    await self.db.update_item_status(item_id, "waiting_queue")
                    logger.info("Seedr queue full; retrying item %s in 60s", item_id)
                    await asyncio.sleep(60)
                    continue
                if not self._is_transient_seedr_error(exc):
                    raise
                transient_attempts += 1
                if transient_attempts >= SEEDR_RETRY_ATTEMPTS:
                    raise
                delay = min(300, 15 * (2 ** (transient_attempts - 1))) + random.uniform(0, 3)
                logger.warning(
                    "Seedr add failed for item %s (attempt %s/%s): %s — retrying in %.0fs",
                    item_id, transient_attempts, SEEDR_RETRY_ATTEMPTS, exc, delay,
                )
                await self.db.update_item_status(item_id, "retrying_seedr")
                await asyncio.sleep(delay)

    async def _task_files(self, sc, task) -> list:
        """Files produced by a finished task (endpoint first, folder as fallback)."""
        try:
            data = await self._retry_seedr_call(
                "task contents", lambda: sc.get_task_contents(task.id), attempts=4
            )
            files = data.get("files", [])
            if files:
                return [normalize_file_entry(f) for f in files]
        except SeedrError as exc:
            logger.debug("task contents failed (%s); falling back to folder listing", exc.reason)
        if task.folder:
            try:
                _, files = await self._retry_seedr_call(
                    "folder listing", lambda: sc.list_folder(task.folder), attempts=4
                )
            except (SeedrError, OSError, aiohttp.ClientError) as exc:
                logger.warning("Folder %s listing failed (%s)", task.folder, exc)
                return []
            return [
                {"id": f.id, "name": f.name, "size": f.size, "is_video": f.is_video, "is_audio": f.is_audio}
                for f in files
            ]
        return []

    async def _file_url(self, sc, f: dict, folder_id) -> tuple[str, str] | None:
        """Signed download URL for a file, healing stale ids.

        File ids taken from a task-contents response can 404 (task reaped,
        file already deleted by an earlier interrupted run, not yet
        available). On a 404 the folder is re-listed and the file matched by
        name; None means it's genuinely gone and should be skipped.
        """
        try:
            return await self._retry_seedr_call(
                "file URL lookup", lambda: sc.file_download_url(f["id"]), attempts=4
            )
        except SeedrError as exc:
            if exc.status != 404:
                raise
            logger.warning("File %s 404ed; re-listing folder %s to find it", f["id"], folder_id)
            if not folder_id:
                return None
            try:
                _, files = await self._retry_seedr_call(
                    "folder listing", lambda: sc.list_folder(folder_id), attempts=4
                )
            except (SeedrError, OSError, aiohttp.ClientError):
                return None
            match = next((x for x in files if x.name == f.get("name")), None)
            if match is None:
                return None
            try:
                return await self._retry_seedr_call(
                    "file URL lookup", lambda: sc.file_download_url(match.id), attempts=4
                )
            except (SeedrError, OSError, aiohttp.ClientError):
                return None

    async def _deliver(self, sc, item, f: dict, folder_id=None) -> None:
        """Stream one file from Seedr into the rule's target chat."""
        # don't burn a delivery while Telegram is unreachable
        waited = False
        while not self.client.is_connected():
            if not waited:
                logger.info("Telegram disconnected; pausing delivery of item %s", item["id"])
                waited = True
            await asyncio.sleep(10)
        target = to_chat_id(item["target_chat"])
        name = f.get("name", f"file_{f['id']}")
        size = f.get("size", 0)

        msg = await self.client.send_message(
            target,
            f"⬇️ <b>{name}</b> ({human_size(size)}) — fetching from Seedr…",
            parse_mode="html",
            link_preview=False,
        )
        # Telethon uses the on-disk basename as the Telegram filename, so keep
        # the download in its own directory under its real (pretty) name.
        display_name = pretty_filename(name, fallback=f"file_{f['id']}")
        work_dir = self.download_dir / uuid.uuid4().hex
        work_dir.mkdir(parents=True, exist_ok=False)
        tmp = work_dir / display_name
        dl = Throttler()

        async def prog(done: int, total):
            pct = int(done * 100 / total) if total else 0
            await dl.maybe(
                msg,
                f"⬇️ Downloading from Seedr…\n<b>{name}</b>\n{progress_bar(pct)} {pct}% "
                f"({human_size(done)})",
            )

        try:
            if size > MAX_TG_BYTES:
                # too big for the bot: send the direct link instead
                resolved = await self._file_url(sc, f, folder_id)
                if resolved is None:
                    await msg.edit(
                        f"⚠️ <b>{name}</b> is no longer available in Seedr; skipped.",
                        parse_mode="html",
                    )
                    return
                url, _ = resolved
                await msg.edit(
                    f"⚠️ <b>{name}</b> is {human_size(size)} — too big for Telegram "
                    f"(bot limit ~2 GB). Direct link:\n<code>{url}</code>",
                    parse_mode="html",
                    link_preview=False,
                )
                return

            # A signed URL can expire (404) or Seedr's file server can answer a
            # transient 5xx between resolving and downloading — re-resolve and
            # retry a few times instead of failing the whole item.
            last_exc: Exception | None = None
            downloaded = False
            for attempt in range(1, 4):
                resolved = await self._file_url(sc, f, folder_id)
                if resolved is None:
                    if last_exc is not None:
                        raise last_exc
                    logger.warning("Skipping %s: gone from Seedr (404)", name)
                    await msg.edit(
                        f"⚠️ <b>{name}</b> is no longer available in Seedr; skipped.",
                        parse_mode="html",
                    )
                    return
                url, _ = resolved
                try:
                    await sc.download_url(url, tmp, on_progress=prog)
                    downloaded = True
                    break
                except (SeedrError, OSError, aiohttp.ClientError) as exc:
                    last_exc = exc
                    retryable = (
                        isinstance(exc, SeedrError) and exc.status == 404
                    ) or self._is_transient_seedr_error(exc)
                    if not retryable or attempt == 3:
                        raise
                    logger.warning(
                        "Download of %s failed (%s); retrying with a fresh URL (attempt %s/3)",
                        name, exc, attempt + 1,
                    )
                    await asyncio.sleep(5 * attempt)
            if not downloaded and last_exc is not None:  # pragma: no cover - defensive
                raise last_exc

            up = Throttler()

            async def up_prog(sent: int, total):
                pct = int(sent * 100 / total) if total else 0
                await up.maybe(
                    msg, f"📤 Uploading to Telegram…\n<b>{name}</b>\n{progress_bar(pct)} {pct}%"
                )

            await self.client.send_file(
                target,
                tmp,
                caption=item["title"][:1024],
                force_document=not (f.get("is_video") or f.get("is_audio")),
                supports_streaming=bool(f.get("is_video") or f.get("is_audio")),
                progress=up_prog,
            )
            await msg.delete()
        finally:
            tmp.unlink(missing_ok=True)
            try:
                work_dir.rmdir()
            except OSError:
                pass


def normalize_file_entry(f: dict) -> dict:
    """Map the various field names the API has used for task files."""
    file_id = f.get("id") or f.get("file_id") or f.get("folder_file_id")
    return {
        "id": file_id,
        "name": f.get("name") or f.get("file_name") or f"file_{file_id}",
        "size": f.get("size", 0) or 0,
        "is_video": bool(f.get("is_video")),
        "is_audio": bool(f.get("is_audio")),
    }