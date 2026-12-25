"""Dropbox shared-link downloads -> Telegram, integrated with this bot.

Files are downloaded directly to the host (no Seedr involved) and uploaded to
Telegram with progress updates. Register once with ``register_dropbox``:

    register_dropbox(client, is_allowed=allowed, temp_dir=str(DOWNLOAD_DIR))

Users can then use:

    /dropbox <shared link>     (explicit command, also works as a reply)
    https://www.dropbox.com/... (bare link in a private chat)

Shared folders are downloaded by Dropbox as a single .zip file.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
import tempfile
import time
from pathlib import Path
from typing import Callable, Iterable, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import aiohttp
from telethon import TelegramClient, events

log = logging.getLogger("seedr-dropbox")

# Telegram's upload limit for bots over MTProto: 4000 parts of 512 KiB
MAX_SIZE = 4000 * 512 * 1024
CHUNK_SIZE = 1024 * 1024
ALLOWED_HOSTS = {"dropbox.com", "www.dropbox.com", "dl.dropboxusercontent.com"}
LINK_RE = re.compile(
    r"https://(?:www\.dropbox\.com|dropbox\.com|dl\.dropboxusercontent\.com)/[^\s<>\"']+",
    re.IGNORECASE,
)
COMMAND_RE = re.compile(r"/dropbox(?:@\w+)?(?:\s|$)", re.IGNORECASE)


class DropboxError(Exception):
    """An error whose message is safe to show to the user."""


def direct_url(url: str) -> str:
    """Turn a shared link into a direct download link (keeps rlkey etc.)."""
    parts = urlsplit(url)
    if parts.scheme != "https" or (parts.hostname or "") not in ALLOWED_HOSTS:
        raise DropboxError("That is not a Dropbox link.")
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.pop("raw", None)
    query["dl"] = "1"
    return urlunsplit(parts._replace(query=urlencode(query)))


def safe_name(name: str) -> str:
    """One safe path component, preserving spaces/brackets in release names."""
    name = os.path.basename((name or "").replace("\\", "/")).replace("\0", "").strip()
    if name in ("", ".", ".."):
        return "dropbox_file"
    stem, ext = os.path.splitext(name)
    ext = ext[:20]
    # Most filesystems limit names to 255 bytes
    while len((stem + ext).encode()) > 200:
        stem = stem[:-1]
    return stem + ext


class _Progress:
    """Edits a status message, at most once every few seconds."""

    def __init__(self, message, label: str, interval: float = 5.0):
        self.message, self.label, self.interval = message, label, interval
        self.last = 0.0

    async def __call__(self, done: int, total):
        if self.message is None or time.monotonic() - self.last < self.interval:
            return
        self.last = time.monotonic()
        text = f"{self.label}: {done / 1048576:.1f} MB"
        if total:
            text += f" / {total / 1048576:.1f} MB ({done * 100 / total:.0f}%)"
        try:
            await self.message.edit(text)
        except Exception:  # progress is cosmetic, never fail the transfer
            log.debug("Progress update failed", exc_info=True)


async def download(url: str, folder: str | Path, progress=None, max_size: int = MAX_SIZE) -> str:
    """Download a shared link into `folder` and return the file path.

    Shared folders are delivered by Dropbox as a .zip file.
    """
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=120)
    too_big = DropboxError(
        f"The file is over the {max_size / 1048576:.0f} MB Telegram upload limit."
    )

    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(direct_url(url), allow_redirects=True) as resp:
            if resp.status != 200:
                raise DropboxError(
                    f"Dropbox returned HTTP {resp.status}. Is the link still valid?"
                )

            disposition = resp.content_disposition
            if resp.content_type == "text/html" and (
                disposition is None or disposition.type != "attachment"
            ):
                raise DropboxError(
                    "Got a web page, not a file (password-protected or restricted link?)."
                )

            total = resp.content_length
            if total and total > max_size:
                raise too_big
            if total and total > shutil.disk_usage(folder).free:
                raise DropboxError("Not enough disk space on the server.")

            name = (disposition and disposition.filename) or resp.url.name
            path = os.path.join(str(folder), safe_name(name))

            done = 0
            with open(path, "wb") as f:
                async for chunk in resp.content.iter_chunked(CHUNK_SIZE):
                    done += len(chunk)
                    if done > max_size:
                        raise too_big
                    await asyncio.to_thread(f.write, chunk)
                    if progress:
                        await progress(done, total)

    if done == 0:
        raise DropboxError("The file is empty.")
    return path


async def send_dropbox_link(
    client: TelegramClient,
    chat,
    url: str,
    *,
    reply_to=None,
    temp_dir: str | Path | None = None,
    max_size: int = MAX_SIZE,
):
    """Download `url` to the host and upload it to `chat`. Returns the sent
    message, or None (with the reason written to the status message)."""
    status = await client.send_message(
        chat, "⬇️ Downloading from Dropbox…", reply_to=reply_to
    )
    try:
        # The temp folder and file are removed even if something fails
        with tempfile.TemporaryDirectory(dir=temp_dir) as folder:
            path = await download(url, folder, _Progress(status, "⬇️ Downloading"), max_size)
            sent = await client.send_file(
                chat,
                path,
                caption=os.path.basename(path),
                parse_mode=None,
                force_document=True,
                reply_to=reply_to,
                progress_callback=_Progress(status, "📤 Uploading"),
            )
    except DropboxError as e:
        await status.edit(f"❌ {e}")
        return None
    except Exception:
        # Don't echo internal errors (paths, stack details) to the chat
        log.exception("Dropbox transfer failed")
        await status.edit("❌ Transfer failed. Please try again later.")
        return None
    await status.delete()
    return sent


def register_dropbox(
    client: TelegramClient,
    *,
    is_allowed: Optional[Callable] = None,
    allowed_users: Optional[Iterable[int]] = None,
    auto_detect: bool = True,
    max_concurrent: int = 2,
    temp_dir: str | Path | None = None,
    max_size: int = MAX_SIZE,
):
    """Register /dropbox handlers on an existing Telethon client.

    ``is_allowed`` is an optional ``event -> bool`` predicate (the bot passes
    its own ``allowed``). Alternatively pass ``allowed_users``; None (the
    default when neither is given) means everyone may use it.
    """
    existing = getattr(client, "_dropbox_handler", None)
    if existing is not None:
        return existing

    allowed_set = None if allowed_users is None else set(allowed_users)
    slots = asyncio.Semaphore(max(1, max_concurrent))

    def _permitted(event) -> bool:
        if is_allowed is not None:
            return bool(is_allowed(event))
        return allowed_set is None or event.sender_id in allowed_set

    async def handler(event):
        text = event.raw_text or ""
        command = COMMAND_RE.match(text)
        if not command and not (
            auto_detect and event.is_private and not text.startswith("/")
        ):
            return
        if not _permitted(event):
            return

        match = LINK_RE.search(text)
        if not match and command and event.is_reply:
            replied = await event.get_reply_message()
            match = LINK_RE.search(replied.raw_text or "") if replied else None
        if not match:
            if command:
                await event.reply(
                    "Usage: /dropbox <Dropbox shared link>\n"
                    "You can also reply to a message containing a link with /dropbox."
                )
            return

        url = match.group(0).rstrip(".,;:!?)]}")
        # bound concurrent host downloads/uploads so a burst of links cannot
        # fill the server disk or saturate its bandwidth
        async with slots:
            await send_dropbox_link(
                client,
                event.chat_id,
                url,
                reply_to=event.id,
                temp_dir=temp_dir,
                max_size=max_size,
            )

    client.add_event_handler(handler, events.NewMessage(incoming=True))
    client._dropbox_handler = handler
    log.info("Dropbox handler registered")
    return handler


# Backward-compatible alias for the standalone module's original API.
setup = register_dropbox