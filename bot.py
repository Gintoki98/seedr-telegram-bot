"""Seedr Telegram bot — manage your Seedr cloud from Telegram.

Run:  .venv/bin/python bot.py        (configure .env first)

Features
  /start, /help      usage and menu
  /login             connect YOUR OWN Seedr account (OAuth 2.0 device flow)
  /logout            disconnect your Seedr account
  /me                show which Seedr account is connected
  /tasks             torrent tasks with live progress
  /quota             storage usage
  magnet:...         send a magnet link (or /magnet <link>) to add it
  .torrent file      upload a torrent file to add it
  /files             browse folders; download single files or whole folders (ZIP);
                     delete files and folders (with confirmation)
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
import uuid
from pathlib import Path

import aiohttp
from dotenv import load_dotenv
from telethon import Button, TelegramClient, events
from telethon.errors import MessageNotModifiedError

from auth import SeedrAuth
from db import Database, build_store
from extra import LINK_RE as DROPBOX_LINK_RE, register_dropbox
from rss import RssWatcher, requeue_pending
from rss_worker import RssQueueManager, pretty_filename, to_chat_id
from seedr_api import (
    SeedrClient,
    SeedrError,
    SeedrFile,
    SeedrTask,
    human_size,
    progress_bar,
)

load_dotenv()

TG_API_ID = int(os.environ["TG_API_ID"])
TG_API_HASH = os.environ["TG_API_HASH"]
TG_BOT_TOKEN = os.environ["TG_BOT_TOKEN"]

# The owner's own account (Personal Access Token). Everyone else — and the
# owner too, if they prefer — connects their own account with /login.
SEEDR_TOKEN = os.environ.get("SEEDR_TOKEN", "").strip()
OWNER_ID = int(os.environ["OWNER_ID"]) if os.environ.get("OWNER_ID") else None

# OAuth app used by /login (created in the Seedr developer console)
SEEDR_OAUTH_CLIENT_ID = os.environ.get("SEEDR_OAUTH_CLIENT_ID", "").strip()
SEEDR_OAUTH_CLIENT_SECRET = os.environ.get("SEEDR_OAUTH_CLIENT_SECRET", "").strip()

DOWNLOAD_DIR = Path(os.environ.get("DOWNLOAD_DIR", "downloads"))
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

# --- RSS auto-download (needs DATABASE_URL; disabled with a warning otherwise) ---
RSS_FEED_URL = os.environ.get("RSS_FEED_URL", "https://nyaa.si/?page=rss")
RSS_POLL_INTERVAL = int(os.environ.get("RSS_POLL_INTERVAL_SECONDS", "300"))
RSS_TASK_TIMEOUT = int(os.environ.get("RSS_TASK_TIMEOUT_SECONDS", str(3 * 3600)))
RSS_SPACE_MARGIN = int(os.environ.get("RSS_SPACE_SAFETY_MARGIN_BYTES", str(200 * 1024 * 1024)))

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
log = logging.getLogger("seedr-bot")

# the owner's own client (PAT), kept separate from per-user OAuth clients
owner_client = SeedrClient(SEEDR_TOKEN) if SEEDR_TOKEN else None

# built in main() so the token store can open its (Postgres) pool first
auth: SeedrAuth | None = None
rss_manager: RssQueueManager | None = None
rss_watcher: RssWatcher | None = None


class _RssConfig:
    """Settings the RSS worker reads (kept out of the worker module's globals)."""

    task_timeout = RSS_TASK_TIMEOUT
    space_safety_margin = RSS_SPACE_MARGIN

client = TelegramClient("seedr_bot", TG_API_ID, TG_API_HASH)

MAGNET_RE = re.compile(r"^magnet:\?", re.IGNORECASE)

# MTProto bot upload ceiling (4 GB if your account is Premium)
MAX_TG_BYTES = 2 * 1024**3

# throttle message edits while streaming downloads
EDIT_INTERVAL = 4.0

# device-login flows in progress: {tg_id: {"task": asyncio.Task, "flow": dict}}
_pending_logins: dict[int, dict] = {}


# ---------------------------------------------------------------- helpers

def txt(value) -> str:
    """Telethon pattern groups come back as bytes; handlers want str."""
    return value.decode() if isinstance(value, bytes) else value


def allowed(event) -> bool:
    return OWNER_ID is None or event.sender_id == OWNER_ID


# Dropbox -> host -> Telegram (no Seedr involved). Uses the bot's own access
# rule and the same ephemeral download directory as the other transfers.
register_dropbox(client, is_allowed=allowed, temp_dir=str(DOWNLOAD_DIR))


def task_line(t: SeedrTask) -> str:
    icon = {"finished": "✅", "error": "❌", "downloading": "⬇️", "queued": "⏳"}.get(t.state, "🔄")
    line = f"{icon} <b>{t.name}</b>\n     {t.state} · {human_size(t.size)}"
    if t.state not in ("finished", "error"):
        line += f"\n     {progress_bar(t.progress)} {t.progress}%"
    if t.error:
        line += f"\n     ⚠️ {t.error}"
    return line


def folder_text(title: str, folders, files, quota: dict) -> str:
    lines = [
        f"📂 <b>{title}</b>",
        f"💾 {human_size(quota['used'])} / {human_size(quota['limit'])} used",
        "",
    ]
    if folders:
        lines.append("<b>Folders</b>")
        lines += [f"📁 {f.name} — {human_size(f.size)}" for f in folders]
        lines.append("")
    if files:
        lines.append("<b>Files</b>")
        lines += [f"📄 {f.name} — {human_size(f.size)}" for f in files]
    if not folders and not files:
        lines.append("<i>(empty)</i>")
    return "\n".join(lines)


class Throttler:
    """Call an async edit at most once every `interval` seconds."""

    def __init__(self, interval: float = EDIT_INTERVAL):
        self.interval = interval
        self._last = 0.0

    async def maybe(self, msg, text: str, buttons=None):
        now = time.monotonic()
        if now - self._last >= self.interval:
            self._last = now
            await edit_status(msg, text, buttons)

    async def force(self, msg, text: str, buttons=None):
        self._last = time.monotonic()
        await edit_status(msg, text, buttons)


async def edit_status(msg, text: str, buttons=None):
    try:
        await msg.edit(text, buttons=buttons, parse_mode="html", link_preview=False)
    except Exception as exc:  # noqa: BLE001 - message-not-modified races are fine
        log.debug("edit failed: %s", exc)


def progress_cb(msg, label: str, phase: str):
    """Async progress callback for Telethon send_file."""
    throttler = Throttler()

    async def cb(sent: int, total: int):
        pct = int(sent * 100 / total) if total else 0
        await throttler.maybe(
            msg, f"{phase}\n<b>{label}</b>\n{progress_bar(pct)} {pct}% ({human_size(sent)})"
        )

    return cb


async def client_for_user(tg_id: int) -> SeedrClient | None:
    """The Seedr client for a Telegram user id: their own /login account, or
    the owner PAT when the id matches OWNER_ID. None when not connected."""
    if auth and await auth.is_logged_in(tg_id):
        try:
            # refreshes when needed; a dead/rotated session drops the row
            await auth.access_token(tg_id)
        except SeedrError:
            return None
        return await auth.client_for(tg_id)
    if owner_client and OWNER_ID is not None and tg_id == OWNER_ID:
        return owner_client
    return None


async def resolve_client(event) -> SeedrClient | None:
    """The Seedr client for whoever sent this message (with a login prompt)."""
    sc = await client_for_user(event.sender_id)
    if sc:
        return sc
    await event.reply(
        "🔐 You're not connected to a Seedr account yet.\n"
        "Use /login to connect your own — it takes about 20 seconds.",
        buttons=[[Button.inline("🔐 Login with Seedr", "login")]],
    )
    return None


async def send_seedr_file(sc: SeedrClient, chat_id, file: SeedrFile, status_msg):
    """Download a single file from Seedr and forward it to Telegram."""
    if file.size > MAX_TG_BYTES:
        await edit_status(
            status_msg,
            f"❌ <b>{file.name}</b> is {human_size(file.size)} — too big for Telegram.",
        )
        return

    url, name = await sc.file_download_url(file.id)
    # Telethon names the Telegram file after the on-disk basename, so keep the
    # pretty name and put uniqueness in a per-download directory instead.
    work_dir = DOWNLOAD_DIR / uuid.uuid4().hex
    work_dir.mkdir(parents=True, exist_ok=False)
    tmp = work_dir / pretty_filename(name, fallback=f"file_{file.id}")
    dl = Throttler()

    async def prog(done: int, total):
        pct = int(done * 100 / total) if total else 0
        await dl.maybe(
            status_msg,
            f"⬇️ Fetching from Seedr…\n<b>{name}</b>\n{progress_bar(pct)} {pct}% ({human_size(done)})",
        )

    try:
        await edit_status(status_msg, f"⬇️ Fetching <b>{name}</b> ({human_size(file.size)})…")
        await sc.download_url(url, tmp, on_progress=prog)
        await client.send_file(
            chat_id,
            tmp,
            caption=f"📄 {name}",
            force_document=not file.is_media,
            supports_streaming=file.is_media,
            progress=progress_cb(status_msg, name, "📤 Uploading to Telegram…"),
        )
        await status_msg.delete()
    except Exception as exc:  # noqa: BLE001
        log.exception("file download failed")
        await edit_status(status_msg, f"❌ Failed: {exc}")
    finally:
        tmp.unlink(missing_ok=True)
        try:
            work_dir.rmdir()
        except OSError:
            pass


async def send_folder_zip(sc: SeedrClient, chat_id, folder_id: int, folder_name: str, status_msg):
    """Archive a folder in Seedr and send the ZIP to Telegram."""
    work_dir = DOWNLOAD_DIR / uuid.uuid4().hex
    work_dir.mkdir(parents=True, exist_ok=False)
    tmp = work_dir / pretty_filename(f"{folder_name}.zip", fallback=f"folder_{folder_id}.zip")
    dl = Throttler()
    try:
        await edit_status(status_msg, f"📦 Creating ZIP archive of <b>{folder_name}</b> in Seedr…")
        url = await sc.create_archive([folder_id])

        async def prog(done: int, total):
            await dl.maybe(
                status_msg,
                f"⬇️ Downloading ZIP…\n<b>{folder_name}</b>\n{human_size(done)}"
                + (f" / {human_size(total)}" if total else ""),
            )

        # the signed archive URL works anonymously; auth header is harmless
        try:
            await sc.download_url(url, tmp, on_progress=prog)
        except SeedrError:
            await sc.download_url(url, tmp, on_progress=prog)

        size = tmp.stat().st_size
        if size > MAX_TG_BYTES:
            await edit_status(status_msg, f"❌ Archive is {human_size(size)} — too big for Telegram.")
            return
        await client.send_file(
            chat_id,
            tmp,
            caption=f"📦 {folder_name}.zip",
            progress=progress_cb(status_msg, f"{folder_name}.zip", "📤 Uploading to Telegram…"),
        )
        await status_msg.delete()
    except Exception as exc:  # noqa: BLE001
        log.exception("zip flow failed")
        await edit_status(status_msg, f"❌ Archive failed: {exc}")
    finally:
        tmp.unlink(missing_ok=True)
        try:
            work_dir.rmdir()
        except OSError:
            pass


async def add_task_and_follow(sc: SeedrClient, chat_id, magnet: str, status_msg):
    """Add a magnet and keep the status message updated until it resolves."""
    try:
        res = await sc.add_magnet(magnet)
    except SeedrError as exc:
        if exc.status == 413:
            await edit_status(
                status_msg,
                "⏳ Seedr queue is full (free plan: 1 active torrent) — added to your wishlist instead.",
            )
        else:
            await edit_status(status_msg, f"❌ {exc.reason}")
        return

    task_id = res.get("user_torrent_id")
    title = res.get("title", "torrent")
    folder_id = res.get("folder_id")

    async def on_update(t: SeedrTask):
        await edit_status(
            status_msg,
            f"⬇️ <b>{t.name}</b>\n{progress_bar(t.progress)} {t.progress}% · {human_size(t.size)}",
        )

    if folder_id and res.get("already_added"):
        # already in the account — go straight to the folder
        await edit_status(
            status_msg,
            f"ℹ️ <b>{title}</b> is already in your Seedr account.",
            buttons=[[Button.inline("📂 Open folder", f"files:{folder_id}")]],
        )
        return

    await edit_status(status_msg, f"✅ Added: <b>{title}</b>\nWaiting for Seedr…")
    task = await sc.wait_for_task(task_id, timeout=900, poll_interval=5, on_update=on_update)

    if task.state == "error":
        await edit_status(
            status_msg, f"❌ Task failed: <b>{task.name}</b>\n{task.error or 'unknown error'}"
        )
        return

    folder_id = task.folder or folder_id
    buttons = []
    if folder_id:
        buttons.append([Button.inline("📂 Open folder", f"files:{folder_id}")])
    buttons.append([Button.inline("📋 Tasks", "tasks"), Button.inline("🏠 Menu", "menu")])
    await edit_status(
        status_msg, f"✅ <b>{task.name}</b> finished ({human_size(task.size)}).", buttons=buttons
    )


async def files_view(sc: SeedrClient, key: str):
    """Build the (text, buttons) for a folder listing: root or any folder id."""
    quota = await sc.get_quota()
    if key == "root":
        folders, files = await sc.list_root()
        title = "Root"
    else:
        folders, files = await sc.list_folder(key)
        info = await sc.get_folder(key)
        title = info.get("path", f"Folder {key}")

    buttons = []
    for f in folders[:20]:
        buttons.append(
            [
                Button.inline(f"📁 {f.name[:28]}", f"files:{f.id}"),
                Button.inline("📦 ZIP", f"zip:{f.id}"),
                Button.inline("🔗", f"zlink:{f.id}"),
                Button.inline("🗑", f"delcf:f:{f.id}"),
            ]
        )
    for f in files[:20]:
        buttons.append(
            [
                Button.inline(f"📄 {f.name[:24]} ({human_size(f.size)})", f"info:{f.id}"),
                Button.inline("⬇️", f"dl:{f.id}"),
                Button.inline("🔗", f"link:{f.id}"),
                Button.inline("🗑", f"delcf:x:{f.id}"),
            ]
        )
    if key == "root":
        nav = [Button.inline("🏠 Menu", "menu"), Button.inline("🔄", "files:root")]
    else:
        nav = [Button.inline("⬅️ Back", f"back:{key}"), Button.inline("🔄", f"files:{key}")]
    buttons.append(nav)
    return folder_text(title, folders, files, quota), buttons


async def show_files(event, key: str):
    """Render a folder listing into the message that owns the inline keyboard."""
    sc = await resolve_client(event)
    if not sc:
        await event.answer("Connect your Seedr account with /login first.", alert=True)
        return
    try:
        text, buttons = await files_view(sc, key)
    except SeedrError as exc:
        await event.answer(f"Error: {exc.reason}", alert=True)
        return
    try:
        await event.edit(text, buttons=buttons, parse_mode="html", link_preview=False)
    except MessageNotModifiedError:
        pass  # refresh click with identical content is a no-op, not an error


# ---------------------------------------------------------------- handlers

@client.on(events.NewMessage(pattern=r"^/start"))
async def cmd_start(event):
    if not allowed(event):
        return
    text = (
        "🌱 <b>Seedr Bot</b>\n\n"
        "Send me a <code>magnet:?</code> link or a <code>.torrent</code> file to add it.\n"
        "Browse with /files, watch tasks with /tasks.\n\n"
        "Use /login to connect your own Seedr account."
    )
    buttons = [[Button.inline("📂 Files", "files:root"), Button.inline("📋 Tasks", "tasks")]]
    try:
        sc = await resolve_client(event)
        if sc:
            q = await sc.get_quota()
            text = (
                "🌱 <b>Seedr Bot</b>\n\n"
                f"💾 Storage: {human_size(q['used'])} / {human_size(q['limit'])}\n\n"
                "Send me a <code>magnet:?</code> link or a <code>.torrent</code> file to add it.\n"
                "Browse with /files, watch tasks with /tasks.\n"
                "Use /me to see the connected account."
            )
            buttons.append([Button.inline("💾 Quota", "quota")])
    except SeedrError:
        pass
    await event.reply(
        text,
        buttons=buttons,
        parse_mode="html",
        link_preview=False,
    )


@client.on(events.NewMessage(pattern=r"^/help"))
async def cmd_help(event):
    if not allowed(event):
        return
    await event.reply(
        "<b>Commands</b>\n"
        "/login — connect your own Seedr account\n"
        "/me — which account is connected\n"
        "/logout — disconnect\n"
        "/files — browse your Seedr folders\n"
        "/tasks — active torrent tasks\n"
        "/quota — storage usage\n"
        "/magnet <link> — add a magnet\n"
        "Sending a magnet link or a .torrent file works too.\n"
        "/dropbox <link> — download a Dropbox shared link straight to Telegram\n"
        "  (or just send the link here; shared folders arrive as .zip)\n\n"
        "<b>Auto-download from the nyaa RSS</b>\n"
        "/watch <code>[ASW] Mushoku Tensei</code> — one rule (encoder +optional title)\n"
        "/watchbulk — add many at once: send the encoder once, then titles, then /end\n"
        "/setchannel <id|@chan> — default upload channel for new rules\n"
        "/watches — your rules · /unwatch <id> — remove one\n"
        "/rss — queue status",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/tasks"))
async def cmd_tasks(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    tasks = await sc.list_tasks()
    if not tasks:
        await event.reply("No tasks.", buttons=[[Button.inline("🔄 Refresh", "tasks")]])
        return
    await event.reply(
        render_tasks(tasks),
        buttons=task_buttons(tasks),
        parse_mode="html",
        link_preview=False,
    )


def render_tasks(tasks) -> str:
    lines = ["📋 <b>Tasks</b>", ""]
    for t in tasks[:10]:
        lines.append(task_line(t))
        lines.append("")
    return "\n".join(lines)


def task_buttons(tasks):
    buttons = []
    for t in tasks[:10]:
        buttons.append(
            [
                Button.inline(f"ℹ️ {t.name[:24]}", f"task:{t.id}"),
                Button.inline("🗑", f"deltask:{t.id}"),
            ]
        )
    buttons.append([Button.inline("🔄 Refresh", "tasks")])
    return buttons


@client.on(events.NewMessage(pattern=r"^/quota"))
async def cmd_quota(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    q = await sc.get_quota()
    await event.reply(
        f"💾 <b>Storage</b>\nUsed: {human_size(q['used'])}\nLimit: {human_size(q['limit'])}\n"
        f"Premium: {'yes' if q['premium'] else 'no'}\nMax concurrent torrents: {q['max_torrents']}",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/files"))
async def cmd_files(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    try:
        text, buttons = await files_view(sc, "root")
    except SeedrError as exc:
        await event.reply(f"❌ {exc.reason}")
        return
    await event.reply(text, buttons=buttons, parse_mode="html", link_preview=False)


# ------------------------------------------------------------------ rss

RSS_STATUS_LABELS = {
    "pending": "⏳ queued",
    "waiting_login": "🔐 waiting for your /login",
    "waiting_space": "💾 waiting for space in Seedr",
    "waiting_queue": "🎯 Seedr queue full (retrying)",
    "retrying_seedr": "🔁 Seedr busy — retrying",
    "adding_torrent": "➕ adding torrent to Seedr",
    "downloading_seedr": "⬇️ downloading in Seedr",
    "uploading_telegram": "📤 uploading to Telegram",
    "done": "✅ delivered",
    "error": "❌ error",
}

# in-progress /watchbulk sessions: tg_id -> {encoder, titles, target, target_name}
_bulk_sessions: dict[int, dict] = {}

# messages that must NOT be swallowed as titles while in a bulk session
_BULK_IGNORE_RE = re.compile(r"^/|^magnet:\?", re.IGNORECASE)


def _bulk_capture_filter(e) -> bool:
    """True when a message should be captured as a title/encoder in bulk mode."""
    return bool(
        e.raw_text
        and not _BULK_IGNORE_RE.match(e.raw_text)
        and not DROPBOX_LINK_RE.search(e.raw_text)
        and getattr(e, "sender_id", None) in _bulk_sessions
    )


def _looks_like_chat(token: str) -> bool:
    """Distinguish a chat id/@username from an episode number at the end of
    a title: ids are @usernames, negative (-100...), or long positive numbers."""
    if token.startswith("@"):
        return True
    if token.lstrip("-").isdigit():
        return token.startswith("-") or len(token.lstrip("-")) >= 7
    return False


def _parse_watch_args(raw: str):
    """`/watch Encoder | Title [chat]` / `/watch Encoder [chat]`

    Returns (encoder, title, chat) or None when nothing usable. The optional
    trailing chat id/@username overrides the current chat as upload target.
    """
    raw = raw.strip()
    chat = None
    if "|" in raw:
        encoder_part, rest = raw.split("|", 1)
        encoder = encoder_part.strip()
        rest = rest.strip()
        if rest:
            tokens = rest.rsplit(" ", 1)
            if len(tokens) == 2 and _looks_like_chat(tokens[1]):
                rest, chat = tokens[0], tokens[1]
        title = rest
    else:
        tokens = raw.rsplit(" ", 1)
        if len(tokens) == 2 and _looks_like_chat(tokens[1]):
            encoder, chat = tokens[0].strip(), tokens[1]
        else:
            encoder = raw
        title = ""
    return (encoder, title, chat) if encoder else None


async def _chat_label(chat_id) -> str:
    try:
        entity = await client.get_entity(to_chat_id(chat_id))
        return getattr(entity, "title", None) or getattr(entity, "username", None) or str(chat_id)
    except Exception:
        return str(chat_id)


async def _resolve_target(event, explicit: str | None) -> tuple[str, str]:
    """Upload target for a rule: explicit chat > user default > current chat."""
    if explicit:
        return explicit, await _chat_label(explicit)
    if rss_manager:
        settings = await rss_manager.db.get_settings(event.sender_id)
        if settings and settings.get("default_target"):
            name = settings.get("default_target_name") or await _chat_label(settings["default_target"])
            return settings["default_target"], name
    return str(event.chat_id), await _chat_label(event.chat_id)


@client.on(events.NewMessage(pattern=r"^/watch(?:\s+(.+))?$"))
async def cmd_watch(event):
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    raw = event.pattern_match.group(1)
    parsed = _parse_watch_args(raw) if raw else None
    if not parsed:
        await event.reply(
            "<b>Usage</b>\n"
            "<code>/watch Encoder | Anime title</code> — only that anime from that encoder\n"
            "<code>/watch Encoder</code> — everything from that encoder\n\n"
            "The files land in <b>this chat</b>; add a chat id/@username at the end to "
            "send them somewhere else:\n"
            "<code>/watch ASW | Mushoku Tensei -1001234567890</code>\n\n"
            "Titles look like <code>[ASW] Mushoku Tensei - 12 [1080p][ABCD1234].mkv</code>.",
            parse_mode="html",
        )
        return
    encoder, title, chat = parsed
    target, target_name = await _resolve_target(event, chat)
    try:
        rule_id = await rss_manager.db.add_rule(event.sender_id, encoder, title, target, target_name)
    except Exception as exc:  # noqa: BLE001
        log.exception("add_rule failed")
        await event.reply(f"❌ Could not save the rule: {exc}")
        return
    if rule_id is None:
        await event.reply("That rule already exists (same encoder, title and target).")
        return
    what = f"<code>[{encoder}]</code>" + (f" — <code>{title}</code>" if title else " — <b>everything</b> from this encoder")
    await event.reply(
        f"✅ Watching (id <code>{rule_id}</code>): {what}\n"
        f"📤 Matches go to <b>{target_name}</b>.\n"
        "The feed is checked every "
        f"{RSS_POLL_INTERVAL // 60} minutes. /rss shows the queue.",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/watchbulk(?:\s+(.+))?$"))
async def cmd_watchbulk(event):
    """Bulk rule entry: send the encoder once, then any number of titles."""
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    explicit = (event.pattern_match.group(1) or "").strip() or None
    target, target_name = await _resolve_target(event, explicit)
    _bulk_sessions[event.sender_id] = {
        "encoder": None,
        "titles": [],
        "target": target,
        "target_name": target_name,
    }
    await event.reply(
        "📝 <b>Bulk watch mode</b>\n\n"
        "1️⃣ Send the <b>encoder</b> (e.g. <code>ASW</code>)\n"
        "2️⃣ Then send <b>titles</b> — one per message, or several per message "
        "(one per line)\n"
        "3️⃣ Send <code>/end</code> to create all the rules\n\n"
        f"📤 Upload target: <b>{target_name}</b>\n"
        "Send <code>/cancel</code> to abort.",
        parse_mode="html",
    )


@client.on(events.NewMessage(func=_bulk_capture_filter))
async def msg_bulk_capture(event):
    """Capture titles (and the first message as the encoder) in bulk mode."""
    session = _bulk_sessions.get(event.sender_id)
    if not session or not allowed(event):
        return
    lines = [line.strip() for line in event.raw_text.strip().splitlines() if line.strip()]
    if not lines:
        return

    if session["encoder"] is None:
        session["encoder"] = lines[0]
        titles = lines[1:]
        reply = f"🎬 Encoder set to <code>[{session['encoder']}]</code>. Now send titles, then <code>/end</code>."
        for t in titles:
            if t not in session["titles"]:
                session["titles"].append(t)
        if titles:
            reply += f"\n➕ {len(titles)} title(s) captured ({len(session['titles'])} total)."
        await event.reply(reply, parse_mode="html")
        return

    added = 0
    for line in lines:
        if line not in session["titles"]:
            session["titles"].append(line)
            added += 1
    await event.reply(
        f"➕ {added} title(s) captured — {len(session['titles'])} total "
        f"for <code>[{session['encoder']}]</code>. Send <code>/end</code> when done.",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/end$"))
async def cmd_end(event):
    """Finish a bulk session: create one rule per captured title."""
    session = _bulk_sessions.pop(event.sender_id, None)
    if not session or not allowed(event):
        return
    if not rss_manager:
        return
    if not session["encoder"]:
        await event.reply("No encoder was set, so nothing was created. Use /watchbulk to start again.")
        return
    if not session["titles"]:
        await event.reply("No titles were captured, so nothing was created. Use /watchbulk to start again.")
        return

    created, skipped = 0, 0
    for title in session["titles"]:
        rule_id = await rss_manager.db.add_rule(
            event.sender_id, session["encoder"], title, session["target"], session["target_name"]
        )
        if rule_id:
            created += 1
        else:
            skipped += 1
    summary = f"✅ <b>{created}</b> rule(s) created for <code>[{session['encoder']}]</code>"
    if skipped:
        summary += f" · {skipped} already existed"
    await event.reply(
        f"{summary}\n📤 Upload target: <b>{session['target_name']}</b>\n"
        "See them with /watches · the queue with /rss",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/cancel$"))
async def cmd_cancel(event):
    if _bulk_sessions.pop(event.sender_id, None):
        await event.reply("🚫 Cancelled — no rules were created.")


@client.on(events.NewMessage(pattern=r"^/setchannel(?:\s+(.+))?$"))
async def cmd_setchannel(event):
    """Set / show / clear the default upload channel for new rules."""
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    raw = (event.pattern_match.group(1) or "").strip()
    if not raw:
        settings = await rss_manager.db.get_settings(event.sender_id)
        current = (settings or {}).get("default_target") or ""
        if current:
            name = (settings or {}).get("default_target_name") or current
            await event.reply(
                f"📤 Default upload channel: <b>{name}</b> (<code>{current}</code>)\n"
                "Clear it with <code>/setchannel off</code>.",
                parse_mode="html",
            )
        else:
            await event.reply(
                "📤 No default channel set — new rules upload to the chat where you "
                "add them.\nSet one with <code>/setchannel -1001234567890</code> or "
                "<code>/setchannel @mychannel</code>.",
                parse_mode="html",
            )
        return
    if raw.lower() in ("off", "none", "clear", "-"):
        await rss_manager.db.clear_default_target(event.sender_id)
        await event.reply("🧹 Default channel cleared — new rules upload to the chat you add them from.")
        return
    name = await _chat_label(raw)
    await rss_manager.db.set_default_target(event.sender_id, raw, name)
    await event.reply(
        f"📤 Default upload channel set to <b>{name}</b> (<code>{raw}</code>).\n"
        "New /watch and /watchbulk rules will use it unless you name another chat.",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/watches$"))
async def cmd_watches(event):
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    rules = await rss_manager.db.list_rules(event.sender_id)
    settings = await rss_manager.db.get_settings(event.sender_id)
    default_target = (settings or {}).get("default_target") or ""
    if not rules:
        hint = "Add one with /watch — e.g. <code>/watch ASW | Mushoku Tensei</code>."
        if not default_target:
            hint += "\nAdd many at once with /watchbulk, or set a default channel with /setchannel."
        await event.reply(f"No rules yet.\n{hint}", parse_mode="html")
        return
    lines = ["📡 <b>Your auto-download rules</b>", ""]
    if default_target:
        lines.append(
            f"📤 Default channel: <b>{(settings or {}).get('default_target_name') or default_target}</b>"
        )
        lines.append("")
    for r in rules:
        what = f"<code>[{r['encoder']}]</code>" + (f" <code>{r['title']}</code>" if r["title"] else " (all releases)")
        lines.append(f"<code>{r['id']}</code> — {what}\n     📤 {r.get('target_name') or r['target_chat']}")
    lines.append("")
    lines.append("Remove one with <code>/unwatch <id></code>.")
    await event.reply("\n".join(lines), parse_mode="html", link_preview=False)


@client.on(events.NewMessage(pattern=r"^/unwatch(?:\s+(\d+))?$"))
async def cmd_unwatch(event):
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    rule_id = txt(event.pattern_match.group(1)) if event.pattern_match.group(1) else None
    if not rule_id:
        await event.reply("Usage: <code>/unwatch <id></code> (see /watches)", parse_mode="html")
        return
    removed = await rss_manager.db.remove_rule(event.sender_id, int(rule_id))
    await event.reply(
        f"🗑 Rule <code>{rule_id}</code> removed." if removed
        else f"No rule with id <code>{rule_id}</code>.",
        parse_mode="html",
    )


@client.on(events.NewMessage(pattern=r"^/rss$"))
async def cmd_rss(event):
    if not allowed(event):
        return
    if not rss_manager:
        await event.reply("⚠️ The RSS auto-download feature needs a database (set DATABASE_URL).")
        return
    items = await rss_manager.db.get_user_items(event.sender_id)
    rules = await rss_manager.db.list_rules(event.sender_id)
    if not rules:
        await event.reply(
            "You have no auto-download rules. Add one with /watch.",
            buttons=[[Button.inline("➕ Add a rule", "noop")]],
        )
        return
    active = [i for i in items if i["status"] not in ("done", "error")]
    done = [i for i in items if i["status"] == "done"]
    failed = [i for i in items if i["status"] == "error"]

    lines = [
        f"📡 <b>Auto-download</b> — {len(rules)} rule(s)",
        f"⏳ in queue: {len(active)} · ✅ delivered: {len(done)} · ❌ failed: {len(failed)}",
        "",
    ]
    for it in active[:12]:
        label = RSS_STATUS_LABELS.get(it["status"], it["status"])
        lines.append(f"<code>{it['id']}</code> {label}\n     {it['title'][:70]}")
    if len(active) > 12:
        lines.append(f"… and {len(active) - 12} more")
    if failed:
        lines.append("")
        lines.append("<b>Recent failures</b>")
        for it in failed[:5]:
            reason = (it.get("error_message") or "").split("\n")[0][:80]
            lines.append(f"<code>{it['id']}</code> {it['title'][:60]}")
            if reason:
                lines.append(f"     ↳ {reason}")
    if not active and not failed:
        lines.append("<i>Nothing queued — waiting for new releases.</i>")
    await event.reply("\n".join(lines), parse_mode="html", link_preview=False)


@client.on(events.CallbackQuery(pattern=r"^noop$"))
async def cb_noop(event):
    await event.answer()


# ------------------------------------------------------------------- login

async def _start_login(event) -> None:
    """Begin a device-flow login and post the link/code with Done/Cancel buttons."""
    if not auth:
        await event.reply("⚠️ This bot has no OAuth app configured (SEEDR_OAUTH_CLIENT_ID).")
        return
    _pending_logins.pop(event.sender_id, None)
    if await auth.is_logged_in(event.sender_id):
        sc = await auth.client_for(event.sender_id)
        email = (await sc.get_user()).get("profile", {}).get("email", "?")
        await event.reply(
            f"ℹ️ You're already connected as <code>{email}</code>.\n"
            "Use /logout first if you want to switch accounts.",
            parse_mode="html",
        )
        return
    try:
        flow = await auth.start_device_flow()
    except SeedrError as exc:
        await event.reply(f"❌ Could not start login: {exc.reason}")
        return

    status_msg = await event.reply(
        "🔐 <b>Connect your Seedr account</b>\n\n"
        f"1. Open <a href=\"{flow['verification_uri_complete']}\">this link</a>\n"
        f"2. Enter the code: <code>{flow['user_code']}</code>\n"
        "3. Approve access\n\n"
        "Then tap <b>Done</b> below. The code is valid for 30 minutes.",
        buttons=[
            [Button.inline("✅ Done", "logindone")],
            [Button.inline("❌ Cancel", "logincancel")],
        ],
        parse_mode="html",
        link_preview=False,
    )
    _pending_logins[event.sender_id] = {"flow": flow, "message": status_msg}


@client.on(events.NewMessage(pattern=r"^/login"))
async def cmd_login(event):
    if not allowed(event):
        return
    await _start_login(event)


@client.on(events.CallbackQuery(pattern=r"^login$"))
async def cb_login_button(event):
    await _start_login(event)
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^logindone$"))
async def cb_login_done(event):
    """Check whether the device code was approved, then finish the login."""
    pending = _pending_logins.get(event.sender_id)
    if not pending:
        await event.answer("No login in progress — send /login to start.", alert=True)
        return
    flow = pending["flow"]
    await event.answer("Checking with Seedr…")
    try:
        token = await auth.poll_for_token(
            flow["device_code"], interval=2, timeout=20
        )
    except SeedrError:
        await event.answer(
            "⏳ Not approved yet. Open the link, enter the code, approve, then tap Done again.",
            alert=True,
        )
        return
    token["obtained_at"] = time.time()
    await auth.store.set(event.sender_id, token)
    try:
        sc = await auth.client_for(event.sender_id)
        email = (await sc.get_user()).get("profile", {}).get("email", "your account")
    except SeedrError as exc:
        await edit_status(pending["message"], f"❌ Connected, but couldn't read the profile: {exc.reason}")
        return
    await edit_status(
        pending["message"],
        f"✅ <b>Connected</b> as <code>{email}</code>\n"
        "You can now use /files, /tasks, or send a magnet.",
        buttons=[[Button.inline("📂 Open files", "files:root")]],
    )
    _pending_logins.pop(event.sender_id, None)


@client.on(events.CallbackQuery(pattern=r"^logincancel$"))
async def cb_login_cancel(event):
    if _pending_logins.pop(event.sender_id, None):
        await event.edit("🚫 Login cancelled. Use /login whenever you're ready.")
    else:
        await event.answer("Nothing to cancel.", alert=True)


@client.on(events.NewMessage(pattern=r"^/logout"))
async def cmd_logout(event):
    if not allowed(event):
        return
    if not auth or not await auth.is_logged_in(event.sender_id):
        await event.reply("You're not connected via /login.")
        return
    await auth.revoke(event.sender_id)
    await event.reply("👋 Disconnected. Your Seedr tokens were revoked.")


@client.on(events.NewMessage(pattern=r"^/me"))
async def cmd_me(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    data = await sc.get_user()
    p = data.get("profile", {})
    a = data.get("account", {})
    storage = a.get("storage", {})
    logged_in = bool(auth) and await auth.is_logged_in(event.sender_id)
    via = "OAuth (/login)" if logged_in else "owner token (PAT)"
    await event.reply(
        f"👤 <b>{p.get('email', '?')}</b>\n"
        f"Connected via: {via}\n"
        f"💾 {human_size(storage.get('used'))} / {human_size(storage.get('limit'))}\n"
        f"Premium: {'yes' if a.get('is_premium') else 'no'}",
        parse_mode="html",
    )


# --------------------------------------------------------------- adding

@client.on(events.NewMessage(pattern=r"^/magnet\s+(\S+)"))
async def cmd_magnet(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    magnet = txt(event.pattern_match.group(1))
    status = await event.reply("➕ Adding magnet…")
    await add_task_and_follow(sc, event.chat_id, magnet, status)


@client.on(events.NewMessage(func=lambda e: bool(MAGNET_RE.match(e.raw_text or ""))))
async def msg_magnet(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    status = await event.reply("➕ Adding magnet…")
    await add_task_and_follow(sc, event.chat_id, event.raw_text.strip(), status)


@client.on(
    events.NewMessage(
        func=lambda e: bool(e.file and e.file.name and e.file.name.lower().endswith(".torrent"))
    )
)
async def msg_torrent(event):
    if not allowed(event):
        return
    sc = await resolve_client(event)
    if not sc:
        return
    status = await event.reply(f"➕ Fetching <b>{event.file.name}</b>…", parse_mode="html")
    path = await event.download_media(DOWNLOAD_DIR)
    if not path:
        await edit_status(status, "❌ Failed to fetch the .torrent file.")
        return
    content = Path(path).read_bytes()
    fname = Path(path).name
    try:
        res = await sc.add_torrent_file(fname, content)
    except SeedrError as exc:
        await edit_status(status, f"❌ {exc.reason}")
        return
    finally:
        Path(path).unlink(missing_ok=True)

    task_id = res.get("user_torrent_id")
    await edit_status(status, f"✅ Added torrent <b>{res.get('title', fname)}</b>. Watching progress…")
    task = await sc.wait_for_task(task_id, timeout=900, poll_interval=5)
    folder_id = task.folder or res.get("folder_id")
    buttons = []
    if folder_id:
        buttons.append([Button.inline("📂 Open folder", f"files:{folder_id}")])
    buttons.append([Button.inline("📋 Tasks", "tasks")])
    await edit_status(
        status, f"✅ <b>{task.name}</b> — {task.state} ({human_size(task.size)}).", buttons=buttons
    )


# ------------------------------------------------------------- callbacks

@client.on(events.CallbackQuery(pattern=r"^menu$"))
async def cb_menu(event):
    sc = await resolve_client(event)
    if not sc:
        return
    q = await sc.get_quota()
    await event.edit(
        f"🌱 <b>Seedr Bot</b>\n\n💾 {human_size(q['used'])} / {human_size(q['limit'])} used",
        buttons=[
            [Button.inline("📂 Files", "files:root"), Button.inline("📋 Tasks", "tasks")],
            [Button.inline("💾 Quota", "quota")],
        ],
        parse_mode="html",
    )
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^quota$"))
async def cb_quota(event):
    sc = await resolve_client(event)
    if not sc:
        return
    q = await sc.get_quota()
    await event.answer(
        f"Used {human_size(q['used'])} of {human_size(q['limit'])} "
        f"({'premium' if q['premium'] else 'free'})",
        alert=True,
    )


@client.on(events.CallbackQuery(pattern=r"^tasks$"))
async def cb_tasks(event):
    sc = await resolve_client(event)
    if not sc:
        return
    tasks = await sc.list_tasks()
    if not tasks:
        await event.edit("No tasks.", buttons=[[Button.inline("🔄 Refresh", "tasks")]])
        await event.answer()
        return
    await event.edit(render_tasks(tasks), buttons=task_buttons(tasks), parse_mode="html", link_preview=False)
    await event.answer("Refreshed")


@client.on(events.CallbackQuery(pattern=r"^task:(\d+)$"))
async def cb_task_info(event):
    sc = await resolve_client(event)
    if not sc:
        return
    task = await sc.get_task(txt(event.pattern_match.group(1)))
    buttons = []
    if task.folder:
        buttons.append([Button.inline("📂 Open folder", f"files:{task.folder}")])
    buttons.append([Button.inline("🗑 Delete", f"deltask:{task.id}"), Button.inline("🔄", "tasks")])
    await event.edit(
        "\n".join(["📋 <b>Task detail</b>", "", task_line(task)]),
        buttons=buttons,
        parse_mode="html",
        link_preview=False,
    )
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^deltask:(\d+)$"))
async def cb_task_delete(event):
    sc = await resolve_client(event)
    if not sc:
        return
    task_id = txt(event.pattern_match.group(1))
    try:
        await sc.delete_task(task_id)
        await event.answer("Task deleted")
    except SeedrError as exc:
        await event.answer(f"Delete failed: {exc.reason}", alert=True)
        return
    await cb_tasks(event)


@client.on(events.CallbackQuery(pattern=r"^files:(.+)$"))
async def cb_files(event):
    key = txt(event.pattern_match.group(1))
    await show_files(event, key)
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^back:(\d+)$"))
async def cb_back(event):
    sc = await resolve_client(event)
    if not sc:
        return
    folder_id = txt(event.pattern_match.group(1))
    info = await sc.get_folder(folder_id)
    parent = info.get("parent", -1)
    await event.answer()
    # parent -1/0 means the account root; root renders as "root"
    await show_files(event, "root" if parent in (-1, 0) else str(parent))


@client.on(events.CallbackQuery(pattern=r"^info:(\d+)$"))
async def cb_file_info(event):
    sc = await resolve_client(event)
    if not sc:
        return
    file_id = txt(event.pattern_match.group(1))
    try:
        data = await sc.get_file(file_id)
    except SeedrError as exc:
        await event.answer(f"Error: {exc.reason}", alert=True)
        return
    await event.edit(
        f"📄 <b>{data.get('name', file_id)}</b>\n"
        f"Size: {human_size(data.get('size'))}\n"
        f"Folder: {data.get('folder_path', data.get('folder_id', '?'))}\n"
        f"Updated: {data.get('last_update', '?')}",
        buttons=[
            [Button.inline("⬇️ Download", f"dl:{file_id}"), Button.inline("🔗 Link", f"link:{file_id}")],
            [Button.inline("🗑 Delete", f"delcf:x:{file_id}")],
            [Button.inline("⬅️ Back", f"files:{data.get('folder_id', 'root')}")],
        ],
        parse_mode="html",
    )
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^dl:(\d+)$"))
async def cb_download(event):
    sc = await resolve_client(event)
    if not sc:
        return
    file_id = txt(event.pattern_match.group(1))
    await event.answer("Starting download…")
    try:
        f = sc.make_file(await sc.get_file(file_id))
    except SeedrError as exc:
        await event.answer(f"Error: {exc.reason}", alert=True)
        return
    msg = await event.get_message()
    await send_seedr_file(sc, event.chat_id, f, msg)


@client.on(events.CallbackQuery(pattern=r"^zip:(\d+)$"))
async def cb_zip(event):
    sc = await resolve_client(event)
    if not sc:
        return
    folder_id = txt(event.pattern_match.group(1))
    await event.answer("Creating archive…")
    info = await sc.get_folder(folder_id)
    msg = await event.get_message()
    await send_folder_zip(sc, event.chat_id, int(folder_id), info.get("path", f"folder-{folder_id}"), msg)


@client.on(events.CallbackQuery(pattern=r"^link:(\d+)$"))
async def cb_file_link(event):
    """Reply with a direct Seedr download URL for a single file."""
    sc = await resolve_client(event)
    if not sc:
        return
    file_id = txt(event.pattern_match.group(1))
    try:
        url, name = await sc.file_download_url(file_id)
    except SeedrError as exc:
        await event.answer(f"Error: {exc.reason}", alert=True)
        return
    await event.answer("Link ready")
    await event.reply(
        f"🔗 <b>{name}</b>\n<code>{url}</code>\n\n"
        "<i>Direct Seedr link — valid for a few hours.</i>",
        parse_mode="html",
        link_preview=False,
    )


@client.on(events.CallbackQuery(pattern=r"^zlink:(\d+)$"))
async def cb_folder_zip_link(event):
    """Create the folder's ZIP in Seedr and reply with its direct URL."""
    sc = await resolve_client(event)
    if not sc:
        return
    folder_id = txt(event.pattern_match.group(1))
    await event.answer("Creating archive…")
    try:
        info = await sc.get_folder(folder_id)
        url = await sc.create_archive([int(folder_id)])
    except SeedrError as exc:
        await event.reply(f"❌ {exc.reason}")
        return
    name = info.get("path", f"folder-{folder_id}")
    await event.reply(
        f"🔗 <b>{name}.zip</b>\n<code>{url}</code>\n\n"
        "<i>Direct Seedr ZIP link — valid for a few hours.</i>",
        parse_mode="html",
        link_preview=False,
    )


# -------------------------------------------------------------- deleting

@client.on(events.CallbackQuery(pattern=r"^delcf:(f|x):(\d+)$"))
async def cb_delete_confirm(event):
    """Ask before deleting (kind: f=folder, x=file)."""
    sc = await resolve_client(event)
    if not sc:
        return
    kind = txt(event.pattern_match.group(1))
    item_id = txt(event.pattern_match.group(2))
    try:
        if kind == "f":
            info = await sc.get_folder(item_id)
            name = info.get("path", item_id)
            what = "folder"
            parent = info.get("parent", -1)
        else:
            info = await sc.get_file(item_id)
            name = info.get("name", item_id)
            what = "file"
            parent = info.get("folder_id", -1)
    except SeedrError as exc:
        await event.answer(f"Error: {exc.reason}", alert=True)
        return
    size = info.get("size")
    await event.edit(
        f"🗑 <b>Delete this {what}?</b>\n\n"
        f"<b>{name}</b>\n"
        + (f"Size: {human_size(size)}\n" if size else "")
        + "\n⚠️ This cannot be undone.",
        buttons=[
            [Button.inline("🗑 Yes, delete", f"dely:{kind}:{item_id}")],
            [Button.inline("❌ Cancel", f"delno:{kind}:{item_id}:{parent}")],
        ],
        parse_mode="html",
    )
    await event.answer()


@client.on(events.CallbackQuery(pattern=r"^dely:(f|x):(\d+)$"))
async def cb_delete_do(event):
    sc = await resolve_client(event)
    if not sc:
        return
    kind = txt(event.pattern_match.group(1))
    item_id = txt(event.pattern_match.group(2))
    # remember where to return afterwards
    try:
        if kind == "f":
            parent = (await sc.get_folder(item_id)).get("parent", -1)
            await sc.delete_folder(item_id)
        else:
            parent = (await sc.get_file(item_id)).get("folder_id", -1)
            await sc.delete_file(item_id)
    except SeedrError as exc:
        await event.answer(f"Delete failed: {exc.reason}", alert=True)
        return
    await event.answer(f"Deleted")
    await show_files(event, "root" if parent in (-1, 0) else str(parent))


@client.on(events.CallbackQuery(pattern=r"^delno:(f|x):(\d+):(-?\d+)$"))
async def cb_delete_cancel(event):
    kind = txt(event.pattern_match.group(1))
    parent = txt(event.pattern_match.group(3))
    await event.answer("Cancelled")
    await show_files(event, "root" if parent in (-1, 0) else str(parent))


# --------------------------------------------------------------------- main

async def main():
    global auth, rss_manager, rss_watcher
    attempt = 0
    store = None
    stop_event = asyncio.Event()
    rss_tasks: list[asyncio.Task] = []
    try:
        while True:
            attempt += 1
            try:
                if store is None:
                    store = await build_store()  # Postgres if DATABASE_URL is set, else users.json
                    auth = (
                        SeedrAuth(SEEDR_OAUTH_CLIENT_ID, SEEDR_OAUTH_CLIENT_SECRET, store)
                        if SEEDR_OAUTH_CLIENT_ID
                        else None
                    )
                    if isinstance(store, Database):
                        rss_manager = RssQueueManager(
                            store, client, auth, DOWNLOAD_DIR, _RssConfig()
                        )
                        rss_watcher = RssWatcher(
                            store,
                            RSS_FEED_URL,
                            RSS_POLL_INTERVAL,
                            on_match=rss_manager.enqueue,
                        )
                    else:
                        log.warning("RSS auto-download disabled: set DATABASE_URL to enable it")

                await client.start(bot_token=TG_BOT_TOKEN)
                me = await client.get_me()
                log.info("Bot @%s is up (owner restriction: %s)", me.username, OWNER_ID or "none")

                if rss_watcher and not rss_tasks:
                    await requeue_pending(store, rss_manager.enqueue)
                    rss_tasks = [
                        asyncio.create_task(rss_watcher.watch_loop(stop_event), name="rss-watch"),
                        asyncio.create_task(
                            rss_manager.reconcile_loop(stop_event), name="rss-reconcile"
                        ),
                    ]
                    log.info("RSS auto-download active")

                await client.run_until_disconnected()
                break  # clean shutdown (e.g. Ctrl+C)
            except (ConnectionError, OSError) as exc:
                # transient network trouble: Telethon bails after N attempts — we restart it.
                # Disconnect first: connect() spawns a new update-dispatch loop, and a
                # stale one (blocked on a long deadline) would double-handle every update.
                log.warning("Telegram connection lost (%s); restarting (attempt %d)", exc, attempt + 1)
                try:
                    await client.disconnect()
                except Exception:
                    pass
                await asyncio.sleep(min(5 * attempt, 30))
            except KeyboardInterrupt:
                log.info("Shutting down")
                break
    finally:
        stop_event.set()
        for t in rss_tasks:
            t.cancel()
        if rss_tasks:
            await asyncio.gather(*rss_tasks, return_exceptions=True)
        if rss_manager:
            await rss_manager.shutdown()
        if owner_client:
            await owner_client.close()
        if auth:
            await auth.close()
        if isinstance(store, Database):
            await store.close()


if __name__ == "__main__":
    asyncio.run(main())