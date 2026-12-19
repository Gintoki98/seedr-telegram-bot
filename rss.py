"""RSS feed watcher for auto-downloading releases into Seedr.

Polls a nyaa.si RSS feed, parses `[Encoder] Rest...` release titles, and queues
every release that matches one of a user's rules (encoder + optional title
substring) for the RSS worker to download through Seedr and deliver to
Telegram.

Dedupe: the `UNIQUE (tg_id, guid)` key on rss_queue is the "already seen"
marker — the feed window is small (recent releases only), so re-scanning it
each cycle is cheap and a rule added later still picks up what's in the feed.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, Dict, List, Optional

import aiohttp
import feedparser

logger = logging.getLogger("seedr-rss")

TITLE_RE = re.compile(r"^\[(?P<encoder>[^\]]+)\]\s*(?P<rest>.+)$")

# nyaa exposes sizes like "1.3 GiB" / "528.4 MiB" in the nyaa: namespace.
_SIZE_UNITS = {
    "B": 1,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
    "TIB": 1024**4,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
}
SIZE_RE = re.compile(r"([\d.]+)\s*([A-Za-z]+)")

USER_AGENT = (
    "Mozilla/5.0 (compatible; SeedrRssBot/1.0; "
    "+https://github.com/Gintoki98/seedr-telegram-bot)"
)

# Trackers attached to magnets built from the feed's info hash. The first is
# nyaa's own; the rest are the long-standing public ones nyaa also lists.
MAGNET_TRACKERS = [
    "http://nyaa.tracker.wf:7777/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.torrent.eu.org:451/announce",
]


def build_magnet(info_hash: str, title: str) -> str:
    """magnet: URI from a torrent info hash + display name (+ trackers)."""
    from urllib.parse import quote

    parts = [f"magnet:?xt=urn:btih:{info_hash}", f"dn={quote(title)}"]
    parts += [f"tr={quote(t)}" for t in MAGNET_TRACKERS]
    return "&".join(parts)


def parse_size_to_bytes(size_str: Optional[str]) -> int:
    if not size_str:
        return 0
    match = SIZE_RE.match(size_str.strip())
    if not match:
        return 0
    value, unit = match.groups()
    multiplier = _SIZE_UNITS.get(unit.upper(), 0)
    try:
        return int(float(value) * multiplier)
    except ValueError:
        return 0


def parse_title(title: str) -> Optional[Dict[str, str]]:
    match = TITLE_RE.match(title.strip())
    if not match:
        return None
    return {"encoder": match.group("encoder").strip(), "rest": match.group("rest").strip()}


def best_matching_rule(parsed: Dict[str, str], rules: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The most specific rule matching this release: encoder must match exactly
    (case-insensitive); a rule with a title must contain it (case-insensitive).
    Title-specific rules beat encoder-only rules; longest title wins ties."""
    encoder = parsed["encoder"].lower()
    rest = parsed["rest"].lower()

    titled = [
        r
        for r in rules
        if r["encoder"].strip().lower() == encoder
        and (r.get("title") or "").strip()
        and r["title"].strip().lower() in rest
    ]
    if titled:
        return max(titled, key=lambda r: len(r["title"]))
    for r in rules:
        if r["encoder"].strip().lower() == encoder and not (r.get("title") or "").strip():
            return r
    return None


class RssWatcher:
    """Polls the feed and enqueues matches. One instance for the whole bot."""

    def __init__(self, db, feed_url: str, poll_interval: int, on_match=None):
        self.db = db
        self.feed_url = feed_url
        self.poll_interval = poll_interval
        self.on_match = on_match  # async callable(tg_id, item_id) when something is queued

    async def fetch_entries(self) -> List[Dict[str, Any]]:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                self.feed_url,
                headers={"User-Agent": USER_AGENT},
                timeout=aiohttp.ClientTimeout(total=45, sock_read=45),
            ) as resp:
                resp.raise_for_status()
                text = await resp.text()

        def _parse():
            return feedparser.parse(text)

        feed = await asyncio.to_thread(_parse)
        if feed.bozo and not feed.entries:
            logger.warning("Feed parse issue (%s); skipping cycle", getattr(feed, "bozo_exception", "?"))
        return feed.entries

    async def poll_once(self) -> int:
        """One feed pass over every user's rules. Returns items enqueued."""
        rules_by_user: Dict[int, List[Dict[str, Any]]] = {}
        for rule in await self.db.list_all_rules():
            rules_by_user.setdefault(rule["tg_id"], []).append(rule)
        if not rules_by_user:
            return 0

        try:
            entries = await self.fetch_entries()
        except Exception:
            logger.exception("Failed to fetch RSS feed %s", self.feed_url)
            return 0

        enqueued = 0
        for tg_id, rules in rules_by_user.items():
            for entry in entries:
                guid = entry.get("id") or entry.get("link")
                title = entry.get("title", "")
                if not guid or not title:
                    continue

                parsed = parse_title(title)
                if parsed is None:
                    continue

                rule = best_matching_rule(parsed, rules)
                if rule is None:
                    continue

                # Prefer a magnet built from the feed's info hash over the .torrent
                # download URL: the magnet path proved far more reliable against
                # Seedr than re-uploading .torrent files.
                info_hash = entry.get("nyaa_infohash")
                if info_hash:
                    torrent_url = build_magnet(info_hash, title)
                else:
                    torrent_url = entry.get("link", "") or guid
                size_bytes = parse_size_to_bytes(entry.get("nyaa_size") or entry.get("size"))
                item_id = await self.db.enqueue_item(
                    tg_id=tg_id,
                    rule_id=rule["id"],
                    guid=guid,
                    title=title,
                    torrent_url=torrent_url,
                    size_bytes=size_bytes,
                    target_chat=rule["target_chat"],
                )
                if item_id:
                    logger.info("Queued for user %s: %s (%s)", tg_id, title, rule["encoder"])
                    enqueued += 1
                    if self.on_match:
                        try:
                            await self.on_match(tg_id, item_id)
                        except Exception:
                            logger.exception("on_match callback failed")
        return enqueued

    async def watch_loop(self, stop_event: asyncio.Event):
        logger.info("RSS watcher started: %s (every %ss)", self.feed_url, self.poll_interval)
        while not stop_event.is_set():
            try:
                count = await self.poll_once()
                if count:
                    logger.info("RSS: %d new item(s) queued", count)
            except Exception:
                logger.exception("Error in RSS poll cycle")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass


async def requeue_pending(db, on_match) -> int:
    """Re-enqueue items left pending by a previous run (Postgres persistence)."""
    pending = await db.get_pending_items()
    for item in pending:
        try:
            await on_match(item["tg_id"], item["id"])
        except Exception:
            logger.exception("Failed to requeue item %s", item["id"])
    if pending:
        logger.info("Re-enqueued %d pending RSS item(s)", len(pending))
    return len(pending)