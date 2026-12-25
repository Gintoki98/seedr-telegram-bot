# Seedr Telegram Bot

Manage your [Seedr](https://seedr.cc) cloud from Telegram — add magnets/torrents, watch
progress, browse folders, download files (single files or whole folders as ZIP), get
direct download links, and delete things.

Built with [Telethon](https://github.com/LonamiWebs/Telethon) (bot-token only, no phone
number) against the Seedr REST API (`https://v2.seedr.cc/api/v0.1/p`).

## Setup

1. **Python 3.10+** and the dependencies (a `.venv` is already created in this folder):

   ```bash
   .venv/bin/pip install -r requirements.txt
   ```

2. **Telegram credentials** (`.env`, see `.env.example`):

   | Variable | Where to get it |
   |---|---|
   | `TG_BOT_TOKEN` | [@BotFather](https://t.me/BotFather) → `/newbot` |
   | `TG_API_ID` / `TG_API_HASH` | [my.telegram.org](https://my.telegram.org) → API development tools |

   Telethon needs `api_id`/`api_hash` even for bots (the token alone is not enough for
   the MTProto layer).

3. **Seedr credentials** (`.env`):

   - **OAuth app** (required for `/login`): create one at
     <https://v2.seedr.cc/api/v0.1/console/developer> (+ Create New App) with scopes
     `profile account.read settings.read files.read files.write tasks.read tasks.write archives.manage`.
     Put its client id/secret in `SEEDR_OAUTH_CLIENT_ID` / `SEEDR_OAUTH_CLIENT_SECRET`.
   - **Owner PAT** (optional): a Personal Access Token at
     <https://v2.seedr.cc/api/v0.1/console/tokens> in `SEEDR_TOKEN`. This gives the
     `OWNER_ID` account instant access without `/login`; everyone else uses `/login`.

4. **Run**:

   ```bash
   .venv/bin/python bot.py
   ```

   Optional: set `OWNER_ID` to your Telegram user id (find it via [@userinfobot](https://t.me/userinfobot))
   so only you can use the bot. Leave it empty to let anyone use the bot — each person
   connects their own Seedr account with `/login`.

## Deploying on Coolify (or any always-on host)

The bot is a long-running worker (it opens no ports). Coolify: create a new
**Dockerfile** application from this repo, set the environment variables
(`TG_*`, `SEEDR_TOKEN`, `SEEDR_OAUTH_*`, `OWNER_ID`, `DATABASE_URL`), and
deploy — no port mapping or health check needed.

**PostgreSQL is required when the filesystem is not persistent.** Set
`DATABASE_URL` and every user's login tokens are stored in Postgres
(table `bot_users`, created automatically on first boot); the legacy
`users.json` is imported once, so existing `/login`s survive the move.
Without `DATABASE_URL` the bot falls back to a local `users.json`.

Set `DOWNLOAD_DIR` to a persistent path if you want temp download files to
survive restarts (they are deleted right after sending anyway).

## Auto-download from an RSS feed (nyaa)

With `DATABASE_URL` set, the bot can watch an RSS feed and automatically pull
matching releases through Seedr into Telegram:

```
/watch ASW                      # everything from encoder ASW
/watch ASW | Mushoku Tensei     # only that anime from that encoder
/watchbulk                      # add many rules: encoder once, then titles, /end
/setchannel <id|@chan>          # default upload channel for new rules
/watches                        # list your rules
/unwatch <id>                   # remove a rule
/rss                            # queue status
```

Releases are matched on the `[Encoder] Rest...` title format nyaas releases use
(exact encoder, optional title substring). Each rule carries an **upload
target**, resolved in this order: an explicit chat id/@username appended to the
command (`/watch ASW | Mushoku Tensei -1001234567890`) → your default channel
from `/setchannel` → the chat where you ran the command.

**Adding many rules at once** (`/watchbulk`): start the mode, send the encoder
once, then send titles — one per message or several per message (one per line).
`/end` creates every rule in one go, `/cancel` aborts. So a whole season of
follows is three steps:

```
/watchbulk
Erai-raws
Frieren
Apothecary Diaries
/end
```

For every match the bot adds the torrent to **your** Seedr account, waits for
it to finish, streams each file to the target chat with a live progress
message, **deletes the file from Seedr** (freeing space for the next release),
and cleans up. Free accounts process one release at a time and retry while
Seedr's queue is full; transient Seedr 5xx/429 responses are retried with
exponential backoff, and torrent-add calls are serialized across users to avoid
bursts. Interrupted items resume after a restart, and failures
DM the rule owner. Files too large for Telegram ( > ~2 GB) fall back to a
direct download link instead. Magnet-link and `.torrent`-link feed entries are
both supported.

## Usage

| You send | The bot does |
|---|---|
| `/start` | Menu with buttons |
| `/login` | Connects **your own** Seedr account via an OAuth 2.0 device flow: the bot shows a link + short code, you approve it in your browser, tap **Done**, done |
| `/me` | Shows the connected account, storage and how it's connected |
| `/logout` | Revokes the tokens and disconnects |
| `magnet:?xt=...` (or `/magnet <link>`) | Adds it to Seedr, then reports live progress until it finishes |
| a `.torrent` file | Same, from the file |
| `/dropbox <shared link>` (or just send the link) | Downloads the file/folder straight from Dropbox to the host and uploads it to Telegram — no Seedr account needed |
| `/tasks` | Lists tasks with progress, delete buttons |
| `/files` | Browses folders — open subfolders, download individual files (⬇️), get a 🔗 direct download link, 📦 ZIP a whole folder (or its 🔗 link), or 🗑 delete (with confirmation) |
| `/quota` | Storage used/limit |

Downloads stream through the bot: Seedr → server → Telegram. Single files use
`GET /download/file/{id}/url` (signed temp URL); folders are archived with
`PUT /download/archive/init/{uuid}` (`archive_arr: [{"id": <folder>, "type": "folder"}]`)
and the resulting ZIP is sent. The 🔗 buttons return those same signed URLs so you can
pull the file with any browser or download manager instead of through Telegram.
Deletions use `DELETE /fs/file/{id}` and `DELETE /fs/folder/{id}`.

Dropbox transfers (`extra.py`) bypass Seedr entirely: the host downloads the
shared file (or a shared folder as .zip) and re-uploads it to Telegram,
bounded to two concurrent transfers and Telegram's ~2 GB bot limit.

## User accounts

Tokens are stored per Telegram user id — in Postgres when `DATABASE_URL` is set
(table `bot_users`, auto-created), otherwise in a local `users.json`. Access and
refresh tokens are refreshed automatically an hour before expiry. The OAuth app in
the Seedr console is currently a *private* app, which allows up to 5 testers — the
first 5 users who authorize are added automatically. To serve more users, complete
the app's publication requirements (description 20+ chars, Terms of Service) in the
developer console and submit it for review.

## Notes & limits

- Bots can upload files up to ~2 GB via MTProto (4 GB if your account is Premium);
  larger files are refused with a message instead of failing. Direct 🔗 links have
  no such limit.
- Direct 🔗 links are signed Seedr URLs that expire after a few hours.
- Free Seedr accounts allow only 1 concurrent torrent — a second one lands in the
  wishlist (the bot tells you when that happens).
- Downloaded temp files live in `./downloads/` and are deleted after sending
  (override with `DOWNLOAD_DIR`).
- `cryptg` (in requirements) is auto-detected by Telethon and speeds up its
  encryption layer.
- The bot auto-reconnects through Telegram network drops instead of exiting.

## Files

- `bot.py` — Telethon handlers, inline keyboards, download/upload pipeline
- `seedr_api.py` — async Seedr API client (verified against the live API)
- `auth.py` — OAuth 2.0 device-flow login + token-store interface
- `db.py` — Postgres token store + RSS tables (with one-time `users.json` import)
- `rss.py` — feed poller + `[Encoder] Title` matcher
- `rss_worker.py` — per-user auto-download queue (Seedr → Telegram → cleanup)
- `extra.py` — Dropbox shared-link → host → Telegram transfers
- `e2e_test.py` — scripted smoke test that drives all flows against your chat
- `Dockerfile` / `.dockerignore` — container build for Coolify
- `.env` / `.env.example` — credentials