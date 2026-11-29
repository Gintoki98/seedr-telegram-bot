"""Scripted end-to-end test: drives the running bot's pipelines against the
live Telegram chat (magnet add, folder browse, single-file download, folder ZIP).

Run while no other instance of bot.py holds the session file:
    .venv/bin/python e2e_test.py
It leaves the bot online afterwards so you can click the buttons yourself.
"""

import asyncio
import os
import sys

PROJECT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, PROJECT)
os.chdir(PROJECT)

import bot  # noqa: E402  (import after chdir so .env and session resolve)

MAGNET = (
    "magnet:?xt=urn:btih:bf97c55211dae6196d36c2fbe3049fbc2a7bd6e7"
    "&dn=%5Bsandoe41%5D%20Celia-sensei%27s%20Exciting%20Magical%20Classroom%20Ep.%2020%20Eng.%20subtitles"
    "&tr=http%3A%2F%2Fnyaa.tracker.wf%3A7777%2Fannounce"
    "&tr=udp%3A%2F%2Fopen.stealth.si%3A80%2Fannounce"
    "&tr=udp%3A%2F%2Ftracker.opentrackr.org%3A1337%2Fannounce"
    "&tr=udp%3A%2F%2Fexodus.desync.com%3A6969%2Fannounce"
    "&tr=udp%3A%2F%2Ftracker.torrent.eu.org%3A451%2Fannounce"
)
CHAT = bot.OWNER_ID
FOLDER = 1437406177   # "[sandoe41] Celia-sensei's ... Ep. 20 Eng. subtitles"
FILE = 6014346688     # the .ass subtitle inside it


class FakeEvent:
    """Minimal CallbackQuery stand-in backed by a real editable message."""

    def __init__(self, message, sender_id):
        self.message = message
        self.sender_id = sender_id
        self.answers = []

    async def answer(self, text=None, alert=False):
        self.answers.append(text)
        print(f"  [answer] {text}")

    async def edit(self, text, buttons=None, parse_mode=None, link_preview=None):
        try:
            await self.message.edit(
                text, buttons=buttons, parse_mode=parse_mode, link_preview=link_preview
            )
        except Exception as exc:  # noqa: BLE001
            print(f"  [edit] suppressed: {exc}")


async def main():
    await bot.client.start(bot_token=bot.TG_BOT_TOKEN)
    me = await bot.client.get_me()
    sc = bot.owner_client
    print(f"bot online: @{me.username}")

    print("\n--- 1/4 add magnet (already in account) ---")
    m1 = await bot.client.send_message(CHAT, "🧪 E2E 1/4 — add magnet")
    await bot.add_task_and_follow(sc, CHAT, MAGNET, m1)

    print("\n--- 2/4 browse root ---")
    m2 = await bot.client.send_message(CHAT, "🧪 E2E 2/4 — browse")
    await bot.show_files(FakeEvent(m2, CHAT), "root")

    print("\n--- 2b/4 open folder ---")
    m2b = await bot.client.send_message(CHAT, "🧪 open folder")
    await bot.show_files(FakeEvent(m2b, CHAT), str(FOLDER))

    print("\n--- 3/4 single file download ---")
    m3 = await bot.client.send_message(CHAT, "🧪 E2E 3/4 — file download")
    data = await sc.get_file(FILE)
    await bot.send_seedr_file(sc, CHAT, sc.make_file(data), m3)

    print("\n--- 4/4 folder ZIP ---")
    m4 = await bot.client.send_message(CHAT, "🧪 E2E 4/4 — folder ZIP")
    info = await sc.get_folder(FOLDER)
    await bot.send_folder_zip(sc, CHAT, FOLDER, info["path"], m4)

    print("\n--- tasks + quota renders ---")
    tasks = await sc.list_tasks()
    await bot.client.send_message(
        CHAT, bot.render_tasks(tasks), buttons=bot.task_buttons(tasks)
    )
    await asyncio.sleep(2)

    await bot.client.send_message(
        CHAT, "✅ All 4 flows done — the bot stays online; click around and try /help"
    )
    print("\nALL FLOWS COMPLETED")
    await bot.client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())