"""Maintain one editable music status message per Discord text channel."""

import asyncio
from collections import defaultdict
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
import logging
from pathlib import Path
import sqlite3

from aiohttp import ClientError
import discord

import messages


log = logging.getLogger("discord.music")
STATE_FILE = Path(__file__).resolve().with_name("music-panel.sqlite3")


class _PageButtons(discord.ui.View):
    def __init__(self, owner):
        super().__init__(timeout=None)
        self.owner = owner
        self.previous.label = messages.PREVIOUS_PAGE
        self.next_page.label = messages.NEXT_PAGE

    @discord.ui.button(custom_id="music-panel:previous", style=discord.ButtonStyle.secondary)
    async def previous(self, interaction, button):
        await interaction.response.defer()
        await self.owner._turn(interaction.channel, interaction.message.id, -1)

    @discord.ui.button(custom_id="music-panel:next", style=discord.ButtonStyle.secondary)
    async def next_page(self, interaction, button):
        await interaction.response.defer()
        await self.owner._turn(interaction.channel, interaction.message.id, 1)


@dataclass
class _Panel:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    message: discord.Message | discord.PartialMessage | None = None
    restored: bool = False
    saved: bool = False
    deleted_id: int | None = None
    render: Callable[[], list[str]] | None = None
    page: int = 0
    last_output: tuple | None = None
    buttons: _PageButtons | None = None

    def clear_message(self):
        self.message = None
        self.last_output = None
        self.deleted_id = None
        self.saved = False
        if self.buttons is not None:
            self.buttons.stop()
            self.buttons = None


class StatusPanels:
    def __init__(self, path=STATE_FILE):
        self.path = path
        self._channels = defaultdict(_Panel)

    def _message_id(self, channel_id, message_id=None):
        # Called only on restoration or replacement. Progress edits do not write to disk.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS status_panels "
                       "(channel_id INTEGER PRIMARY KEY, message_id INTEGER NOT NULL)")
            if message_id is not None:
                db.execute("INSERT OR REPLACE INTO status_panels VALUES (?, ?)", (channel_id, message_id))
                return message_id
            row = db.execute("SELECT message_id FROM status_panels WHERE channel_id = ?", (channel_id,)).fetchone()
            return row[0] if row else None

    def deleted(self, channel_id, message_id):
        panel = self._channels.get(channel_id)
        if panel is not None and panel.message is not None and panel.message.id == message_id:
            panel.deleted_id = message_id

    async def show(self, channel, pages, *, page=None):
        """Render fresh pages under the channel lock. Page indexes start at zero."""
        panel = self._channels[channel.id]
        async with panel.lock:
            panel.render = pages
            return await self._publish(channel, panel, panel.page if page is None else page)

    async def _turn(self, channel, message_id, offset):
        panel = self._channels.get(channel.id)
        if panel is None:
            return
        async with panel.lock:
            if panel.message is not None and panel.message.id == message_id:
                await self._publish(channel, panel, panel.page + offset)

    async def _publish(self, channel, panel, page):
        try:
            if not panel.restored:
                if self.path is not None:
                    message_id = await asyncio.to_thread(self._message_id, channel.id)
                    if message_id is not None:
                        panel.message = channel.get_partial_message(message_id)
                        panel.saved = True
                panel.restored = True
            if panel.message is not None and panel.deleted_id == panel.message.id:
                panel.clear_message()

            pages = panel.render()
            page = max(0, min(page, len(pages) - 1))
            content = pages[page]
            previous, following = page > 0, page + 1 < len(pages)
            output = (content, previous, following)
            if output != panel.last_output:
                buttons = None
                if previous or following:
                    if panel.buttons is None:
                        panel.buttons = _PageButtons(self)
                    buttons = panel.buttons
                    buttons.previous.disabled = not previous
                    buttons.next_page.disabled = not following
                options = dict(content=content, view=buttons, allowed_mentions=discord.AllowedMentions.none())
                if panel.message is not None:
                    try:
                        panel.message = await panel.message.edit(**options)
                    except discord.NotFound:
                        panel.message = None
                        panel.saved = False
                        panel.last_output = None
                if panel.message is None:
                    panel.message = await channel.send(**options)
                    panel.saved = False
                    panel.deleted_id = None
                if buttons is None and panel.buttons is not None:
                    panel.buttons.stop()
                    panel.buttons = None
                panel.last_output = output
            panel.page = page
            if not panel.saved and self.path is not None:
                try:
                    await asyncio.to_thread(self._message_id, channel.id, panel.message.id)
                    panel.saved = True
                except sqlite3.Error as error:
                    log.warning("Could not save music status message ID for channel %s: %s", channel.id, error)
            return panel.message
        except (discord.HTTPException, ClientError, OSError, sqlite3.Error) as error:
            log.warning("Could not update music status in channel %s: %s", channel.id, error)
            return None


panels = StatusPanels()
