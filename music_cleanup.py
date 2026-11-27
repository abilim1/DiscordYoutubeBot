"""Clean up confirmed music commands in each server's designated text channel."""

import asyncio
import logging
from pathlib import Path
import sqlite3

from aiohttp import ClientError
import discord
from discord.ext import commands


log = logging.getLogger("discord.music")
DEFAULT_PATH = Path(__file__).resolve().with_name("music-panel.sqlite3")


class MusicCleanup:
    def __init__(self, path=DEFAULT_PATH):
        self.path = path
        self._connection = None
        self._locks = {}

    def _db(self):
        if self._connection is None:
            connection = sqlite3.connect(self.path, timeout=0.25)
            try:
                connection.executescript("""
                    PRAGMA foreign_keys = ON;
                    CREATE TABLE IF NOT EXISTS music_cleanup_channels (
                        guild_id INTEGER PRIMARY KEY, channel_id INTEGER NOT NULL UNIQUE
                    );
                    CREATE TABLE IF NOT EXISTS music_cleanup_messages (
                        channel_id INTEGER NOT NULL REFERENCES music_cleanup_channels(channel_id) ON DELETE CASCADE,
                        message_id INTEGER NOT NULL, command_id INTEGER NOT NULL, PRIMARY KEY (channel_id, message_id)
                    );
                """)
            except sqlite3.Error:
                connection.close()
                raise
            self._connection = connection
        return self._connection

    def close(self):
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def configure(self, guild_id, channel_id):
        try:
            with self._db() as db:
                # Moving the designation forgets all tracked IDs in the old channel.
                db.execute("DELETE FROM music_cleanup_channels WHERE guild_id = ? AND channel_id != ?",
                           (guild_id, channel_id))
                db.execute("INSERT INTO music_cleanup_channels VALUES (?, ?) ON CONFLICT(guild_id) DO NOTHING",
                           (guild_id, channel_id))
        except sqlite3.Error as error:
            log.warning("Could not save music cleanup channel: %s", error)
            return False
        return True

    def disable(self, guild_id, channel_id):
        try:
            with self._db() as db:
                result = db.execute("DELETE FROM music_cleanup_channels WHERE guild_id = ? AND channel_id = ?",
                                    (guild_id, channel_id))
                return result.rowcount == 1
        except sqlite3.Error as error:
            log.warning("Could not disable music cleanup: %s", error)
            return False

    def channel_for(self, guild_id):
        try:
            row = self._db().execute("SELECT channel_id FROM music_cleanup_channels WHERE guild_id = ?",
                                     (guild_id,)).fetchone()
        except sqlite3.Error as error:
            log.warning("Could not read music cleanup channel: %s", error)
            return None
        return row[0] if row else None

    def enabled(self, guild_id, channel_id):
        return self.channel_for(guild_id) == channel_id

    @staticmethod
    def _can_delete(channel):
        member = channel.guild.me
        return member is not None and channel.permissions_for(member).manage_messages

    @staticmethod
    async def _delete(message):
        try:
            await message.delete()
        except discord.NotFound:
            pass  # Already removed by a user or moderator.
        except (discord.HTTPException, ClientError, OSError) as error:
            log.info("Could not remove music message %s: %s", message.id, error)
            return False
        return True

    async def track_command(self, message):
        """Called only for a command that Discord's command parser identified."""
        await self._track(message, message.id)

    async def track_reply(self, command_message, reply_message):
        """Associate a disposable bot reply with its originating user command."""
        guild = command_message.guild
        if (guild is None or guild.me is None or reply_message.channel.id != command_message.channel.id
                or reply_message.author.id != guild.me.id):
            return
        await self._track(command_message, reply_message.id)

    async def _track(self, command, message_id):
        if command.guild is None or command.author.bot:
            return
        channel = command.channel
        guild_id = command.guild.id
        if not self.enabled(guild_id, channel.id):
            return

        async with self._locks.setdefault(guild_id, asyncio.Lock()):
            try:
                with self._db() as db:
                    db.execute("""
                        INSERT OR IGNORE INTO music_cleanup_messages
                        SELECT channel_id, ?, ? FROM music_cleanup_channels WHERE guild_id = ? AND channel_id = ?
                    """, (message_id, command.id, guild_id, channel.id))
                # The newest snowflake wins even when commands arrive out of order.
                # Older tracked IDs remain here until Discord confirms their deletion.
                older = db.execute("""
                    SELECT message_id, command_id FROM music_cleanup_messages
                    WHERE channel_id = ? AND command_id < (
                        SELECT MAX(message_id) FROM music_cleanup_messages
                        WHERE channel_id = ? AND message_id = command_id
                    ) AND (message_id != command_id OR ?)
                """, (channel.id, channel.id, self._can_delete(channel))).fetchall()
                for old_id, owner_id in older:
                    # The channel may have been disabled or moved during the last HTTP call.
                    tracked = db.execute("""
                        SELECT 1 FROM music_cleanup_messages c JOIN music_cleanup_channels g USING (channel_id)
                        WHERE g.guild_id = ? AND c.channel_id = ? AND c.message_id = ?
                    """, (guild_id, channel.id, old_id)).fetchone()
                    if tracked is None:
                        break
                    if old_id == owner_id and not self._can_delete(channel):
                        continue
                    if not await self._delete(channel.get_partial_message(old_id)):
                        break
                    with db:
                        db.execute("DELETE FROM music_cleanup_messages WHERE channel_id = ? AND message_id = ?",
                                   (channel.id, old_id))
            except sqlite3.Error as error:
                log.warning("Could not track music commands in channel %s: %s", channel.id, error)

    async def remove_selection(self, message):
        """Remove a numeric reply only after the search handler accepts it."""
        if (message.guild is None or message.author.bot or not message.content.strip().isdecimal()
                or not self.enabled(message.guild.id, message.channel.id) or not self._can_delete(message.channel)):
            return False
        return await self._delete(message)


cleanup = MusicCleanup()


class MusicContext(commands.Context):
    async def send(self, content=None, **kwargs):
        if self.guild is None or self.command is None or not cleanup.enabled(self.guild.id, self.channel.id):
            return await super().send(content, **kwargs)
        # A help or error reply remains readable if no further command arrives.
        kwargs.setdefault("delete_after", 30)
        reply = await super().send(content, **kwargs)
        await cleanup.track_reply(self.message, reply)
        return reply


async def begin_music_command(ctx):
    await cleanup.track_command(ctx.message)
