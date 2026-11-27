import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

import discord

from music_cleanup import MusicCleanup


class Channel:
    def __init__(self, guild, channel_id):
        self.guild = guild
        self.id = channel_id
        self.manage = True
        self.delete = AsyncMock()

    def permissions_for(self, member):
        return SimpleNamespace(manage_messages=self.manage)

    def message(self, message_id, *, bot=False, content="!play song"):
        return SimpleNamespace(id=message_id, guild=self.guild, channel=self, content=content,
                               author=self.guild.me if bot else SimpleNamespace(id=2, bot=False),
                               delete=self.get_partial_message(message_id).delete)

    def get_partial_message(self, message_id):
        async def delete():
            await self.delete(message_id)
        return SimpleNamespace(id=message_id, delete=delete)

    @property
    def deleted(self):
        return [call.args[0] for call in self.delete.await_args_list]


class MusicCleanupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.guild = SimpleNamespace(id=1, me=SimpleNamespace(id=9, bot=True))
        self.channel = Channel(self.guild, 10)
        self.other = Channel(self.guild, 11)
        self.cleanup = MusicCleanup(":memory:")
        self.addCleanup(self.cleanup.close)
        self.assertTrue(self.cleanup.configure(self.guild.id, self.channel.id))

    async def test_latest_command_and_its_replies_survive_out_of_order_delivery(self):
        first, second, newest = [self.channel.message(i) for i in (100, 200, 300)]
        await self.cleanup.track_command(first)
        await self.cleanup.track_reply(first, self.channel.message(110, bot=True))
        await asyncio.gather(self.cleanup.track_command(newest), self.cleanup.track_command(second))
        await self.cleanup.track_reply(first, self.channel.message(310, bot=True))
        await self.cleanup.track_reply(newest, self.channel.message(320, bot=True))
        await self.cleanup.track_command(newest)
        self.assertCountEqual(self.channel.deleted, [100, 110, 200, 310])

    async def test_non_designated_channel_and_other_users_replies_are_ignored(self):
        first = self.channel.message(100)
        await self.cleanup.track_command(first)
        await self.cleanup.track_reply(first, self.channel.message(110))
        await self.cleanup.track_reply(first, self.other.message(120, bot=True))
        await self.cleanup.track_command(self.channel.message(130, bot=True))
        for i in (200, 300):
            await self.cleanup.track_command(self.other.message(i))
        self.assertFalse(self.cleanup.disable(self.guild.id, self.other.id))
        self.assertTrue(self.cleanup.configure(self.guild.id, self.other.id))
        await self.cleanup.track_command(self.other.message(400))
        await self.cleanup.track_command(self.channel.message(500))
        self.assertEqual(self.channel.deleted, [])
        self.assertEqual(self.other.deleted, [])
        self.assertTrue(self.cleanup.disable(self.guild.id, self.other.id))
        self.assertIsNone(self.cleanup.channel_for(self.guild.id))

    async def test_previous_command_survives_restart_and_repeated_configuration(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "panel.sqlite3"
            for message_id in (10, 20):
                stored = MusicCleanup(path)
                try:
                    self.assertTrue(stored.configure(self.guild.id, self.channel.id))
                    await stored.track_command(self.channel.message(message_id))
                finally:
                    stored.close()
        self.assertEqual(self.channel.deleted, [10])

    async def test_permissions_and_transient_delete_failure_use_only_tracked_ids(self):
        self.channel.manage = False
        first = self.channel.message(10)
        await self.cleanup.track_command(first)
        await self.cleanup.track_reply(first, self.channel.message(11, bot=True))
        await self.cleanup.track_command(self.channel.message(20))
        self.assertEqual(self.channel.deleted, [11])
        self.channel.manage = True
        self.channel.delete.side_effect = OSError("connection interrupted")
        await self.cleanup.track_command(self.channel.message(30))
        self.assertEqual(self.channel.deleted, [11, 10])
        self.channel.delete.side_effect = None
        await self.cleanup.track_command(self.channel.message(30))
        self.assertCountEqual(self.channel.deleted, [11, 10, 10, 20])

    async def test_already_removed_command_and_accepted_number(self):
        await self.cleanup.track_command(self.channel.message(10))
        self.channel.delete.side_effect = discord.NotFound(SimpleNamespace(status=404, reason="Not Found"), "Gone")
        await self.cleanup.track_command(self.channel.message(20))
        await self.cleanup.track_command(self.channel.message(20))
        self.channel.delete.side_effect = None
        self.assertFalse(await self.cleanup.remove_selection(self.channel.message(25, content="ordinary chat")))
        self.assertTrue(await self.cleanup.remove_selection(self.channel.message(26, content="2")))
        self.assertFalse(await self.cleanup.remove_selection(self.other.message(27, content="1")))
        self.channel.manage = False
        self.assertFalse(await self.cleanup.remove_selection(self.channel.message(28, content="1")))
        self.assertEqual(self.channel.deleted, [10, 26])

    async def test_unwritable_database_disables_deletions(self):
        with TemporaryDirectory() as folder:
            broken = MusicCleanup(folder)
            with self.assertLogs("discord.music", level="WARNING"):
                self.assertFalse(broken.configure(self.guild.id, self.channel.id))
                await broken.track_command(self.channel.message(10))
                self.assertFalse(await broken.remove_selection(self.channel.message(12, content="2")))
        self.assertEqual(self.channel.deleted, [])
