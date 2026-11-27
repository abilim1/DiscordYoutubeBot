import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from discord.ext import commands

from music_cleanup import MusicContext, begin_music_command


class MusicContextTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cleanup = SimpleNamespace(enabled=Mock(return_value=True), track_reply=AsyncMock(),
                                       track_command=AsyncMock())
        self.enterContext(patch("music_cleanup.cleanup", self.cleanup))
        self.send = self.enterContext(patch.object(commands.Context, "send", new_callable=AsyncMock))

    @staticmethod
    def context(guild_id=1, command="help"):
        guild = SimpleNamespace(id=guild_id) if guild_id else None
        message = SimpleNamespace(id=12, guild=guild, channel=SimpleNamespace(id=4), _state=None)
        return MusicContext(bot=None, message=message, view=None, command=command)

    async def test_recognized_command_and_its_response_are_tracked_separately(self):
        ctx = self.context()
        await begin_music_command(ctx)
        result = await ctx.send("Help", silent=True)
        self.cleanup.track_command.assert_awaited_once_with(ctx.message)
        self.cleanup.track_reply.assert_awaited_once_with(ctx.message, result)
        self.send.assert_awaited_once_with("Help", silent=True, delete_after=30)

    async def test_direct_messages_other_channels_and_unknown_commands_are_untouched(self):
        for ctx, designated in ((self.context(None), True), (self.context(), False),
                                (self.context(command=None), True)):
            self.cleanup.enabled.return_value = designated
            self.send.reset_mock()
            await ctx.send("Help")
            self.send.assert_awaited_once_with("Help")
        self.cleanup.track_reply.assert_not_awaited()
