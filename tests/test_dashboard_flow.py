import asyncio
from contextlib import nullcontext
from itertools import count
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from discord.ext import commands

import discordbot
import music_cleanup
from music_cleanup import MusicCleanup
import playback
from status_panel import StatusPanels


class Channel:
    def __init__(self, guild):
        self.guild = guild
        self.id = 11
        self.messages = {}
        self.ids = count(100)
        self.search_sent = asyncio.Event()

    def permissions_for(self, member):
        return SimpleNamespace(manage_messages=True)

    def get_partial_message(self, message_id):
        return self.messages[message_id]

    def post(self, author, content):
        msg = SimpleNamespace(id=next(self.ids), author=author, channel=self, guild=self.guild,
                              content=content, delete=AsyncMock(), edit=AsyncMock(), _state=None)
        self.messages[msg.id] = msg
        return msg

    async def send(self, content, **kwargs):
        msg = self.post(self.guild.me, content)

        async def edit(*, content, **_):
            msg.content = content
            return msg

        msg.edit.side_effect = edit
        if "embeds" in kwargs:
            self.search_sent.set()
        return msg


class DashboardFlowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.guild = SimpleNamespace(id=7, me=SimpleNamespace(id=80, bot=True))
        self.channel = Channel(self.guild)
        self.guild.get_channel_or_thread = lambda channel_id: self.channel if channel_id == self.channel.id else None
        self.author = SimpleNamespace(id=1, bot=False)
        voice = SimpleNamespace(id=9, guild=self.guild, members=[self.author])
        self.author.voice = SimpleNamespace(channel=voice)
        self.guild.voice_client = SimpleNamespace(channel=voice, is_connected=lambda: True)
        cleanup = MusicCleanup(":memory:")
        self.addCleanup(cleanup.close)
        self.enterContext(patch.object(discordbot, "cleanup", cleanup))
        self.enterContext(patch.object(music_cleanup, "cleanup", cleanup))
        self.enterContext(patch.object(discordbot, "panels", StatusPanels(path=None)))
        for state in (discordbot.status_channels, discordbot.last_results, discordbot.last_interruptions, discordbot.pending_choices,
                      playback.queues, playback.current_tracks, playback.players, playback.voice_locks):
            self.enterContext(patch.dict(state, clear=True))
        async def send_to_channel(ctx, content=None, **kwargs):
            return await ctx.channel.send(content, **kwargs)

        self.enterContext(patch.object(commands.Context, "send", send_to_channel))
        self.started = asyncio.Event()
        self.end = asyncio.Event()

        async def play_audio(ctx, vc, request, **kwargs):
            await request.show(playback.PlaybackState.LOADING)
            request.source = SimpleNamespace(played_seconds=12)
            request.duration = 100
            request.processed_seconds = 3.34
            await request.show(playback.PlaybackState.PLAYING)
            self.started.set()
            await self.end.wait()
            self.end.clear()
            raise RuntimeError("media fixture interrupted")

        self.enterContext(patch.object(playback, "play_track", play_audio))
        self.addAsyncCleanup(self.cancel_player)

    async def cancel_player(self):
        task = playback.players.get(self.guild.id)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def command(self, content):
        message = self.channel.post(self.author, content)
        ctx = music_cleanup.MusicContext(message=message, bot=discordbot.bot, view=None,
                                         command=discordbot.bot.get_command(content.split()[0][1:]))
        ctx.typing = nullcontext
        ctx.bot_permissions = SimpleNamespace(embed_links=True, manage_messages=True)
        await music_cleanup.begin_music_command(ctx)
        return ctx

    async def test_designated_channel_search_status_and_latest_command(self):
        setup = await self.command("!musicchannel on")
        await discordbot.musicchannel.callback(setup, "on")
        panel = next(msg for msg in self.channel.messages.values() if msg.author.bot)
        command = await self.command("!play radio")
        ordinary = self.channel.post(self.author, "hello")
        setup.message.delete.assert_awaited_once()
        with patch.object(playback, "search_tracks", return_value=[("abcd", "Radio")]):
            selecting = asyncio.create_task(discordbot.play.callback(command, query="radio"))
            try:
                await asyncio.wait_for(self.channel.search_sent.wait(), timeout=2)
                search = next(msg for msg in self.channel.messages.values() if msg.content.startswith("Reply"))
                invalid = self.channel.post(self.author, "5")
                await discordbot.receive_choice(invalid)
                answer = self.channel.post(self.author, "1")
                await discordbot.receive_choice(answer)
                await selecting
            finally:
                selecting.cancel()
                await asyncio.gather(selecting, return_exceptions=True)
        await asyncio.wait_for(self.started.wait(), timeout=2)
        self.assertIn('Now Playing - Processed in 3.34 secs\n**"Radio"**', panel.content)
        self.assertIn("0:12 / 1:40", panel.content)
        answer.delete.assert_awaited_once()
        search.delete.assert_awaited_once()
        invalid.delete.assert_not_awaited()
        command.message.delete.assert_not_awaited()
        command.message.edit.assert_not_awaited()

        next_command = await self.command("!play https://example.org/next")
        await discordbot.play.callback(next_command, query="https://example.org/next")
        self.assertIn("1. https://example.org/next", panel.content)
        status_command = await self.command("!status")
        await discordbot.queue.callback(status_command)
        remaining_bot_posts = [msg for msg in self.channel.messages.values() if msg.author.bot and not msg.delete.called]
        self.assertEqual(remaining_bot_posts, [panel])
        self.assertLess(panel.id, status_command.message.id)
        next_command.message.delete.assert_awaited_once()
        command.message.delete.assert_awaited_once()
        ordinary.delete.assert_not_awaited()
        panel.delete.assert_not_awaited()
        status_command.message.delete.assert_not_awaited()

    async def test_recovery_survives_automatic_advance_to_next_song(self):
        first = await self.command("!play https://example.org/first")
        await discordbot.play.callback(first, query="https://example.org/first")
        await asyncio.wait_for(self.started.wait(), timeout=2)
        following = await self.command("!play https://example.org/next")
        await discordbot.play.callback(following, query="https://example.org/next")
        self.started.clear()
        with self.assertLogs("discord.music", level="WARNING"):
            self.end.set()
            await asyncio.wait_for(self.started.wait(), timeout=2)
        await discordbot.queue.callback(await self.command("!status"))
        panel = next(msg for msg in self.channel.messages.values() if msg.author.bot)
        self.assertIn('Now Playing - Processed in 3.34 secs\n**"https://example.org/next"**', panel.content)
        self.assertIn("!play https://example.org/first --from 0:12", panel.content)

    async def test_interrupted_track_recovery_is_kept_after_manual_status(self):
        command = await self.command("!play https://example.org/radio")
        await discordbot.play.callback(command, query="https://example.org/radio")
        await asyncio.wait_for(self.started.wait(), timeout=2)
        panel = next(msg for msg in self.channel.messages.values() if msg.author.bot)
        task = playback.players[self.guild.id]
        with self.assertLogs("discord.music", level="WARNING"):
            self.end.set()
            await task
        await discordbot.queue.callback(await self.command("!status"))
        self.assertIn("Interrupted", panel.content)
        self.assertIn("!play https://example.org/radio --from 0:12", panel.content)
        self.assertEqual(sum(msg.author.bot for msg in self.channel.messages.values()), 1)
        command.message.delete.assert_not_awaited()
        command.message.edit.assert_not_awaited()
