import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import discordbot
import playback


class EmptyChannelTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        loop = asyncio.get_running_loop()
        self.addCleanup(loop.set_debug, loop.get_debug())
        # Virtual time jumps should not produce asyncio slow-callback diagnostics.
        loop.set_debug(False)
        self.clock = self.enterContext(patch.object(loop, "time", return_value=loop.time()))
        self.guild = SimpleNamespace(id=500)
        self.bot = SimpleNamespace(id=1, bot=True)
        self.listener = SimpleNamespace(id=2, bot=False)
        self.channel = SimpleNamespace(id=10, guild=self.guild, members=[self.bot])
        self.guild.me = self.bot
        self.bot.voice = SimpleNamespace(channel=self.channel)
        self.voice = SimpleNamespace(
            guild=self.guild, channel=self.channel, is_connected=lambda: True, disconnect=AsyncMock()
        )
        self.guild.voice_client = self.voice
        self.enterContext(patch.dict(playback.players, clear=True))
        self.enterContext(patch.dict(playback.queues, clear=True))
        self.enterContext(patch.dict(playback.voice_locks, clear=True))

    async def asyncTearDown(self):
        playback.cancel_idle_timer(self.guild.id)
        await self.advance(0)

    async def advance(self, seconds):
        # Let new tasks schedule their first await before advancing the virtual clock.
        await asyncio.sleep(0)
        self.clock.return_value += seconds
        for _ in range(8):
            await asyncio.sleep(0)

    async def test_bot_only_channel_disconnects_after_full_minute_and_clears_queue(self):
        self.channel.members.append(SimpleNamespace(id=3, bot=True))
        queued = SimpleNamespace(show=AsyncMock())
        playback.get_queue(self.guild.id).append(queued)
        player = asyncio.create_task(asyncio.Event().wait())
        self.addCleanup(player.cancel)
        playback.players[self.guild.id] = player

        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        self.voice.disconnect.assert_not_awaited()
        playback.refresh_idle_timer(self.voice)
        await self.advance(1)

        self.voice.disconnect.assert_awaited_once()
        self.assertTrue(player.cancelled())
        self.assertNotIn(self.guild.id, playback.players)
        self.assertFalse(playback.queues.get(self.guild.id))
        queued.show.assert_awaited_once_with(playback.PlaybackState.STOPPED)

    async def test_returning_listener_cancels_timer_and_next_departure_starts_a_full_minute(self):
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        self.channel.members.append(self.listener)
        playback.refresh_idle_timer(self.voice)
        await self.advance(60)
        self.voice.disconnect.assert_not_awaited()

        self.channel.members.remove(self.listener)
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        self.voice.disconnect.assert_not_awaited()
        await self.advance(1)
        self.voice.disconnect.assert_awaited_once()

    async def test_timeout_rechecks_members_before_disconnecting(self):
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        self.channel.members.append(self.listener)
        await self.advance(1)
        self.voice.disconnect.assert_not_awaited()

    async def test_old_timer_cannot_disconnect_a_replacement_voice_session(self):
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        replacement = SimpleNamespace(guild=self.guild, channel=self.channel, disconnect=AsyncMock())
        self.guild.voice_client = replacement
        await self.advance(1)
        self.voice.disconnect.assert_not_awaited()
        replacement.disconnect.assert_not_awaited()

    async def test_moving_to_another_empty_channel_starts_a_new_minute(self):
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        self.voice.channel = SimpleNamespace(id=11, guild=self.guild, members=[self.bot])
        self.bot.voice.channel = self.voice.channel
        playback.refresh_idle_timer(self.voice)
        await self.advance(1)
        self.voice.disconnect.assert_not_awaited()
        await self.advance(59)
        self.voice.disconnect.assert_awaited_once()

    async def test_voice_events_reset_timer_even_for_a_brief_visit(self):
        self.listener.guild = self.guild
        outside = SimpleNamespace(channel=None)
        inside = SimpleNamespace(channel=self.channel)
        with patch.object(discordbot, "bot", SimpleNamespace(user=self.bot)):
            await discordbot.on_voice_state_update(self.listener, inside, outside)
            await self.advance(59)
            # Discord's member cache can already reflect the departure when the join handler runs.
            await discordbot.on_voice_state_update(self.listener, outside, inside)
            await discordbot.on_voice_state_update(self.listener, inside, outside)
            await self.advance(59)
            self.voice.disconnect.assert_not_awaited()
            await self.advance(1)
            self.voice.disconnect.assert_awaited_once()

    async def test_manual_stop_cancels_pending_timeout(self):
        ctx = SimpleNamespace(guild=self.guild, send=AsyncMock())
        playback.refresh_idle_timer(self.voice)
        await self.advance(59)
        await playback.stop_current(ctx)
        await self.advance(60)
        self.voice.disconnect.assert_awaited_once()
        ctx.send.assert_awaited_once_with(playback.messages.STOPPED)
