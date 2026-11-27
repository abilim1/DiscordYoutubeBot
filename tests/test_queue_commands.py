import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import discordbot
from music_cleanup import MusicCleanup
import playback
from status_panel import StatusPanels


class QueueCommandTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.guild = SimpleNamespace(id=420)
        channel = SimpleNamespace(id=7, guild=self.guild, members=[SimpleNamespace(bot=False)])
        self.guild.voice_client = SimpleNamespace(channel=channel, disconnect=AsyncMock())
        text_channel = SimpleNamespace(id=8, send=AsyncMock())
        self.ctx = SimpleNamespace(guild=self.guild, voice_client=self.guild.voice_client,
                                   author=SimpleNamespace(voice=SimpleNamespace(channel=channel)), send=AsyncMock(),
                                   channel=text_channel)
        cleanup = MusicCleanup(":memory:")
        self.addCleanup(cleanup.close)
        self.enterContext(patch.object(discordbot, "cleanup", cleanup))
        self.enterContext(patch.object(discordbot, "panels", StatusPanels(path=None)))
        self.enterContext(patch.dict(discordbot.status_channels, clear=True))
        self.enterContext(patch.dict(discordbot.last_results, clear=True))
        self.enterContext(patch.dict(playback.queues, clear=True))
        self.enterContext(patch.dict(playback.current_tracks, clear=True))
        self.enterContext(patch.dict(playback.players, {self.guild.id: object()}, clear=True))
        self.enterContext(patch.dict(playback.voice_locks, clear=True))
        self.enterContext(patch.object(playback, "shuffled_guilds", set()))

    def track(self, name):
        return playback.TrackRequest("https://example.com/audio", name, SimpleNamespace(edit=AsyncMock()), 0)

    async def test_toggle_restores_request_order_after_addition_and_advancement(self):
        # Identical titles and timestamps must still restore each individual request.
        tracks = [self.track("Same title") for _ in range(4)]
        for track in tracks[:3]:
            await playback.enqueue(self.ctx, track)

        pending = playback.get_queue(self.guild.id)
        with patch.object(playback.random, "shuffle", side_effect=lambda items: items.reverse()):
            await discordbot.shuffle.callback(self.ctx)
        self.assertIs(pending.popleft(), tracks[2])
        with patch.object(playback.random, "randrange", return_value=1):
            await playback.enqueue(self.ctx, tracks[3])
        self.assertEqual([id(track) for track in pending], [id(tracks[i]) for i in (1, 3, 0)])
        await discordbot.shuffle.callback(self.ctx)
        self.assertEqual([id(track) for track in pending], [id(tracks[i]) for i in (0, 1, 3)])

    async def test_snapshot_alias_shows_current_flags_position_and_actual_queue(self):
        self.assertIs(discordbot.bot.get_command("status"), discordbot.bot.get_command("queue"))
        self.assertIs(discordbot.bot.get_command("replay"), discordbot.bot.get_command("repeat"))
        current = self.track("Current song")
        current.has_started = True
        current.source = SimpleNamespace(played_seconds=29)
        current.duration = 99
        current.paused = True
        current.repeat_enabled = True
        await current.show(playback.PlaybackState.PAUSED)
        playback.current_tracks[self.guild.id] = current
        for title in ("Earlier", "Later"):
            await playback.enqueue(self.ctx, self.track(title))
        with patch.object(playback.random, "shuffle", side_effect=lambda items: items.reverse()):
            await discordbot.shuffle.callback(self.ctx)

        self.ctx.send.reset_mock()
        await discordbot.bot.get_command("status").callback(self.ctx)
        page = self.ctx.channel.send.await_args.kwargs["content"]
        for expected in ("Paused", "Current song", "0:29 / 1:39", "Repeat on", "Shuffle on", "1. Later", "2. Earlier"):
            self.assertIn(expected, page)
        self.assertIs(playback.current_tracks[self.guild.id], current)

    async def test_disconnect_resets_only_its_own_shuffle_setting(self):
        await discordbot.shuffle.callback(self.ctx)
        playback.shuffled_guilds.add(421)
        playback.players.pop(self.guild.id)
        await playback.stop_current(self.ctx)
        self.assertFalse(playback.shuffle_enabled(self.guild.id))
        self.assertTrue(playback.shuffle_enabled(421))
