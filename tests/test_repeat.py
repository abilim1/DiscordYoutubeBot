import asyncio
import shlex
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import discord

import playback


# Distinct packets make an omitted beginning, duplicated frame, or wrong seek visible.
PACKETS = [bytes([number]) for number in range(1, 101)]


class Voice:
    def __init__(self, guild):
        self.guild = guild
        self.channel = SimpleNamespace(id=8, guild=guild, members=[])
        self.source = None
        self.after = None
        self.connected = True
        self.paused = False

    def is_connected(self):
        return self.connected

    def is_playing(self):
        return self.source is not None and not self.paused

    def is_paused(self):
        return self.paused

    def play(self, source, *, after):
        assert self.source is None
        self.source, self.after = source, after

    def pause(self):
        self.paused = True

    def resume(self):
        self.paused = False

    def stop(self, error=None):
        if self.source is not None:
            source, self.source = self.source, None
            self.paused = False
            self.after(error)
            source.cleanup()

    def finish(self):
        assert self.is_playing()
        audio = list(iter(self.source.read, b""))
        self.stop()
        return audio

    async def disconnect(self):
        self.connected = False
        self.stop()


class RepeatTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.guild = SimpleNamespace(id=17)
        self.voice = Voice(self.guild)
        self.guild.voice_client = self.voice
        self.ctx = SimpleNamespace(guild=self.guild, voice_client=self.voice, send=AsyncMock())
        for state in (playback.players, playback.queues, playback.current_tracks,
                      playback.voice_locks, playback.idle_timers):
            self.enterContext(patch.dict(state, clear=True))

        loop = asyncio.get_running_loop()
        self.clock = self.enterContext(patch.object(loop, "time", return_value=loop.time()))
        self.addCleanup(loop.set_debug, loop.get_debug())
        loop.set_debug(False)

        # All external I/O is replaced. Complete executor submissions before advancing virtual time.
        def run_inline(executor, func, *args):
            future = loop.create_future()
            try:
                future.set_result(func(*args))
            except Exception as error:
                future.set_exception(error)
            return future

        self.enterContext(patch.object(loop, "run_in_executor", run_inline))
        self.resolve = self.enterContext(patch.object(playback, "resolve_stream", side_effect=self.resolve_track))
        self.opens = []

        def open_audio(source, url, *, before_options, options):
            args = shlex.split(before_options)
            start = int(args[args.index("-ss") + 1]) if "-ss" in args else 0
            self.opens.append((url, start))
            source._packet_iter = iter(PACKETS[start * 50:])
            source._process = Mock()
            source._process.wait.return_value = source._process.poll.return_value = 0
            source._current_error = None

        self.enterContext(patch.object(discord.FFmpegOpusAudio, "__init__", open_audio))
        self.enterContext(patch.object(discord.FFmpegOpusAudio, "read", lambda source: next(source._packet_iter, b"")))
        self.enterContext(patch.object(discord.FFmpegOpusAudio, "cleanup", lambda source: None))
        # A whole two-second fixture fits in the normal buffer.
        self.enterContext(patch.object(playback.MusicSource, "START_PACKETS", len(PACKETS) + 1))
        self.addAsyncCleanup(self.stop_player)

    @staticmethod
    def resolve_track(url, **options):
        return {"id": "fixture", "url": url + "/audio", "duration": 2,
                "format_id": "test", "protocol": "https", "extractor_key": "Generic"}

    async def stop_player(self):
        playback.cancel_idle_timer(self.guild.id)
        task = playback.players.get(self.guild.id)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def advance(self, seconds=0):
        self.clock.return_value += seconds
        for _ in range(24):
            await asyncio.sleep(0)

    async def start(self, *, offset=0, another=False):
        def track(name, start_at=0):
            status = SimpleNamespace(id=1, content="", edit=AsyncMock())
            return playback.TrackRequest("https://example.com/" + name, name, status, 0, start_at=start_at)

        self.song = track("song", offset)
        queue = playback.get_queue(self.guild.id)
        queue.append(self.song)
        self.next_song = track("next")
        if another:
            queue.append(self.next_song)
        playback.players[self.guild.id] = asyncio.create_task(playback.play_queue(self.ctx, self.voice))
        await self.advance()
        self.assertTrue(self.voice.is_playing())

    async def start_first_replay(self):
        await playback.toggle_repeat(self.ctx)
        self.assertIsNone(self.song.replay_cache)
        self.voice.finish()
        await self.advance()
        await self.advance(3)
        self.assertTrue(self.voice.is_playing())
        self.assertIsNotNone(self.song.replay_cache)

    async def test_first_replay_streams_entire_song_and_later_replay_is_local(self):
        await self.start(offset=1)
        await playback.toggle_repeat(self.ctx)
        self.assertIsNone(self.song.replay_cache)
        self.assertEqual(self.voice.finish(), PACKETS[50:])
        await self.advance()
        await self.advance(2.9)
        self.assertIsNone(self.voice.source)
        self.assertIsNone(self.song.replay_cache)
        await self.advance(0.101)
        self.assertEqual(self.voice.finish(), PACKETS)
        await self.advance()
        self.assertTrue(self.song.replay_cache.complete)

        await self.advance(3)
        await playback.toggle_repeat(self.ctx)
        self.assertEqual(self.voice.finish(), PACKETS)
        await self.advance()
        self.assertEqual(self.opens, [(self.song.url + "/audio", 1), (self.song.url + "/audio", 0)])
        self.resolve.assert_called_once()
        self.assertNotIn(self.guild.id, playback.current_tracks)

    async def test_disabling_repeat_during_gap_immediately_plays_next_song(self):
        await self.start(another=True)
        await playback.toggle_repeat(self.ctx)
        self.voice.finish()
        await self.advance()
        await playback.toggle_repeat(self.ctx)
        await self.advance()
        self.assertIs(playback.current_tracks[self.guild.id], self.next_song)
        self.assertFalse(self.next_song.repeat_enabled)
        self.assertTrue(self.voice.is_playing())

    async def test_skip_during_gap_discards_complete_cache(self):
        await self.start(another=True)
        await self.start_first_replay()
        self.voice.finish()
        await self.advance()
        cache = self.song.replay_cache
        self.assertTrue(cache.complete)
        await playback.skip_current(self.ctx)
        await self.advance()
        self.assertIs(playback.current_tracks[self.guild.id], self.next_song)
        self.assertFalse(cache.complete)
        self.assertTrue(self.voice.is_playing())

    async def test_idle_disconnect_wins_during_gap_and_clears_queue(self):
        await self.start(another=True)
        await playback.toggle_repeat(self.ctx)
        playback.refresh_idle_timer(self.voice)
        await self.advance()
        await self.advance(59)
        self.voice.finish()
        await self.advance()
        await self.advance(1)
        self.assertFalse(self.voice.connected)
        self.assertFalse(playback.queues.get(self.guild.id))
        self.assertNotIn(self.guild.id, playback.players)
        await self.advance(3)
        self.assertEqual(len(self.opens), 1)

    async def test_seek_during_capture_discards_partial_cache_and_rebuilds_from_zero(self):
        await self.start()
        await self.start_first_replay()
        await playback.pause_current(self.ctx)
        await playback.seek_current(self.ctx, 1)
        await self.advance()
        self.assertTrue(self.voice.is_paused())
        await playback.resume_current(self.ctx)
        self.assertEqual(self.voice.finish(), PACKETS[50:])
        await self.advance()
        await self.advance(3)
        self.assertEqual(self.voice.finish(), PACKETS)
        await self.advance()
        self.assertTrue(self.song.replay_cache.complete)
        self.assertEqual([start for _, start in self.opens], [0, 0, 1, 0])

    async def test_midstream_failure_cannot_commit_or_replay_partial_recording(self):
        await self.start(another=True)
        await self.start_first_replay()
        cache = self.song.replay_cache
        self.voice.source.read()
        self.voice.stop(RuntimeError("Voice playback failed"))
        await self.advance()
        self.assertIs(playback.current_tracks[self.guild.id], self.next_song)
        self.assertFalse(cache.complete)
        self.assertTrue(self.voice.is_playing())

    async def test_size_limit_keeps_repeating_without_rerecording_each_pass(self):
        await self.start()
        tiny_cache = playback.ReplayCache(max_bytes=10)
        with patch.object(playback, "ReplayCache", return_value=tiny_cache) as allocate:
            await self.start_first_replay()
            self.assertEqual(self.voice.finish(), PACKETS)
            await self.advance()
            self.assertTrue(tiny_cache.failed)
            await self.advance(3)
            self.assertEqual(self.voice.finish(), PACKETS)
            await self.advance()
            allocate.assert_called_once()
        self.assertEqual(len(self.opens), 3)
        self.resolve.assert_called_once()
