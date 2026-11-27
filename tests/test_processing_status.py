import asyncio
from threading import Event
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import discordbot
import messages
import playback


TITLE = "George Michael - Kissing A Fool (Remastered) (Official Video)"


class PlaybackPositionTests(unittest.TestCase):
    def test_refill_silence_preserves_position_and_all_buffered_audio(self):
        with patch.object(playback.MusicSource, "_spawn_process") as spawn:
            spawn.return_value.poll.return_value = 0
            source = playback.MusicSource("fixture", before_options="")
        self.addCleanup(source.cleanup)
        self.assertEqual(source.read(), playback.discord.opus.OPUS_SILENCE)

        packets = [bytes([number]) for number in range(source.REFILL_PACKETS)]
        source._packets.extend(packets[:-1])
        self.assertEqual(source.read(), playback.discord.opus.OPUS_SILENCE)
        self.assertEqual(source.played_seconds, 0)
        source._packets.append(packets[-1])
        self.assertEqual([source.read() for _ in packets], packets)
        self.assertAlmostEqual(source.played_seconds, len(packets) * 0.02)


class ProcessingStatusTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        guild = SimpleNamespace(id=580)
        self.channel = SimpleNamespace(guild=guild, id=8, members=[SimpleNamespace(bot=False)])
        self.ctx = SimpleNamespace(guild=guild, voice_client=None, send=AsyncMock(),
                                   author=SimpleNamespace(voice=SimpleNamespace(channel=self.channel)))
        self.voice = Mock(channel=self.channel, source=None)
        self.voice.is_connected.return_value = True
        self.voice.is_playing.side_effect = lambda: self.voice.source is not None
        self.voice.play.side_effect = self.handoff
        self.voice.stop.side_effect = self.stop_audio
        self.channel.connect = AsyncMock(side_effect=self.connect)
        self.handoffs = asyncio.Queue()
        self.pages = []
        self.stage_displayed = {}
        self.hold_status_edit = None
        self.clock = self.enterContext(patch.object(playback, "perf_counter", return_value=100.0))
        self.enterContext(patch.object(playback, "resolve_stream", side_effect=self.resolve))
        self.enterContext(patch.object(playback, "stream_source", side_effect=self.source))
        for state in (playback.current_tracks, playback.queues, playback.players, playback.voice_locks,
                      discordbot.last_results, discordbot.last_interruptions):
            self.enterContext(patch.dict(state, clear=True))
        self.enterContext(patch.object(playback, "shuffled_guilds", set()))
        self.addAsyncCleanup(self.cancel_player)

    async def cancel_player(self):
        task = playback.players.get(self.ctx.guild.id)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def connect(self):
        self.clock.return_value += 2
        self.ctx.voice_client = self.voice
        return self.voice

    def resolve(self, url, **options):
        if messages.FINDING_STREAM in self.stage_displayed:
            self.assertTrue(self.stage_displayed[messages.FINDING_STREAM].wait(2))
        self.clock.return_value += 0.75
        return {"url": url + "/audio", "title": TITLE, "duration": 274, "format_id": "1", "protocol": "https"}

    def source(self, info, start_at=0):
        def prime():
            if messages.BUFFERING_AUDIO in self.stage_displayed:
                self.assertTrue(self.stage_displayed[messages.BUFFERING_AUDIO].wait(2))
            self.clock.return_value += 0.4
        return SimpleNamespace(prime=prime, played_seconds=215, capture_eof=True, cleanup=Mock())

    def handoff(self, source, *, after):
        self.clock.return_value += 0.19
        self.voice.source = source
        self.after = after
        self.handoffs.put_nowait(source)

    def stop_audio(self):
        if self.voice.source is not None:
            self.voice.source = None
            self.after(None)

    async def enqueue(self, title=TITLE):
        async def record(request, content):
            lines = discordbot.status_pages(self.ctx.guild.id)[0].splitlines()
            self.pages.append(lines)
            for stage, observed in self.stage_displayed.items():
                if lines[0] == f"Processing - {stage}":
                    observed.set()
                    if self.hold_status_edit is not None:
                        await self.hold_status_edit.wait()

        request = playback.TrackRequest("https://example.com/watch", title, SimpleNamespace(id=11),
                                        self.clock.return_value, status_callback=record)
        await playback.enqueue(self.ctx, request)
        return request

    async def next_audio(self):
        return await asyncio.wait_for(self.handoffs.get(), timeout=2)

    async def test_panel_progresses_from_processing_to_fixed_handoff_time(self):
        # Make these two phases observable even if the fake resolver/reader runs immediately.
        self.stage_displayed = {stage: Event() for stage in (messages.FINDING_STREAM, messages.BUFFERING_AUDIO)}
        request = await self.enqueue()
        await self.next_audio()
        footer = ["*Repeat off · Shuffle off*", "*Queue is empty.*"]
        title = f'**"{TITLE}"**'
        for stage in (messages.FINDING_STREAM, messages.BUFFERING_AUDIO):
            self.assertIn([f"Processing - {stage}", title, *footer], self.pages)
        playing = ["Now Playing - Processed in 3.34 secs", title, "3:35 / 4:34", *footer]
        self.assertEqual(discordbot.status_pages(self.ctx.guild.id)[0].splitlines(), playing)
        self.clock.return_value += 120
        await playback.pause_current(self.ctx)
        self.assertAlmostEqual(request.processed_seconds, 3.34)
        await playback.resume_current(self.ctx)
        self.assertEqual(discordbot.status_pages(self.ctx.guild.id)[0].splitlines(), playing)

    async def test_slow_discord_edit_does_not_delay_the_voice_handoff_or_inflate_its_time(self):
        self.stage_displayed[messages.FINDING_STREAM] = Event()
        self.hold_status_edit = asyncio.Event()
        try:
            request = await self.enqueue()
            await self.next_audio()
            self.assertTrue(self.stage_displayed[messages.FINDING_STREAM].is_set())
            self.clock.return_value += 30
            self.assertAlmostEqual(request.processed_seconds, 3.34)
        finally:
            self.hold_status_edit.set()

    async def test_waiting_in_queue_is_excluded_from_duration(self):
        first = await self.enqueue()
        await self.next_audio()
        second = await self.enqueue()
        self.clock.return_value += 300
        self.voice.source.played_seconds = 274
        self.stop_audio()
        await self.next_audio()
        self.assertAlmostEqual(first.processed_seconds, 3.34)
        self.assertAlmostEqual(second.processed_seconds, 1.34)

    async def test_seek_measures_from_the_command_and_replay_starts_after_the_gap(self):
        request = await self.enqueue()
        await self.next_audio()
        self.clock.return_value += 60
        await playback.seek_current(self.ctx, 30)
        self.clock.return_value += 0.5  # Graceful shutdown of the previous source.
        await self.next_audio()
        self.assertAlmostEqual(request.processed_seconds, 1.09)

        async def replay_gap(request):
            self.clock.return_value += 3
            return True
        with patch.object(playback, "wait_for_replay", replay_gap):
            await playback.toggle_repeat(self.ctx)
            self.voice.source.played_seconds = 244
            self.stop_audio()
            await self.next_audio()
        self.assertAlmostEqual(request.processed_seconds, 0.59)

    async def test_title_markdown_cannot_override_the_panel_format(self):
        title = 'A **remix**'
        request = await self.enqueue()
        await self.next_audio()
        request.title = title
        lines = discordbot.status_pages(self.ctx.guild.id)[0].splitlines()
        self.assertEqual(lines[1], r'**"A \*\*remix\*\*"**')
