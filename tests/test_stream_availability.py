import asyncio
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import playback


class StreamAvailabilityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = self.enterContext(patch.object(playback, "time", return_value=100.0))
        self.voice = SimpleNamespace(is_connected=lambda: True)
        self.ctx = SimpleNamespace(voice_client=self.voice)
        status = SimpleNamespace(id=1, edit=AsyncMock())
        self.request = playback.TrackRequest("https://example.test/watch", "Song", status, 0)
        self.request.processing = Mock()
        self.info = {
            "id": "song", "url": "https://example.test/audio", "extractor_key": "Youtube",
            "format_id": "251", "protocol": "https", "vcodec": "none",
            "downloader_options": {"http_chunk_size": 1048576}, "available_at": 130,
        }

    async def test_lookup_keeps_availability_on_initial_and_recovery_selections(self):
        with patch.object(playback, "resolve_stream", return_value=self.info):
            for check_formats in (False, True):
                with self.subTest(check_formats=check_formats):
                    result = await playback.lookup_stream(self.request, check_formats=check_formats)
                    self.assertEqual(result.info["available_at"], 130)

    async def test_lookup_discards_invalid_deadlines(self):
        for invalid in ("unknown", float("nan"), float("inf")):
            with self.subTest(invalid=invalid), patch.object(
                playback, "resolve_stream", return_value={**self.info, "available_at": invalid}
            ):
                result = await playback.lookup_stream(self.request)
                self.assertNotIn("available_at", result.info)

    async def test_relay_and_direct_fallback_share_the_original_deadline(self):
        self.request.start_at = 15
        opens = []

        async def advance(seconds):
            self.now.return_value += seconds

        async def open_relay(*_):
            opens.append(("relay", self.now()))
            raise OSError("Relay is unavailable")

        relay = MagicMock()
        relay.__aenter__.side_effect = open_relay

        def direct(*args):
            opens.append(("direct", self.now()))
            return object()

        with (
            patch.object(playback.asyncio, "sleep", side_effect=advance) as sleep,
            patch.object(playback, "resolve_stream", return_value=self.info),
            patch.object(playback, "seekable_media_url", return_value=relay),
            patch.object(playback, "stream_source", side_effect=direct),
            patch.object(playback, "play_source", new_callable=AsyncMock),
            self.assertLogs("discord.music", level="WARNING"),
        ):
            await playback.play_track(self.ctx, self.voice, self.request)
        sleep.assert_awaited_once_with(30)
        self.assertEqual(opens, [("relay", 130.0), ("direct", 130.0)])

    async def test_already_available_and_missing_deadlines_open_without_waiting(self):
        with (
            patch.object(playback.asyncio, "sleep", new_callable=AsyncMock) as sleep,
            patch.object(playback, "stream_source"),
            patch.object(playback, "play_source", new_callable=AsyncMock) as play,
        ):
            for deadline in (None, 99, 100):
                info = self.info.copy()
                if deadline is None:
                    del info["available_at"]
                else:
                    info["available_at"] = deadline
                stream = playback.ResolvedStream(info, "direct", False)
                await playback.play_resolved(self.ctx, self.voice, self.request, stream)
        sleep.assert_not_awaited()
        self.assertEqual(play.await_count, 3)

    async def test_cached_replay_passes_deadline_to_downloader_after_wait(self):
        self.request.resolved_stream = playback.ResolvedStream(self.info, "retry", False)
        producer = MagicMock()
        producer.__enter__.return_value = producer
        producer.poll.return_value = 0

        async def advance(seconds):
            self.now.return_value += seconds

        def start(args, **kwargs):
            self.assertEqual(self.now(), 130)
            info_file = Path(args[args.index("--load-info-json") + 1])
            self.assertEqual(json.loads(info_file.read_text(encoding="utf-8"))["available_at"], 130)
            return producer

        with (
            patch.object(playback.asyncio, "sleep", side_effect=advance) as sleep,
            patch.object(playback, "resolve_stream") as resolve,
            patch.object(playback.subprocess, "Popen", side_effect=start) as spawn,
            patch.object(playback, "MusicSource", return_value=SimpleNamespace(capture=None)),
            patch.object(playback, "play_source", new_callable=AsyncMock),
        ):
            await playback.play_track(self.ctx, self.voice, self.request, replaying=True)
        sleep.assert_awaited_once_with(30)
        spawn.assert_called_once()
        resolve.assert_not_called()

    async def test_cancel_during_availability_wait_never_launches_the_downloader(self):
        waiting = asyncio.Event()

        async def wait_for_deadline(seconds):
            waiting.set()
            await asyncio.Event().wait()

        stream = playback.ResolvedStream(self.info, "chunked", False)
        with (
            patch.object(playback.asyncio, "sleep", side_effect=wait_for_deadline),
            patch.object(playback.subprocess, "Popen", side_effect=AssertionError("early downloader")) as start,
        ):
            job = asyncio.create_task(playback.play_resolved(self.ctx, self.voice, self.request, stream))
            try:
                await asyncio.wait_for(waiting.wait(), 1)
            finally:
                job.cancel()
                await asyncio.gather(job, return_exceptions=True)
        self.assertTrue(job.cancelled())
        start.assert_not_called()
