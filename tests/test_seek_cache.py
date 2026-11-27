import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import playback


class SeekCacheTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.voice = SimpleNamespace(is_connected=lambda: True)
        self.ctx = SimpleNamespace(voice_client=self.voice)
        status = SimpleNamespace(id=1, content="", edit=AsyncMock())
        self.request = playback.TrackRequest("https://example.com/watch", "Example", status, 0, start_at=90)
        self.info = {
            "url": "https://example.com/cached",
            "id": "example",
            "title": "Example",
            "extractor_key": "Youtube",
            "format_id": "251",
            "protocol": "https",
            "vcodec": "none",
            "downloader_options": {"http_chunk_size": 1 << 20},
        }
        self.request.resolved_stream = playback.ResolvedStream(self.info, "chunked", True)

    async def seek(self):
        await playback.play_track(self.ctx, self.voice, self.request, seeking=True)

    async def test_working_stream_is_reused_without_lookup(self):
        with patch.object(playback, "resolve_stream") as resolve, patch.object(playback, "play_resolved") as play:
            await self.seek()
        resolve.assert_not_called()
        play.assert_awaited_once_with(self.ctx, self.voice, self.request, self.request.resolved_stream)

    async def test_rejected_stream_refreshes_once_and_keeps_direct_fallback(self):
        fresh = {**self.info, "url": "https://example.com/fresh"}
        with (
            patch.object(playback, "resolve_stream", return_value=fresh) as resolve,
            patch.object(playback, "play_resolved") as play,
        ):
            play.side_effect = [
                playback.StreamOpenError("Expired URL"),
                playback.StreamOpenError("Range source unavailable"),
                None,
            ]
            await self.seek()
        resolve.assert_called_once_with(self.request.url, use_cookies=True, check_formats=True, request_id=1)
        attempts = [call.args[-1] for call in play.await_args_list]
        self.assertEqual(
            [(stream.info["url"], stream.path) for stream in attempts],
            [(self.info["url"], "chunked"), (fresh["url"], "retry"), (fresh["url"], "direct")],
        )

    async def test_expired_stream_refreshes_before_playback_with_same_cookie_policy(self):
        expired = {**self.info, "url": "https://example.com/cached?expire=1"}
        self.request.resolved_stream = playback.ResolvedStream(expired, "chunked", False)
        with (
            patch.object(playback, "resolve_stream", return_value=self.info) as resolve,
            patch.object(playback, "play_resolved") as play,
        ):
            await self.seek()
        resolve.assert_called_once_with(self.request.url, use_cookies=False, check_formats=True, request_id=1)
        play.assert_awaited_once()
        stream = play.await_args.args[-1]
        self.assertEqual(stream.info["url"], self.info["url"])
        self.assertFalse(stream.use_cookies)

    async def test_midtrack_failure_does_not_replay(self):
        with patch.object(playback, "resolve_stream") as resolve, patch.object(playback, "play_resolved") as play:
            play.side_effect = RuntimeError("Audio stopped after playback started")
            with self.assertRaisesRegex(RuntimeError, "after playback started"):
                await self.seek()
        resolve.assert_not_called()
        play.assert_awaited_once()
