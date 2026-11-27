import io
import unittest
from unittest.mock import Mock, patch

import discord

from replay_cache import ReplayCache


class ReplayCacheTests(unittest.TestCase):
    def setUp(self):
        self.cache = ReplayCache()
        self.addCleanup(self.cache.close)

    def test_capture_is_lazy_and_incomplete_recording_cannot_play(self):
        with patch("replay_cache.TemporaryFile", return_value=io.BytesIO()) as create_file:
            self.assertFalse(self.cache.finish())
            create_file.assert_not_called()
            self.cache.append(b"first packet")
            create_file.assert_called_once()
            with self.assertRaises(ValueError):
                self.cache.source()
            self.cache.close()
            self.assertTrue(create_file.return_value.closed)
            self.assertFalse(self.cache.finish())

    def test_local_playback_and_seek_preserve_real_packet_boundaries(self):
        # Vary packet sizes so a fixed byte offset would pick the wrong timestamp.
        packets = [bytes([i]) * (1 + i % 7) for i in range(53)]
        for packet in packets:
            self.cache.append(packet)
        self.assertTrue(self.cache.finish())
        self.cache.append(b"late packet")
        first = self.cache.source()
        self.addCleanup(first.cleanup)
        seek = self.cache.source(1)
        self.addCleanup(seek.cleanup)
        self.assertTrue(seek.is_opus())
        seek.prime(1, "replay")
        seek.hold_audio = True
        self.assertEqual(seek.read(), discord.opus.OPUS_SILENCE)
        self.assertEqual(seek.played_seconds, 0)
        seek.hold_audio = False
        self.assertEqual(seek.read(), packets[50])
        first.prime(1, "replay")
        self.assertEqual(first.read(), packets[0])
        self.assertEqual([seek.read(), seek.read(), seek.read()], [*packets[51:], b""])
        self.assertEqual(seek.played_seconds, 0.06)
        self.assertEqual(first.read(), packets[1])
        with self.assertRaises(ValueError):
            self.cache.source(2)

    def test_discard_during_local_playback_keeps_only_open_reader(self):
        file = io.BytesIO()
        with patch("replay_cache.TemporaryFile", return_value=file):
            self.cache.append(b"first")
            self.cache.append(b"second")
            self.cache.finish()
            source = self.cache.source()
            self.addCleanup(source.cleanup)
            self.assertEqual(source.read(), b"first")
            self.cache.close()
            self.cache.close()
            with self.assertRaises(ValueError):
                self.cache.source()
            self.assertEqual(source.read(), b"second")
            self.assertEqual(source.read(), b"")
            source.cleanup()
            self.assertTrue(file.closed)

    def test_storage_cap_discards_partial_file_and_blocks_further_writes(self):
        cache = ReplayCache(max_bytes=7)
        self.addCleanup(cache.close)
        with patch("replay_cache.TemporaryFile", return_value=io.BytesIO()) as create_file:
            cache.append(b"12345")  # Two header bytes plus five audio bytes.
            self.assertFalse(cache.failed)
            cache.append(b"x")
            cache.append(b"y")
            self.assertTrue(cache.failed)
            self.assertFalse(cache.finish())
            self.assertTrue(create_file.return_value.closed)
            create_file.assert_called_once()

    def test_disk_failures_are_isolated_from_playback(self):
        with patch("replay_cache.TemporaryFile", side_effect=OSError("disk full")):
            self.cache.append(b"packet")
        self.assertTrue(self.cache.failed)
        self.assertFalse(self.cache.finish())
        with self.assertRaises(ValueError):
            self.cache.source()

    def test_flush_failure_discards_the_recording_before_it_can_be_used(self):
        file = Mock(wraps=io.BytesIO())
        file.flush.side_effect = OSError("disk full")
        with patch("replay_cache.TemporaryFile", return_value=file):
            self.cache.append(b"packet")
            self.assertFalse(self.cache.finish())
            with self.assertRaises(ValueError):
                self.cache.source()
            file.close.assert_called_once()
