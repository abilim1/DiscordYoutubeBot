import unittest
from unittest.mock import patch

import yt_dlp

import playback


class FormatSelectionTests(unittest.TestCase):
    def resolve(self, *, check_formats=False, rejected=()):
        # Use yt-dlp's real format selector. Only the extractor input and network reads are fixtures.
        url = "https://example.test/watch"
        formats = [
            ("250", "webm", "none", "opus", 64),
            ("251", "webm", "none", "opus", 128),
            ("140", "m4a", "none", "mp4a.40.2", 128),
            ("248", "webm", "vp9", "none", 0),
            ("22", "mp4", "avc1", "mp4a.40.2", 128),
            ("137", "mp4", "avc1", "none", 0),
        ]
        info = {
            "id": "song", "title": "Song", "extractor": "fixture",
            "extractor_key": "Fixture", "webpage_url": url,
            "formats": [
                {"format_id": format_id, "ext": ext, "vcodec": vcodec, "acodec": acodec,
                 "abr": bitrate, "url": f"https://example.test/audio/{format_id}"}
                for format_id, ext, vcodec, acodec, bitrate in formats
            ],
        }
        probes = []

        def extract(ydl, requested, *, download):
            self.assertEqual(requested, url)
            self.assertFalse(download)
            return ydl.process_ie_result(info, download=False)

        def probe(ydl, path, fmt, *, test, subtitle=False):
            self.assertTrue(test)
            probes.append(fmt["format_id"])
            return fmt["format_id"] not in rejected, None

        with (
            patch.object(yt_dlp.YoutubeDL, "extract_info", extract),
            patch.object(yt_dlp.YoutubeDL, "dl", probe),
            patch.object(yt_dlp.YoutubeDL, "report_warning"),
        ):
            selected = playback.resolve_stream(url, use_cookies=False, check_formats=check_formats)
        return selected["format_id"], probes

    def test_initial_lookup_selects_preferred_audio_without_probing(self):
        self.assertEqual(self.resolve(), ("251", []))

    def test_recovery_probes_only_until_the_first_working_audio(self):
        self.assertEqual(self.resolve(check_formats=True), ("251", ["251"]))
        self.assertEqual(self.resolve(check_formats=True, rejected={"251"}), ("250", ["251", "250"]))

    def test_recovery_falls_back_to_other_audio_if_opus_is_unavailable(self):
        result = self.resolve(check_formats=True, rejected={"251", "250"})
        self.assertEqual(result, ("140", ["251", "250", "140"]))
