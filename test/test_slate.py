"""The channel slate contract: order labels to what the no-source slate says (slate.py)."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from slate import DEFAULT_SUBTITLE, DEFAULT_TIMEZONE, MAX_TEXT, slate_from_labels  # noqa: E402


class SlateTests(unittest.TestCase):
    def setUp(self):
        self.zones = Path(tempfile.mkdtemp())
        (self.zones / "Europe").mkdir()
        (self.zones / "Europe" / "Rome").write_text("")

    def test_defaults_come_from_the_stream_id(self):
        slate = slate_from_labels("fifthbell", {}, self.zones)
        self.assertEqual(slate, {"title": "FIFTHBELL", "subtitle": DEFAULT_SUBTITLE, "location": "",
                                 "timezone": DEFAULT_TIMEZONE, "tone": True})

    def test_labels_set_every_line(self):
        slate = slate_from_labels("modoitaliano.tv", {
            "slate.title": "ModoItaliano.tv", "slate.subtitle": "Operations Center", "slate.location": "New York",
            "slate.timezone": "Europe/Rome", "slate.tone": "off"}, self.zones)
        self.assertEqual(slate, {"title": "MODOITALIANO.TV", "subtitle": "OPERATIONS CENTER", "location": "NEW YORK",
                                 "timezone": "Europe/Rome", "tone": False})

    def test_text_is_cleaned_and_cut(self):
        slate = slate_from_labels("x", {"slate.title": "a\x00b\n  c " + "z" * 80}, self.zones)
        self.assertEqual(len(slate["title"]), MAX_TEXT)
        self.assertTrue(slate["title"].startswith("AB C Z"))

    def test_an_unknown_or_escaping_zone_falls_back(self):
        for zone in ("Mars/Olympus", "../../etc/passwd", "/etc/passwd", ""):
            self.assertEqual(slate_from_labels("x", {"slate.timezone": zone}, self.zones)["timezone"], DEFAULT_TIMEZONE)

    def test_an_empty_subtitle_hides_the_line(self):
        self.assertEqual(slate_from_labels("x", {"slate.subtitle": ""}, self.zones)["subtitle"], "")


if __name__ == "__main__":
    unittest.main()


class SlateEncoderTests(unittest.TestCase):
    def test_the_encoder_is_capped_at_two_threads(self):
        """Uncapped, three slates starved the relays under the pod's CPU limit (2026-12-24)."""
        import pattern_gen

        command = pattern_gen.encoder_command(Path("card.png"), Path("arc.png"), {"tone": False}, "rtmp://x/y")
        self.assertEqual(command[command.index("-threads") + 1], "2")
        self.assertEqual(command[command.index("-filter_complex_threads") + 1], "2")
        self.assertLess(command.index("-filter_complex_threads"), command.index("-i"))
