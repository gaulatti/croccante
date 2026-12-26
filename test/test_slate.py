"""The channel slate contract: order labels to what the no-source slate says (slate.py)."""

import sys
import tempfile
import unittest
from unittest import mock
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
                                 "timezone": DEFAULT_TIMEZONE, "tone": True, "image": ""})

    def test_labels_set_every_line(self):
        slate = slate_from_labels("modoitaliano.tv", {
            "slate.title": "ModoItaliano.tv", "slate.subtitle": "Operations Center", "slate.location": "New York",
            "slate.timezone": "Europe/Rome", "slate.tone": "off"}, self.zones)
        self.assertEqual(slate, {"title": "MODOITALIANO.TV", "subtitle": "OPERATIONS CENTER", "location": "NEW YORK",
                                 "timezone": "Europe/Rome", "tone": False, "image": ""})

    def test_text_is_cleaned_and_cut(self):
        slate = slate_from_labels("x", {"slate.title": "a\x00b\n  c " + "z" * 80}, self.zones)
        self.assertEqual(len(slate["title"]), MAX_TEXT)
        self.assertTrue(slate["title"].startswith("AB C Z"))

    def test_an_unknown_or_escaping_zone_falls_back(self):
        for zone in ("Mars/Olympus", "../../etc/passwd", "/etc/passwd", ""):
            self.assertEqual(slate_from_labels("x", {"slate.timezone": zone}, self.zones)["timezone"], DEFAULT_TIMEZONE)

    def test_an_empty_subtitle_hides_the_line(self):
        self.assertEqual(slate_from_labels("x", {"slate.subtitle": ""}, self.zones)["subtitle"], "")



class SlateEncoderTests(unittest.TestCase):
    def test_the_encoder_is_capped_at_two_threads(self):
        """Uncapped, three slates starved the relays under the pod's CPU limit (2026-12-24)."""
        import pattern_gen

        command = pattern_gen.encoder_command(Path("card.png"), Path("arc.png"), {"tone": False, "image": ""}, "rtmp://x/y")
        self.assertEqual(command[command.index("-threads") + 1], "2")
        self.assertEqual(command[command.index("-filter_complex_threads") + 1], "2")
        self.assertLess(command.index("-filter_complex_threads"), command.index("-i"))


STAT = b"""<rtmp><server>
<application><name>ingest</name><live><stream><name>ch-a</name><nclients>3</nclients>
<client><id>1</id></client><client><id>2</id></client><client><id>3</id></client></stream></live></application>
<application><name>pattern</name><live>
<stream><name>main</name><nclients>1</nclients><client><id>4</id><publishing/></client><publishing/></stream>
<stream><name>ch-a</name><nclients>1</nclients><client><id>5</id></client></stream>
<stream><name>ch-b</name><nclients>3</nclients><client><id>6</id><publishing/></client>
<client><id>7</id></client><client><id>8</id></client><publishing/></stream>
</live></application></server></rtmp>"""


class SlateOnDemandTests(unittest.TestCase):
    """A slate is encoded only while something plays it: Croccante is a fan-out, not an encoder."""

    def setUp(self):
        import pattern_gen
        self.pg = pattern_gen
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.started = []
        patches = [
            mock.patch.object(pattern_gen, "SLATES_DIR", Path(self.tmp.name)),
            mock.patch.object(pattern_gen, "draw", lambda inputs, vf, out: True),
            mock.patch.object(pattern_gen.subprocess, "Popen", self.popen),
            mock.patch.object(pattern_gen, "log", lambda message: None),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.slate = {"title": "A", "subtitle": "", "location": "", "timezone": "UTC", "tone": True, "image": ""}
        self.ready = Path(self.tmp.name) / "a.ready"
        self.channel = pattern_gen.Channel("a", "rtmp://127.0.0.1:1935/pattern/ch-a", self.ready)

    def popen(self, command, **_kwargs):
        process = mock.Mock()
        process.poll.return_value = None
        self.started.append(process)
        return process

    def test_players_counts_only_the_pattern_application_and_never_the_publisher(self):
        self.assertEqual(self.pg.players(STAT), {"main": 0, "ch-a": 1, "ch-b": 2})
        self.assertIsNone(self.pg.players(b"not xml"))

    def test_an_unplayed_slate_is_ready_but_not_encoded(self):
        self.channel.update(self.slate, Path("arc.png"), played=False, now=100.0)
        self.assertEqual(self.started, [])
        self.assertEqual(self.ready.read_text(), "rtmp://127.0.0.1:1935/pattern/ch-a\n")
        self.assertEqual(self.channel.stream, "ch-a")

    def test_a_played_slate_is_encoded_and_stops_ten_seconds_after_its_last_player(self):
        arc = Path("arc.png")
        self.channel.update(self.slate, arc, played=True, now=100.0)
        self.assertEqual(len(self.started), 1)
        self.channel.update(self.slate, arc, played=False, now=109.9)
        self.started[0].terminate.assert_not_called()
        self.channel.update(self.slate, arc, played=False, now=110.0)
        self.started[0].terminate.assert_called_once()
        self.assertIsNone(self.channel.process)
        self.assertTrue(self.ready.exists(), "the slate stays ready for the next player")
        self.channel.update(self.slate, arc, played=True, now=111.0)
        self.assertEqual(len(self.started), 2)

    def test_an_encoder_that_dies_is_started_again_only_while_played(self):
        arc = Path("arc.png")
        self.channel.update(self.slate, arc, played=True, now=100.0)
        self.started[0].poll.return_value = 1
        self.channel.update(self.slate, arc, played=True, now=100.5)
        self.assertEqual(len(self.started), 2)
        self.started[1].poll.return_value = 1
        self.channel.update(self.slate, arc, played=False, now=120.0)
        self.assertEqual(len(self.started), 2)

    def test_an_unreadable_stat_encodes_the_slate(self):
        with mock.patch.object(self.pg.urllib.request, "urlopen", side_effect=OSError("down")):
            self.assertIsNone(self.pg.read_players())
        self.channel.update(self.slate, Path("arc.png"))  # the main loop passes played=True when /stat is None
        self.assertEqual(len(self.started), 1)

if __name__ == "__main__":
    unittest.main()


class StandbyCardTest(unittest.TestCase):
    """Owner, 2026-12-25: with no source Croccante shows the channel's standby card, not bars."""

    def test_the_image_label_is_an_https_address_or_nothing(self):
        from slate import slate_from_labels
        card = "https://cdn.example/assets/standby.webm"
        self.assertEqual(slate_from_labels("tv", {"slate.image": card})["image"], card)
        for bad in ("http://cdn.example/a.webm", "file:///etc/passwd", "https://cdn.example/a b.webm", "https://x/" + "a" * 500, ""):
            self.assertEqual(slate_from_labels("tv", {"slate.image": bad})["image"], "", bad)
        self.assertEqual(slate_from_labels("tv", {})["image"], "")

    def test_a_video_card_loops_and_a_still_is_held_both_silent(self):
        import sys
        import tempfile
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        import pattern_gen
        with tempfile.TemporaryDirectory() as folder:
            video, still = Path(folder) / "a.bin", Path(folder) / "b.bin"
            video.write_bytes(b"\x1a\x45\xdf\xa3webm")
            still.write_bytes(b"\x89PNG\r\n\x1a\n")
            looped = pattern_gen.media_command(video, "rtmp://x/y")
            held = pattern_gen.media_command(still, "rtmp://x/y")
        self.assertIn("-stream_loop", looped)
        self.assertNotIn("-stream_loop", held)
        self.assertIn("-loop", held)
        for command in (looped, held):
            self.assertIn("anullsrc=r=48000:cl=stereo", command)
            self.assertEqual(command[-1], "rtmp://x/y")
