"""source_bus: the choice of source and the FLV tags it writes. Unit: no ffmpeg, nginx or network."""
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import source_bus  # noqa: E402


class TagTest(unittest.TestCase):
    def test_a_tag_carries_its_size_and_a_32_bit_timestamp(self):
        tag = source_bus.flv_tag(source_bus.VIDEO, 0x01020304, b"abc")
        self.assertEqual(tag[0], 9)
        self.assertEqual(tag[1:4], b"\x00\x00\x03")
        self.assertEqual(tag[4:8], b"\x02\x03\x04\x01")  # low 24 bits, then the extension byte
        self.assertEqual(tag[11:14], b"abc")
        self.assertEqual(int.from_bytes(tag[-4:], "big"), 14)

    def test_headers_and_keyframes_are_told_apart(self):
        self.assertTrue(source_bus.is_header(source_bus.VIDEO, b"\x17\x00rest"))
        self.assertTrue(source_bus.is_header(source_bus.AUDIO, b"\xaf\x00rest"))
        self.assertFalse(source_bus.is_header(source_bus.VIDEO, b"\x17\x01rest"))
        self.assertTrue(source_bus.is_keyframe(source_bus.VIDEO, b"\x17\x01rest"))
        self.assertFalse(source_bus.is_keyframe(source_bus.VIDEO, b"\x27\x01rest"))
        self.assertFalse(source_bus.is_keyframe(source_bus.VIDEO, b"\x17\x00rest"))
        self.assertFalse(source_bus.is_keyframe(source_bus.AUDIO, b"\xaf\x01rest"))


class TimestampTest(unittest.TestCase):
    def test_a_track_never_repeats_or_goes_back_across_a_cut(self):
        written = []
        feed = source_bus.Feed("main", files=object())
        feed._write = lambda data: written.append(data) or True
        feed._emit(source_bus.VIDEO, 1000, b"\x27\x01a")
        feed.offset = 500          # the next source's clock starts lower
        feed._emit(source_bus.VIDEO, 400, b"\x27\x01b")   # would be 900: behind
        feed._emit(source_bus.AUDIO, 400, b"\xaf\x01c")
        stamps = [int.from_bytes(tag[4:7], "big") for tag in written]
        self.assertEqual(stamps, [1000, 1001, 900])


class WantedSourceTest(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.TemporaryDirectory()
        self.addCleanup(self.root.cleanup)
        state = Path(self.root.name)
        self.patches = (source_bus.STATE_DIR, source_bus.PROGRAMS_DIR, source_bus.FILLER_STORE_DIR)
        source_bus.STATE_DIR, source_bus.PROGRAMS_DIR = state, state / "programs"
        source_bus.FILLER_STORE_DIR = state / "fillers"
        self.addCleanup(self._restore)
        self.files = source_bus.ProgramFiles("main")
        (self.files.directory / "control").mkdir(parents=True)

    def _restore(self):
        source_bus.STATE_DIR, source_bus.PROGRAMS_DIR, source_bus.FILLER_STORE_DIR = self.patches

    def test_a_stream_is_started_only_with_a_session_and_the_started_state(self):
        control = self.files.directory / "control"
        self.assertFalse(self.files.started())
        (control / "session.id").write_text("s\n")
        (control / "requested.state").write_text("stopped\n")
        self.assertFalse(self.files.started())
        (control / "requested.state").write_text("started\n")
        self.assertTrue(self.files.started())

    def test_with_no_publisher_the_feed_is_on_the_generic_slate_then_the_channels_own(self):
        self.assertEqual(self.files.wanted(), ("pattern", source_bus.PATTERN_URL))
        slates = source_bus.STATE_DIR / "slates"
        slates.mkdir()
        (slates / "main.ready").write_text("rtmp://127.0.0.1:1935/pattern/ch-main\n")
        self.assertEqual(self.files.wanted(), ("pattern", "rtmp://127.0.0.1:1935/pattern/ch-main"))

    def test_an_admitted_publisher_is_the_source(self):
        (self.files.directory / "publisher").write_text("ingest\n")
        self.assertEqual(self.files.wanted(), ("live", "rtmp://127.0.0.1:1935/ingest/main"))
        self.assertEqual(self.files.fallback()[0], "pattern")

    def test_the_filler_runs_only_once_a_publisher_has_been_seen(self):
        import hashlib
        version = source_bus.FILLER_STORE_DIR / hashlib.sha256(b"main").hexdigest() / "v1"
        version.mkdir(parents=True)
        (version / "filler.flv").write_bytes(b"FLV")
        (self.files.directory / "control" / "active-filler.version").write_text("v1\n")
        self.assertEqual(self.files.wanted()[0], "pattern")
        (self.files.directory / "publisher.seen").write_text("1\n")
        self.assertEqual(self.files.wanted(), ("filler", str(version / "filler.flv")))

    def test_the_mode_file_uses_the_destination_states(self):
        self.files.report("live")
        self.assertEqual((self.files.directory / "bus.mode").read_text(), "relaying\n")


class ReplacedPublisherTest(unittest.TestCase):
    """nginx keeps a player connected when its publisher is replaced: the feed must open the source anew."""

    def test_a_source_whose_clock_starts_over_ends(self):
        tags = [
            (source_bus.VIDEO, 0, b"\x17\x00header"), (source_bus.VIDEO, 5000, b"\x17\x01key"),
            (source_bus.VIDEO, 5033, b"\x27\x01a"), (source_bus.VIDEO, 40, b"\x27\x01new-clock"),
            (source_bus.VIDEO, 73, b"\x27\x01never-read"),
        ]
        body = source_bus.FLV_HEADER + b"".join(source_bus.flv_tag(*tag) for tag in tags)
        source = source_bus.Source("live", "x", [sys.executable, "-c",
                                                 f"import sys; sys.stdout.buffer.write({body!r})"])
        self.addCleanup(source.close)
        source.process.wait(timeout=10)
        for _ in range(200):
            if source.ended:
                break
            time.sleep(0.01)
        self.assertTrue(source.ended)
        read = []
        while not source.tags.empty():
            read.append(source.tags.get()[1])
        self.assertEqual(read, [5000, 5033])

    def test_a_new_admission_on_the_same_address_reopens_the_source(self):
        class Files:
            serial = "1"

            def wanted(self):
                return ("live", "rtmp://x/ingest/main")

            def fallback(self):
                return ("pattern", "rtmp://x/pattern/main")

            def admission(self):
                return self.serial

            def report(self, kind):
                pass

        class Quiet:
            def __init__(self, kind, address):
                self.kind, self.address, self.key = kind, address, (kind, address)
                self.closed = False

            def gone(self, now):
                return False

            def close(self):
                self.closed = True

        files = Files()
        feed = source_bus.Feed("main", files=files)
        feed._open = lambda key: (setattr(feed, "admission", feed._admission()), Quiet(*key))[1]
        feed._choose(0.0)
        first = feed.pending
        feed.current, feed.pending = first, None
        feed._choose(1.0)
        self.assertIs(feed.current, first)       # the same publisher: nothing is reopened
        self.assertIsNone(feed.pending)
        files.serial = "2"
        feed._choose(2.0)
        self.assertTrue(first.closed)
        self.assertIsNone(feed.current)
        self.assertEqual(feed.pending.key, first.key)
        self.assertIsNot(feed.pending, first)


if __name__ == "__main__":
    unittest.main()
