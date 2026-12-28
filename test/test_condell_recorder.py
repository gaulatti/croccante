#!/usr/bin/env python3
"""The condell recorder (croccante#68): parts on disk, their states, and that nothing in it raises.

The capture runtime and the as-aired session are the real ones, on a temporary directory. The capture
process, both probes and the clock are fakes: no ffmpeg, no socket.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import condell_recorder as recorder
import condell_wire as wire
from condell_recorder import StreamRecorder
from recording_manifest import validate_manifest

STREAM = "fifthbell"
BUS = "rtmp://127.0.0.1:1935/bus/fifthbell"
VIDEO = {"codec": "h264", "width": 1920, "height": 1080, "frameRate": {"numerator": 30, "denominator": 1}}
AUDIO = {"codec": "aac", "sampleRateHz": 48000, "channels": 2}
START = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)
SECRET = "principal-never-in-a-manifest"


class Clock:
    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: int) -> None:
        self.now += timedelta(**delta)


class FakeProcess:
    def __init__(self) -> None:
        self.alive = True

    def poll(self):
        return None if self.alive else 0

    def terminate(self) -> None:
        self.alive = False

    def wait(self, timeout: int) -> None:
        return None


class RecorderCase(unittest.TestCase):
    background = False

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "as-aired"
        self.clock = Clock()
        self.commands: list[list[str]] = []
        self.processes: list[FakeProcess] = []
        self.probed: list[str] = []
        self.media: object = (VIDEO, AUDIO)
        self.recorder = self.make()

    def make(self, **changes) -> StreamRecorder:
        values = dict(probe_bus=self.probe_bus, probe=self.probe, start=self.launch, clock=self.clock,
                      background=self.background)
        values.update(changes)
        return StreamRecorder(self.root, **values)

    def probe_bus(self, source: str):
        self.probed.append(source)
        if isinstance(self.media, Exception):
            raise self.media
        return self.media

    def probe(self, path: Path) -> dict:
        # A segment of another size than the part declared: the bus changed source.
        return {"durationMs": 6000, "video": {**VIDEO, "width": 1280, "height": 720}, "audio": AUDIO}

    def launch(self, command: list[str]) -> FakeProcess:
        self.commands.append(command)
        process = FakeProcess()
        self.processes.append(process)
        return process

    def directories(self, stream_id: str = STREAM) -> list[Path]:
        directory = self.root / stream_id
        return sorted(directory.iterdir()) if directory.is_dir() else []

    def segment(self, directory: Path, number: int) -> None:
        (directory / "artifacts" / f"segment-{number:06d}.ts").write_bytes(bytes([number]) * 100)
        self.clock.advance(seconds=6)

    def record(self, segments: int = 2, label: str = "show-1", principal: str = SECRET) -> Path:
        """Arm, open a part and register ``segments`` segments in it."""
        before = set(self.directories())
        self.recorder.arm(STREAM, label, principal)
        self.recorder.tick()
        [directory] = set(self.directories()) - before
        for number in range(1, segments + 2):
            self.segment(directory, number)
        self.recorder.tick()
        return directory


class ProbeTests(unittest.TestCase):
    def test_the_bus_probe_reads_the_feed_without_a_duration(self) -> None:
        command = recorder.build_bus_probe_command(BUS)
        self.assertEqual((command[0], command[-1]), ("ffprobe", BUS))
        self.assertIn("-rw_timeout", command)
        document = {"streams": [
            {"codec_type": "data"},
            {"codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080,
             "avg_frame_rate": "30000/1001", "r_frame_rate": "30/1"},
            {"codec_type": "video", "codec_name": "ignored"},
            {"codec_type": "audio", "codec_name": "aac", "sample_rate": "48000", "channels": 2},
            {"codec_type": "audio", "codec_name": "ignored"},
        ]}
        video, audio = recorder.parse_bus_probe(json.dumps(document))
        self.assertEqual(video, {"codec": "h264", "width": 1920, "height": 1080,
                                 "frameRate": {"numerator": 30000, "denominator": 1001}})
        self.assertEqual(audio, AUDIO)

    def test_a_frame_rate_outside_the_manifest_bounds_is_rounded_or_taken_from_the_other_field(self) -> None:
        self.assertEqual(recorder._frame_rate({"avg_frame_rate": "359000/12003"}), {"numerator": 30, "denominator": 1})
        self.assertEqual(recorder._frame_rate({"avg_frame_rate": "0/0", "r_frame_rate": "25/1"}),
                         {"numerator": 25, "denominator": 1})
        self.assertEqual(recorder._frame_rate({"avg_frame_rate": "1000000/1", "r_frame_rate": "50/1"}),
                         {"numerator": 50, "denominator": 1})
        for stream in ({}, {"avg_frame_rate": "N/A", "r_frame_rate": "0/0"}):
            with self.assertRaises(ValueError):
                recorder._frame_rate(stream)

    def test_a_feed_with_no_media_is_not_a_profile(self) -> None:
        with self.assertRaises(ValueError):
            recorder.parse_bus_probe(json.dumps({"streams": []}))
        audio_only = {"streams": [{"codec_type": "audio", "codec_name": "aac", "sample_rate": "44100", "channels": 1}]}
        self.assertEqual(recorder.parse_bus_probe(json.dumps(audio_only)),
                         (None, {"codec": "aac", "sampleRateHz": 44100, "channels": 1}))

    def test_the_default_probe_runs_ffprobe_with_a_timeout(self) -> None:
        document = json.dumps({"streams": [{"codec_type": "audio", "codec_name": "aac", "sample_rate": "48000", "channels": 2}]})
        done = subprocess.CompletedProcess([], 0, stdout=document, stderr="")
        with patch.object(recorder.subprocess, "run", return_value=done) as run:
            self.assertEqual(recorder.default_probe_bus(BUS), (None, AUDIO))
        self.assertEqual(run.call_args.kwargs["timeout"], recorder.PROBE_TIMEOUT_SECONDS)
        self.assertIs(run.call_args.kwargs["check"], True)

    def test_a_segment_keeps_the_declared_profile_and_its_own_duration(self) -> None:
        measure = recorder.declared_probe(VIDEO, AUDIO, lambda path: {"durationMs": 5994, "video": None, "audio": None})
        self.assertEqual(measure(Path("x")), {"durationMs": 5994, "video": VIDEO, "audio": AUDIO})


class LifecycleTests(RecorderCase):
    def test_nothing_is_recorded_without_a_label(self) -> None:
        self.recorder.tick()
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        self.assertIsNone(self.recorder.state(STREAM))
        self.assertIsNone(self.recorder.snapshot(STREAM))
        self.assertEqual(self.recorder.parts(STREAM), [])
        self.assertEqual((self.commands, self.probed, self.recorder.failures), ([], [], 0))

    def test_armed_waits_for_media_then_records_the_bus(self) -> None:
        self.media = RuntimeError("nothing on the bus yet")
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.assertEqual(self.recorder.state(STREAM), (wire.ACCEPTED, ""))
        self.recorder.tick()
        self.recorder.tick()  # within the retry pause: the bus is not probed again
        self.assertEqual((self.probed, self.commands), ([BUS], []))
        self.assertEqual(self.recorder.state(STREAM), (wire.ACCEPTED, ""))
        self.media = (VIDEO, AUDIO)
        self.clock.advance(seconds=recorder.RETRY_SECONDS)
        self.recorder.tick()
        self.assertEqual(len(self.commands), 1)
        self.assertEqual(self.commands[0][self.commands[0].index("-i") + 1], BUS)
        self.assertEqual(self.recorder.state(STREAM), (wire.ACCEPTED, ""))
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.LIVE, ""))
        self.assertEqual(self.recorder.snapshot(STREAM)["state"], "recording")
        [part] = self.recorder.parts(STREAM)
        self.assertEqual((part.recording.state, part.recording.label, part.principal), ("recording", "show-1", SECRET))
        self.assertEqual((part.recording.started_at, part.recording.ended_at, part.recording.sha256), ("2026-12-27T12:00:02.000Z", "", ""))
        self.assertIsNone(part.final)

    def test_removing_the_label_finalizes_the_part_into_one_file(self) -> None:
        directory = self.record(segments=2)
        [open_part] = self.recorder.parts(STREAM)
        self.assertEqual((open_part.recording.byte_length, open_part.recording.duration_ms), (200, 12000))
        self.recorder.disarm(STREAM)
        self.assertIsNone(self.recorder.state(STREAM))
        self.recorder.tick()
        manifest = json.loads((directory / "manifest.json").read_text())
        validate_manifest(manifest, artifact_root=directory)
        self.assertEqual(manifest["state"], "complete")
        # The bus changed size on the way; the part kept recording under the profile it opened with.
        self.assertEqual(manifest["capture"]["profile"]["video"], VIDEO)
        self.assertEqual([slot["finalStatus"] for slot in manifest["destinations"]], ["accepted"])
        [part] = self.recorder.parts(STREAM)
        self.assertEqual(part.recording.id, directory.name)
        self.assertEqual(part.recording.state, "complete")
        self.assertEqual(part.recording.byte_length, 300)
        self.assertEqual(part.recording.duration_ms, 18000)
        self.assertEqual(part.recording.sha256, manifest["capture"]["finalArtifact"]["sha256"])
        self.assertTrue(part.recording.ended_at)
        self.assertEqual(part.final.read_bytes(), b"\x01" * 100 + b"\x02" * 100 + b"\x03" * 100)
        self.assertFalse(self.processes[0].alive)

    def test_the_owner_and_the_label_are_beside_the_manifest_never_in_it(self) -> None:
        directory = self.record(label="show-9")
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        self.assertEqual(json.loads((directory / recorder.SIDECAR).read_text()), {"label": "show-9", "principalId": SECRET})
        for name in ("manifest.json", "report.txt"):
            text = (directory / name).read_text()
            for private in (SECRET, "show-9", STREAM, "rtmp://"):
                self.assertNotIn(private, text)
        self.assertNotIn(SECRET, repr(self.recorder.parts(STREAM)))

    def test_the_same_label_and_principal_keep_the_part_and_a_change_opens_another(self) -> None:
        first = self.record()
        self.recorder.arm(STREAM, "show-1", SECRET)  # a renewal, or a new generation with the same label
        self.recorder.tick()
        self.assertEqual(len(self.commands), 1)
        self.recorder.arm(STREAM, "show-2", SECRET)
        self.recorder.tick()
        self.assertEqual(len(self.commands), 2)
        self.assertEqual({part.recording.label: part.recording.state for part in self.recorder.parts(STREAM)},
                         {"show-1": "complete", "show-2": "recording"})
        self.recorder.arm(STREAM, "show-2", "another-principal")
        self.recorder.tick()
        self.assertEqual(len(self.directories()), 2)  # the part that held nothing is not kept
        self.assertEqual(len(self.commands), 3)
        self.assertTrue(first.is_dir())

    def test_parts_are_listed_newest_first(self) -> None:
        self.record(label="one")
        self.record(label="two")
        self.assertEqual([part.recording.label for part in self.recorder.parts(STREAM)], ["two", "one"])

    def test_a_part_that_recorded_nothing_is_removed(self) -> None:
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.recorder.tick()
        self.assertEqual(len(self.directories()), 1)
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        self.assertEqual(self.directories(), [])

    def test_a_capture_that_ends_by_itself_closes_the_part_whole_and_the_next_one_opens(self) -> None:
        directory = self.record(segments=1)
        self.processes[0].alive = False  # the bus went away
        self.recorder.tick()
        manifest = json.loads((directory / "manifest.json").read_text())
        self.assertEqual(manifest["state"], "complete")
        self.assertTrue(manifest["capture"]["finalArtifact"])
        self.assertEqual(self.recorder.state(STREAM), (wire.ACCEPTED, ""))
        self.recorder.tick()
        self.assertEqual(len(self.commands), 1)  # the bus is probed again only after the pause
        self.clock.advance(seconds=recorder.RETRY_SECONDS)
        self.recorder.tick()
        self.assertEqual(len(self.commands), 2)
        self.assertEqual(len(self.directories()), 2)

    def test_an_hour_long_part_is_closed_after_the_next_one_opened(self) -> None:
        first = self.record(segments=1)
        self.clock.advance(seconds=recorder.MAX_PART_SECONDS)
        self.recorder.tick()
        self.assertEqual(len(self.commands), 2)
        self.assertTrue(self.processes[1].alive)
        self.assertFalse(self.processes[0].alive)
        self.assertEqual(json.loads((first / "manifest.json").read_text())["state"], "complete")
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.LIVE, ""))
        self.assertEqual([part.recording.state for part in self.recorder.parts(STREAM)], ["recording", "complete"])

    def test_a_next_part_that_cannot_open_still_closes_the_long_one(self) -> None:
        first = self.record(segments=1)
        self.clock.advance(seconds=recorder.MAX_PART_SECONDS)
        with patch.object(recorder.uuid, "uuid4", side_effect=RuntimeError("no id")):
            self.recorder.tick()
        self.assertEqual(json.loads((first / "manifest.json").read_text())["state"], "complete")
        self.assertEqual(self.recorder.state(STREAM), (wire.FAILED, recorder.RECORDER_UNAVAILABLE))
        self.recorder.tick()  # the closed part's process is gone: the recorder starts over
        self.clock.advance(seconds=recorder.RETRY_SECONDS)
        self.recorder.tick()
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.LIVE, ""))

    def test_shutdown_closes_every_open_part(self) -> None:
        directory = self.record()
        self.recorder.shutdown(1)
        self.assertEqual(json.loads((directory / "manifest.json").read_text())["state"], "complete")
        self.assertIsNone(self.recorder.state(STREAM))


class FailureTests(RecorderCase):
    def test_a_full_store_is_reported_and_tried_again_later(self) -> None:
        other = self.make()
        with patch("capture_runtime.MAX_TOTAL_BYTES", 250), patch("capture_runtime.MAX_SESSION_BYTES", 250):
            self.record(segments=2)  # 300 bytes on disk, in a part that is still open
            other.arm("another", "show-2", SECRET)
            other.tick()
            other.tick()
            self.assertEqual(other.state("another"), (wire.FAILED, recorder.DISK_FULL))
            self.assertEqual((len(self.commands), len(self.probed)), (1, 2))
            other.tick()
            self.assertEqual(len(self.probed), 2)  # not probed again inside the failure pause
            self.assertEqual(self.directories("another"), [])
        self.clock.advance(seconds=recorder.FAILURE_RETRY_SECONDS)
        other.tick()
        other.tick()
        self.assertEqual(other.state("another"), (wire.LIVE, ""))

    def test_a_capture_that_cannot_start_is_recorder_unavailable(self) -> None:
        def refuse(command):
            raise OSError("no ffmpeg")

        self.recorder = self.make(start=refuse)
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.recorder.tick()
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.FAILED, recorder.RECORDER_UNAVAILABLE))
        self.assertEqual(self.directories(), [])

    def test_a_session_that_cannot_open_is_recorder_unavailable(self) -> None:
        self.media = (None, None)  # no stream at all: the capture settings refuse it
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.recorder.tick()
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.FAILED, recorder.RECORDER_UNAVAILABLE))
        self.assertEqual(self.directories(), [])

    def test_a_capture_interrupted_inside_a_tick_ends_its_part(self) -> None:
        self.record(segments=1)
        process = self.processes[0]
        calls = iter([None])  # alive when the recorder looks, gone when the session polls
        process.poll = lambda: next(calls, 1)
        self.recorder.tick()
        self.assertEqual(self.recorder.state(STREAM), (wire.FAILED, recorder.CAPTURE_INTERRUPTED))
        [part] = self.recorder.parts(STREAM)
        self.assertEqual(part.recording.state, "partial")
        self.assertIsNone(part.final)

    def test_a_runtime_that_raises_is_counted_and_reported(self) -> None:
        class Broken:
            def __init__(self, *args, **kwargs) -> None:
                raise RuntimeError("recorder fault")

        self.recorder = self.make(runtime_class=Broken)
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.recorder.tick()
        self.assertEqual(self.recorder.failures, 1)
        self.assertEqual(self.recorder.state(STREAM), (wire.FAILED, recorder.RECORDER_UNAVAILABLE))
        self.assertEqual(self.directories(), [])
        self.recorder.tick()  # inside the failure pause nothing is tried
        self.assertEqual(self.recorder.failures, 1)
        self.clock.advance(seconds=recorder.FAILURE_RETRY_SECONDS)
        self.recorder.tick()
        self.assertEqual(self.recorder.failures, 2)
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        self.assertEqual(self.recorder.failures, 2)

    def test_a_close_or_a_snapshot_that_raises_is_absorbed(self) -> None:
        self.record()
        entry = self.recorder._armed[STREAM]

        class Faulty:
            def stop(self) -> None:
                raise RuntimeError("close fault")

            def snapshot(self):
                raise RuntimeError("snapshot fault")

        entry.runtime = Faulty()
        self.assertIsNone(self.recorder.snapshot(STREAM))
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        self.assertEqual(self.recorder.failures, 1)
        self.assertEqual(self.recorder._finalizing, set())

    def test_a_stream_retired_while_its_tick_runs_is_left_for_the_next_tick(self) -> None:
        self.recorder.arm(STREAM, "show-1", SECRET)
        entry = self.recorder._armed[STREAM]
        entry.wanted = False
        self.recorder.tick()
        self.assertEqual(self.probed, [])


class DiskTests(RecorderCase):
    def test_what_is_not_a_recording_is_not_listed(self) -> None:
        directory = self.record()
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        stream = self.root / STREAM
        legacy = stream / str(uuid.uuid4())  # a legacy as-aired session: no sidecar
        legacy.mkdir()
        (legacy / "manifest.json").write_text((directory / "manifest.json").read_text())
        named = stream / "not-a-part"
        named.mkdir()
        for name in ("manifest.json", recorder.SIDECAR):
            (named / name).write_text((directory / name).read_text())
        broken = stream / str(uuid.uuid4())
        broken.mkdir()
        (broken / "manifest.json").write_text("{}")
        (broken / recorder.SIDECAR).write_text((directory / recorder.SIDECAR).read_text())
        unreadable = stream / str(uuid.uuid4())
        unreadable.mkdir()
        (unreadable / "manifest.json").write_text("[1]")
        (unreadable / recorder.SIDECAR).write_text("not json")
        self.assertEqual([part.recording.id for part in self.recorder.parts(STREAM)], [directory.name])
        self.assertEqual(self.recorder.parts("never-recorded"), [])

    def test_a_closed_part_without_its_file_has_nothing_to_read(self) -> None:
        directory = self.record()
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        (directory / recorder.FINAL).unlink()
        [part] = self.recorder.parts(STREAM)
        self.assertEqual(part.recording.state, "complete")
        self.assertIsNone(part.final)

    def test_a_part_another_pod_is_closing_or_lost_is_told_apart(self) -> None:
        directory = self.record()
        now = self.clock().timestamp()
        os.utime(directory / "manifest.json", (now, now))
        self.assertEqual(recorder.read_part(directory, now=now).recording.state, "recording")
        self.assertEqual(recorder.read_part(directory, finalizing=frozenset({directory.name}), now=now).recording.state, "finalizing")
        late = now + recorder.ORPHAN_SECONDS + 1
        self.assertEqual(recorder.read_part(directory, now=late).recording.state, "failed")
        self.assertEqual(recorder.read_part(directory).recording.state, "failed")  # the real clock is far ahead

    def test_unclosed_parts_are_removed_after_the_retention_period_and_closed_ones_left_to_retention(self) -> None:
        closed = self.record(label="closed")
        self.recorder.disarm(STREAM)
        self.recorder.tick()
        lost = self.record(label="lost")
        empty = self.root / STREAM / str(uuid.uuid4())
        empty.mkdir()
        other = self.root / STREAM / "notes"
        other.mkdir()
        (self.root / "stray-file").write_text("x")
        now = self.clock().timestamp()
        old = now - recorder.RETENTION_DAYS * 86400 - 1
        for path in (closed, closed / "manifest.json", lost, lost / "manifest.json", empty, other):
            os.utime(path, (old, old))
        self.assertEqual(recorder.reap_orphans(self.root, old), 0)  # nothing is old enough yet
        self.assertEqual(recorder.reap_orphans(self.root, now), 2)
        self.assertEqual({item.name for item in (self.root / STREAM).iterdir()}, {closed.name, "notes"})

    def test_the_tick_reaps_at_most_every_ten_minutes(self) -> None:
        self.root.mkdir(parents=True)
        with patch.object(recorder, "reap_orphans") as reap:
            self.recorder.tick()
            self.recorder.tick()
            self.clock.advance(seconds=recorder.REAP_INTERVAL_SECONDS)
            self.recorder.tick()
        self.assertEqual(reap.call_count, 2)

    def test_a_reap_that_raises_is_counted(self) -> None:
        self.root.mkdir(parents=True)
        with patch.object(recorder, "reap_orphans", side_effect=OSError("disk fault")):
            self.recorder.tick()
        self.assertEqual(self.recorder.failures, 1)


class TwoPodTests(RecorderCase):
    """Both colours mount the same storage during a promotion."""

    def test_each_pod_writes_its_own_part_and_both_see_every_part(self) -> None:
        retiring = self.recorder
        new = self.make()
        old_part = self.record(label="show-1")
        new.arm(STREAM, "show-1", SECRET)
        new.tick()
        self.assertEqual(len(self.directories()), 2)
        new_part = next(item for item in self.directories() if item != old_part)
        self.segment(new_part, 1)
        self.segment(new_part, 2)
        new.tick()
        retiring.disarm(STREAM)  # the lease lapsed on the retiring pod
        retiring.tick()
        self.assertEqual({part.recording.id: part.recording.state for part in new.parts(STREAM)},
                         {old_part.name: "complete", new_part.name: "recording"})
        self.assertEqual({part.recording.label for part in retiring.parts(STREAM)}, {"show-1"})

    def test_retention_in_one_pod_leaves_the_part_the_other_has_open(self) -> None:
        other = self.make()
        with patch("capture_runtime.MAX_TOTAL_BYTES", 250), patch("capture_runtime.MAX_SESSION_BYTES", 250):
            open_part = self.record(segments=2)  # 300 bytes on disk, still open in this pod
            other.arm("another", "show-2", SECRET)
            other.tick()  # the other pod opens a part: retention runs over the whole store
            other.tick()
        self.assertTrue((open_part / "manifest.json").is_file())
        self.assertEqual(len(list((open_part / "artifacts").iterdir())), 3)
        self.assertEqual(other.state("another"), (wire.FAILED, recorder.DISK_FULL))
        self.assertEqual(self.recorder.state(STREAM), (wire.LIVE, ""))


class BackgroundTests(RecorderCase):
    background = True

    def test_probing_and_closing_run_off_the_tick(self) -> None:
        release = threading.Event()
        real = self.probe_bus

        def slow(source: str):
            release.wait(5)
            return real(source)

        self.recorder = self.make(probe_bus=slow)
        self.recorder.arm(STREAM, "show-1", SECRET)
        self.recorder.tick()
        self.recorder.tick()  # still probing: no second probe is started
        self.assertEqual((self.probed, self.commands), ([], []))
        release.set()
        for thread in list(self.recorder._threads):
            thread.join(5)
        self.assertEqual(self.probed, [BUS])
        self.recorder.tick()
        directory = self.directories()[0]
        self.segment(directory, 1)
        self.segment(directory, 2)
        self.recorder.tick()
        self.recorder.shutdown(5)
        self.assertEqual(json.loads((directory / "manifest.json").read_text())["state"], "complete")
        self.assertEqual(self.recorder._finalizing, set())


if __name__ == "__main__":
    unittest.main()
