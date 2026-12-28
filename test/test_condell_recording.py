#!/usr/bin/env python3
"""Recording on request through the condell engine and its gRPC surface (croccante#68).

The engine, the recorder, the capture runtime and the as-aired session are the real ones. The Authorizer
answers from the condell#1 PAT vectors, the supervisor host records calls in memory, the capture process and
both probes are fakes and the recordings live in a temporary directory: no ffmpeg, no socket.
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import condell_recorder as recorder_module
import condell_runtime as runtime
import condell_wire as wire
from condell_fakes import CONTROLLER, OBS, OPERATOR, OTHER, FakeAuthorizer, FakeClock, FakeHost
from condell_recorder import StreamRecorder
from condell_runtime import ControlError, StreamEngine
from condell_wire import Order, Target

STREAM = "stream-a"
VIDEO = {"codec": "h264", "width": 1920, "height": 1080, "frameRate": {"numerator": 30, "denominator": 1}}
AUDIO = {"codec": "aac", "sampleRateHz": 48000, "channels": 2}
SENTINEL_KEY = "sentinel-key-never-shown"
LABEL = (("recording.id", "show-1"),)


def order(generation: int = 1, *, labels: tuple = LABEL, stream_id: str = STREAM, **changes) -> Order:
    values = dict(stream_id=stream_id, role=wire.DISTRIBUTE, generation=generation, lease_seconds=60,
                  spec="distribute", outputs=(Target("sink", "rtmp://sink.example/live", SENTINEL_KEY),), labels=labels)
    values.update(changes)
    return Order(**values)


class FakeProcess:
    def __init__(self) -> None:
        self.alive = True

    def poll(self):
        return None if self.alive else 0

    def terminate(self) -> None:
        self.alive = False

    def wait(self, timeout: int) -> None:
        return None


class FakeRecorder:
    """A recorder that remembers what it was told, and can be made to raise."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.fault: Exception | None = None
        self.states: dict[str, tuple[int, str]] = {}

    def _call(self, *call) -> None:
        self.calls.append(call)
        if self.fault is not None:
            raise self.fault

    def arm(self, stream_id, label, principal) -> None:
        self._call("arm", stream_id, label, principal)

    def disarm(self, stream_id) -> None:
        self._call("disarm", stream_id)

    def state(self, stream_id):
        self._call("state", stream_id)
        return self.states.get(stream_id)

    def parts(self, stream_id):
        self._call("parts", stream_id)
        return []


class Aborted(Exception):
    pass


class FakeContext:
    def __init__(self, token: str = CONTROLLER) -> None:
        self.metadata = (("authorization", f"Bearer {token}"),) if token else ()
        self.trailers = ()
        self.aborted = None

    def invocation_metadata(self):
        return self.metadata

    def set_trailing_metadata(self, trailers) -> None:
        self.trailers = trailers

    def abort(self, code, message) -> None:
        self.aborted = (code, message)
        raise Aborted(message)


class RecordingCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "as-aired"
        self.now = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)
        self.commands: list[list[str]] = []
        self.processes: list[FakeProcess] = []
        self.recorder = StreamRecorder(
            self.root, probe_bus=lambda source: (VIDEO, AUDIO), start=self.launch, clock=lambda: self.now,
            probe=lambda path: {"durationMs": 6000, "video": VIDEO, "audio": AUDIO}, background=False,
        )
        self.authorizer = FakeAuthorizer()
        self.host = FakeHost()
        self.clock = FakeClock()
        self.audit: list[dict] = []
        self.engine = self.make_engine()

    def make_engine(self, **overrides) -> StreamEngine:
        values = dict(authorizer=self.authorizer, host=self.host, clock=self.clock, audit=self.audit.append,
                      resolve_key=lambda ref: "unused", max_streams=4, recorder=self.recorder)
        values.update(overrides)
        return StreamEngine(**values)

    def launch(self, command: list[str]) -> FakeProcess:
        self.commands.append(command)
        self.processes.append(FakeProcess())
        return self.processes[-1]

    def refused(self, code: str, reason: str = ""):
        case = self

        class Expect:
            def __enter__(self):
                return self

            def __exit__(self, kind, error, _trace):
                case.assertIs(kind, ControlError, f"expected {code} {reason}")
                case.assertEqual((error.code, error.reason), (code, reason))
                return True

        return Expect()

    def recording(self, status: wire.StreamStatus) -> wire.TargetStatus | None:
        return next((item for item in status.outputs if item.id == "recording"), None)

    def open_parts(self, stream_id: str = STREAM) -> list[Path]:
        directory = self.root / stream_id
        return sorted(item for item in directory.iterdir() if not (item / "report.txt").exists()) if directory.is_dir() else []

    def roll(self, segments: int = 2) -> None:
        """Let the open part of the stream register ``segments`` segments of 1000 bytes."""
        self.recorder.tick()
        [directory] = self.open_parts()
        for number in range(1, segments + 2):
            (directory / "artifacts" / f"segment-{number:06d}.ts").write_bytes(bytes([number]) * 1000)
            self.now += timedelta(seconds=6)
        self.recorder.tick()

    def recorded(self, token: str = CONTROLLER, segments: int = 2) -> wire.Recording:
        """One finished recording of ``segments`` + 1 segments, made and stopped by ``token``."""
        self.engine.apply(token, order())
        self.roll(segments)
        self.engine.stop(token, STREAM, 1)
        self.recorder.tick()
        return self.engine.list_recordings(token, STREAM)[0]


class LabelTest(RecordingCase):
    def test_the_label_arms_then_records_and_removing_it_finalizes_without_touching_an_output(self) -> None:
        status, created = self.engine.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(self.recording(status), wire.TargetStatus("recording", wire.ACCEPTED))
        self.assertEqual([item.id for item in status.outputs], ["sink", "recording"])
        self.roll()
        self.assertEqual(self.recording(self.engine.get(CONTROLLER, STREAM)), wire.TargetStatus("recording", wire.LIVE))
        self.assertEqual(self.commands[0][self.commands[0].index("-i") + 1], "rtmp://127.0.0.1:1935/bus/stream-a")
        status, created = self.engine.apply(CONTROLLER, order(2, labels=()))
        self.assertFalse(created)
        self.assertIsNone(self.recording(status))
        self.recorder.tick()
        [part] = self.engine.list_recordings(CONTROLLER, STREAM)
        self.assertEqual((part.state, part.label, part.byte_length), ("complete", "show-1", 3000))
        self.assertEqual(self.host.calls, [("start", STREAM, ("sink",), None)])

    def test_a_label_added_or_changed_on_a_running_stream_restarts_nothing(self) -> None:
        self.engine.apply(CONTROLLER, order(labels=()))
        self.recorder.tick()
        self.assertEqual(self.commands, [])
        self.engine.apply(CONTROLLER, order(2))
        self.roll()
        self.engine.apply(CONTROLLER, order(3, labels=(("recording.id", "show-2"),)))
        self.roll()
        self.assertEqual([(part.label, part.state) for part in self.engine.list_recordings(CONTROLLER, STREAM)],
                         [("show-2", "recording"), ("show-1", "complete")])
        self.assertEqual(self.host.calls, [("start", STREAM, ("sink",), None)])

    def test_a_renewal_and_a_new_generation_with_the_same_label_keep_the_recording(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.roll()
        for _ in range(3):
            self.clock.advance(20)
            self.engine.apply(CONTROLLER, order())
            self.recorder.tick()
        self.engine.apply(CONTROLLER, order(2, labels=LABEL + (("slate.title", "Fifth Bell"),)))
        self.recorder.tick()
        self.assertEqual(len(self.commands), 1)
        self.assertEqual(len(self.engine.list_recordings(CONTROLLER, STREAM)), 1)
        self.assertEqual(self.recording(self.engine.get(CONTROLLER, STREAM)).state, wire.LIVE)

    def test_stop_and_a_lapsed_lease_finalize_the_recording(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.roll()
        self.engine.stop(CONTROLLER, STREAM, 1)
        self.recorder.tick()
        self.assertEqual([part.state for part in self.engine.list_recordings(CONTROLLER, STREAM)], ["complete"])
        self.engine.apply(CONTROLLER, order())
        self.roll()
        self.clock.advance(61)
        self.engine.sweep()
        self.recorder.tick()
        self.assertEqual([part.state for part in self.engine.list_recordings(CONTROLLER, STREAM)], ["complete", "complete"])
        self.assertEqual(self.recording(self.engine.get(CONTROLLER, STREAM)), wire.TargetStatus("recording", wire.EXPIRED))

    def test_a_takeover_closes_the_part_and_records_for_the_new_holder(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.roll()
        self.engine.apply(OPERATOR, order())
        self.roll()
        self.assertEqual([part.state for part in self.engine.list_recordings(OPERATOR, STREAM)], ["recording"])
        self.engine.stop(OPERATOR, STREAM, 1)
        self.recorder.tick()
        self.assertEqual([part.state for part in self.engine.list_recordings(CONTROLLER, STREAM)], ["complete"])
        self.assertEqual(self.host.calls[0], ("start", STREAM, ("sink",), None))

    def test_nothing_private_reaches_a_manifest_a_status_or_the_audit(self) -> None:
        part = self.recorded()
        directory = self.root / STREAM / part.id
        text = (directory / "manifest.json").read_text() + (directory / "report.txt").read_text() + repr(self.audit) \
            + repr(self.engine.list_recordings(CONTROLLER, STREAM))
        for private in (SENTINEL_KEY, CONTROLLER, "rtmp://"):
            self.assertNotIn(private, text)
        self.assertNotIn("principal-controller", (directory / "manifest.json").read_text())


class StatusTest(RecordingCase):
    def test_no_label_no_entry(self) -> None:
        status, _created = self.engine.apply(CONTROLLER, order(labels=(("slate.title", "x"),)))
        self.assertEqual([item.id for item in status.outputs], ["sink"])
        self.assertEqual(self.recorder.parts(STREAM), [])

    def test_a_recorder_that_cannot_record_is_failed_with_a_closed_code(self) -> None:
        def refuse(command):
            raise OSError("no ffmpeg at rtmp://secret")

        self.recorder._start = refuse
        self.engine.apply(CONTROLLER, order())
        self.recorder.tick()
        self.recorder.tick()
        entry = self.recording(self.engine.get(CONTROLLER, STREAM))
        self.assertEqual(entry, wire.TargetStatus("recording", wire.FAILED, "recorder_unavailable"))
        self.assertIn(entry.last_error, recorder_module.ERROR_CODES)

    def test_a_service_without_a_recorder_says_so_in_the_status(self) -> None:
        engine = self.make_engine(recorder=None)
        status, _created = engine.apply(CONTROLLER, order())
        self.assertEqual(self.recording(status), wire.TargetStatus("recording", wire.FAILED, "recorder_unavailable"))
        engine.stop(CONTROLLER, STREAM, 1)

    def test_an_order_may_not_name_an_output_recording(self) -> None:
        outputs = (Target("sink", "rtmp://sink.example/live"), Target("recording", "rtmp://other.example/live"))
        for labels in ((), LABEL):
            with self.subTest(labels=labels), self.refused("INVALID_ARGUMENT"):
                self.engine.apply(CONTROLLER, order(outputs=outputs, labels=labels))
        self.assertEqual(self.host.calls, [])

    def test_a_label_value_outside_the_pattern_is_refused(self) -> None:
        for value in ("", "-show", "two words", "a/b", "x" * 65, "sh\u00f3w"):
            with self.subTest(value=value), self.refused("INVALID_ARGUMENT"):
                self.engine.apply(CONTROLLER, order(labels=(("recording.id", value),)))
        self.assertEqual(self.host.calls, [])
        for value in ("a", "Show_1.part-2", "x" * 64):
            with self.subTest(value=value):
                self.engine.apply(CONTROLLER, order(labels=(("recording.id", value),), stream_id=f"s-{len(value)}"))


class IsolationTest(RecordingCase):
    def setUp(self) -> None:
        super().setUp()
        self.fake = FakeRecorder()
        self.engine = self.make_engine(recorder=self.fake)

    def test_a_recorder_fault_never_reaches_apply_stop_or_the_outputs(self) -> None:
        self.fake.fault = RuntimeError("recorder fault with rtmp://secret/key")
        status, created = self.engine.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(status.outputs[0], wire.TargetStatus("sink", wire.ACCEPTED))
        self.assertEqual(self.recording(status), wire.TargetStatus("recording", wire.FAILED, "recorder_unavailable"))
        self.assertIn(STREAM, self.host.running)
        self.clock.advance(61)
        self.engine.sweep()
        self.engine.apply(CONTROLLER, order(2))
        self.engine.stop(CONTROLLER, STREAM, 2)
        faults = [entry for entry in self.audit if entry["action"] == "recording"]
        self.assertEqual({(entry["decision"], entry["reason"], entry["error"]) for entry in faults},
                         {("refused", "recorder_unavailable", "RuntimeError")})
        self.assertNotIn("secret", repr(self.audit))
        with self.refused("UNAVAILABLE", "recorder_unavailable"):
            self.engine.list_recordings(CONTROLLER, STREAM)
        with self.refused("UNAVAILABLE", "recorder_unavailable"):
            self.engine.read_recording(CONTROLLER, STREAM, "0" * 36, 0)

    def test_the_recorder_is_told_once_per_change_and_never_on_a_renewal(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.engine.apply(CONTROLLER, order())
        self.engine.apply(CONTROLLER, order(2, labels=()))
        self.engine.stop(CONTROLLER, STREAM, 2)
        told = [call for call in self.fake.calls if call[0] != "state"]
        self.assertEqual(told, [("arm", STREAM, "show-1", "principal-controller"), ("disarm", STREAM), ("disarm", STREAM)])
        self.assertEqual(self.host.calls, [("start", STREAM, ("sink",), None), ("stop", STREAM)])

    def test_the_recorders_state_is_the_status_entry(self) -> None:
        self.fake.states[STREAM] = (wire.FAILED, "disk_full")
        status, _created = self.engine.apply(CONTROLLER, order())
        self.assertEqual(self.recording(status), wire.TargetStatus("recording", wire.FAILED, "disk_full"))


class ListTest(RecordingCase):
    def test_list_returns_the_callers_parts_newest_first(self) -> None:
        first = self.recorded()
        second = self.recorded()
        listed = self.engine.list_recordings(CONTROLLER, STREAM)
        self.assertEqual([item.id for item in listed], [second.id, first.id])
        self.assertEqual((first.state, first.byte_length, first.duration_ms, first.label), ("complete", 3000, 18000, "show-1"))
        self.assertEqual(len(first.sha256), 64)
        self.assertLess(first.started_at, first.ended_at)
        self.assertEqual(self.engine.list_recordings(CONTROLLER, "never-recorded"), [])

    def test_another_principal_and_a_caller_without_apply_are_refused(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.roll()
        with self.refused("PERMISSION_DENIED"):  # held by the controller now
            self.engine.list_recordings(OTHER, STREAM)
        self.engine.stop(CONTROLLER, STREAM, 1)
        self.recorder.tick()
        with self.refused("PERMISSION_DENIED"):  # recorded while the controller held it
            self.engine.list_recordings(OTHER, STREAM)
        with self.refused("PERMISSION_DENIED"):
            self.engine.list_recordings(OBS, STREAM)
        with self.refused("UNAUTHENTICATED"):
            self.engine.list_recordings("", STREAM)
        refusals = [entry for entry in self.audit if entry["action"] == "list-recordings"]
        self.assertEqual([(entry["decision"], entry["principal_id"]) for entry in refusals],
                         [("refused", "principal-other"), ("refused", "principal-other"), ("refused", "principal-obs"), ("refused", "")])

    def test_a_stream_id_outside_the_pattern_never_reaches_the_disk(self) -> None:
        for stream_id in ("", "../other", "a/b", ".."):
            with self.subTest(stream_id=stream_id), self.refused("INVALID_ARGUMENT"):
                self.engine.list_recordings(CONTROLLER, stream_id)

    def test_a_service_without_a_recorder_is_unimplemented(self) -> None:
        engine = self.make_engine(recorder=None)
        with self.refused("UNIMPLEMENTED"):
            engine.list_recordings(CONTROLLER, STREAM)
        with self.refused("UNIMPLEMENTED"):
            engine.read_recording(CONTROLLER, STREAM, "x", 0)


class ReadTest(RecordingCase):
    def read(self, part_id: str, offset: int = 0, token: str = CONTROLLER) -> list[tuple[bytes, int]]:
        return list(self.engine.read_recording(token, STREAM, part_id, offset))

    def test_the_final_artifact_is_read_in_chunks_from_the_offset(self) -> None:
        part = self.recorded()
        whole = (self.root / STREAM / part.id / "artifacts" / "final.ts").read_bytes()
        self.assertEqual(self.read(part.id), [(whole, 0)])
        with patch.object(runtime, "RECORDING_CHUNK_BYTES", 1024):
            chunks = self.read(part.id)
            self.assertEqual([(len(data), offset) for data, offset in chunks], [(1024, 0), (1024, 1024), (952, 2048)])
            self.assertEqual(b"".join(data for data, _offset in chunks), whole)
            self.assertEqual(self.read(part.id, 2500), [(whole[2500:], 2500)])
            self.assertEqual(self.read(part.id, 3000), [])
        self.assertEqual(runtime.RECORDING_CHUNK_BYTES, 1024 * 1024)
        started = [entry for entry in self.audit if entry["action"] == "read-recording"]
        self.assertEqual({(entry["decision"], entry["principal_id"]) for entry in started}, {("accepted", "principal-controller")})

    def test_not_found_until_the_part_has_a_final_artifact(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.roll()
        [part] = self.engine.list_recordings(CONTROLLER, STREAM)
        self.assertEqual(part.state, "recording")
        with self.refused("NOT_FOUND"):
            self.read(part.id)
        self.engine.stop(CONTROLLER, STREAM, 1)
        self.recorder.tick()
        self.assertEqual(len(self.read(part.id)), 1)

    def test_an_unknown_or_malformed_recording_id_is_not_found(self) -> None:
        self.recorded()
        for recording_id in ("", "../x", "show-1", "00000000-0000-4000-8000-000000000000"):
            with self.subTest(recording_id=recording_id), self.refused("NOT_FOUND"):
                self.read(recording_id)

    def test_an_offset_outside_the_recording_is_invalid(self) -> None:
        part = self.recorded()
        for offset in (-1, 3001):
            with self.subTest(offset=offset), self.refused("INVALID_ARGUMENT"):
                self.read(part.id, offset)

    def test_another_principal_and_a_caller_without_apply_are_refused(self) -> None:
        part = self.recorded()
        with self.refused("PERMISSION_DENIED"):
            self.read(part.id, token=OTHER)
        with self.refused("PERMISSION_DENIED"):
            self.read(part.id, token=OBS)
        # A principal that recorded the same stream later still cannot read the first one's part.
        self.engine.apply(OTHER, order())
        self.roll()
        self.engine.stop(OTHER, STREAM, 1)
        self.recorder.tick()
        with self.refused("PERMISSION_DENIED"):
            self.read(part.id, token=OTHER)
        [own] = self.engine.list_recordings(OTHER, STREAM)
        self.assertEqual(len(self.read(own.id, token=OTHER)), 1)
        self.assertEqual([item.id for item in self.engine.list_recordings(CONTROLLER, STREAM)], [part.id])

    def test_a_file_that_went_away_is_not_found(self) -> None:
        part = self.recorded()
        stream = self.engine.read_recording(CONTROLLER, STREAM, part.id, 0)
        (self.root / STREAM / part.id / "artifacts" / "final.ts").unlink()  # retention ran in between
        with self.refused("NOT_FOUND"):
            list(stream)
        context = FakeContext()
        with self.assertRaises(Aborted):
            list(runtime.StreamControlService(self.engine).read_recording(
                wire.encode_read_recording_request(STREAM, part.id), context))
        self.assertEqual(context.aborted[0], "NOT_FOUND")


class ServiceTest(RecordingCase):
    def setUp(self) -> None:
        super().setUp()
        self.service = runtime.StreamControlService(self.engine)

    def test_list_recordings_is_a_unary_method_and_read_recording_a_streaming_one(self) -> None:
        part = self.recorded()
        self.assertEqual(set(self.service.method_handlers()), {"Capabilities", "Apply", "Get", "List", "Stop", "ListRecordings"})
        self.assertEqual(set(self.service.stream_handlers()), {"ReadRecording"})
        response = self.service.method_handlers()["ListRecordings"](wire.encode_list_recordings_request(STREAM), FakeContext())
        self.assertEqual(wire.decode_list_recordings_response(response), (part,))
        with patch.object(runtime, "RECORDING_CHUNK_BYTES", 2000):
            stream = self.service.stream_handlers()["ReadRecording"](
                wire.encode_read_recording_request(STREAM, part.id, 500), FakeContext())
            chunks = [wire.decode_read_recording_chunk(item) for item in stream]
        self.assertEqual([(len(data), offset) for data, offset in chunks], [(2000, 500), (500, 2500)])

    def test_refusals_abort_the_stream_with_the_code(self) -> None:
        part = self.recorded()
        cases = (
            (wire.encode_read_recording_request(STREAM, part.id), FakeContext(OTHER), "PERMISSION_DENIED"),
            (wire.encode_read_recording_request(STREAM, "missing"), FakeContext(), "NOT_FOUND"),
            (b"\x80", FakeContext(), "INVALID_ARGUMENT"),
            (wire.encode_read_recording_request(STREAM, part.id), FakeContext(""), "UNAUTHENTICATED"),
        )
        for request, context, code in cases:
            with self.subTest(code=code):
                with self.assertRaises(Aborted):
                    list(self.service.read_recording(request, context))
                self.assertEqual(context.aborted[0], code)
                self.assertEqual(context.trailers[0][0], "grpc-status-details-bin")
        context = FakeContext(OTHER)
        with self.assertRaises(Aborted):
            self.service.list_recordings(wire.encode_list_recordings_request(STREAM), context)
        self.assertEqual(context.aborted[0], "PERMISSION_DENIED")

    def test_downloads_at_once_are_bounded_and_a_finished_one_frees_its_place(self) -> None:
        part = self.recorded()
        request = wire.encode_read_recording_request(STREAM, part.id)
        with patch.object(runtime, "RECORDING_CHUNK_BYTES", 1000):
            running = [self.service.read_recording(request, FakeContext()) for _ in range(runtime.MAX_CONCURRENT_READS)]
            for stream in running:
                next(stream)
            context = FakeContext()
            with self.assertRaises(Aborted):
                list(self.service.read_recording(request, context))
            self.assertEqual(context.aborted, ("RESOURCE_EXHAUSTED", "too many downloads at once"))
            running[0].close()  # the caller went away mid-download
            self.assertEqual(len(list(running[1])), 2)
            self.assertEqual(len(list(self.service.read_recording(request, FakeContext()))), 3)
            self.assertEqual(len(list(self.service.read_recording(request, FakeContext()))), 3)


class WireTest(unittest.TestCase):
    def test_the_recording_messages_use_the_pinned_field_numbers(self) -> None:
        self.assertEqual(wire.encode_list_recordings_request("s"), b"\x0a\x01s")
        self.assertEqual(wire.decode_list_recordings_request(b"\x0a\x01s"), "s")
        self.assertEqual(wire.encode_read_recording_request("s", "r", 5), b"\x0a\x01s\x12\x01r\x18\x05")
        self.assertEqual(wire.decode_read_recording_request(b"\x0a\x01s\x12\x01r\x18\x05"), ("s", "r", 5))
        self.assertEqual(wire.decode_read_recording_request(wire.encode_read_recording_request("s", "r")), ("s", "r", 0))
        self.assertEqual(wire.encode_read_recording_chunk(b"ab", 7), b"\x0a\x02ab\x10\x07")
        self.assertEqual(wire.decode_read_recording_chunk(b"\x0a\x02ab\x10\x07"), (b"ab", 7))
        self.assertEqual(wire.decode_read_recording_chunk(wire.encode_read_recording_chunk(b"", 0)), (b"", 0))
        recording = wire.Recording("i", "complete", "a", "b", 3, 4, "h", "l")
        self.assertEqual(
            wire.encode_recording(recording),
            b"\x0a\x01i\x12\x08complete\x1a\x01a\x22\x01b\x28\x03\x30\x04\x3a\x01h\x42\x01l",
        )
        both = (recording, wire.Recording("j", "recording"))
        self.assertEqual(wire.decode_list_recordings_response(wire.encode_list_recordings_response(both)), both)
        self.assertEqual(wire.decode_list_recordings_response(b""), ())

    def test_a_large_offset_and_length_survive_the_round_trip(self) -> None:
        big = 50 * 1024**3
        self.assertEqual(wire.decode_read_recording_request(wire.encode_read_recording_request("s", "r", big)), ("s", "r", big))
        recording = wire.Recording("i", "complete", byte_length=big, duration_ms=big)
        self.assertEqual(wire.decode_list_recordings_response(wire.encode_list_recordings_response([recording])), (recording,))


class ContractNamesTest(unittest.TestCase):
    def test_the_names_both_sides_code_against(self) -> None:
        self.assertEqual((runtime.RECORDING_LABEL, runtime.RECORDING_TARGET), ("recording.id", "recording"))
        self.assertEqual(runtime.RECORDING_CHUNK_BYTES, 1024 * 1024)
        self.assertEqual(runtime.STATUS_CODES["UNIMPLEMENTED"], 12)


if __name__ == "__main__":
    unittest.main()
