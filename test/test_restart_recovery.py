#!/usr/bin/env python3
"""A restart leaves nothing behind (croccante#50-1). Unit tests with every dependency mocked.

Streams exist only as live condell orders: nothing is durable and nothing is re-adopted at start
(the #48-2 session record and its re-adoption are removed). The control server is loaded as a fresh
module for each "process". The Authorizer answers from the condell#1 PAT vectors, and the filler
store, the as-aired capture, the destination supervisors and the secret provider are fakes. The
single real collaborator in the disk test is DestinationRuntime, with only its process spawn stubbed,
so the test sees exactly what the runtime writes.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import condell_wire as wire
import destination_runtime
from condell_fakes import CONTROLLER, OPERATOR, PUBLISHING_CONTROLLER, FakeAuthorizer, FakeClock
from condell_wire import Order, Target
from destination_runtime import DestinationRuntime
from destination_store import DestinationError, parse_selection

SERVER_PATH = Path(__file__).resolve().parents[1] / "control-server.py"
REPOSITORY = Path(__file__).resolve().parents[1]
PROGRAM = "program-restart"
STREAM = "stream-restart"
URL_A = "rtmp://ingest.example/live/fictional-key-a"
URL_B = "rtmps://other.example:443/app/fictional-key-b"
SELECTION = {
    "version": "destinations-v1",
    "destinations": [
        {"id": "sink-a", "secretId": "secret-a", "versionId": "version-a"},
        {"id": "sink-b", "secretId": "secret-b", "versionId": "version-b"},
    ],
}
SECRETS = {
    "secret-a": {"version-a": {"scheme": "rtmp", "host": "ingest.example", "application": "live", "streamKey": "fictional-key-a"}},
    "secret-b": {"version-b": {"scheme": "rtmps", "host": "other.example", "port": 443, "application": "app", "streamKey": "fictional-key-b"}},
}
PROFILE = {
    "width": 160, "height": 90, "fps": 10, "videoBitrate": "200k",
    "audioRate": 44100, "audioChannels": 2, "audioBitrate": "64k", "gop": 10, "loopSeconds": 2,
}
_loads = 0


class FakeFillers:
    """Mocked FillerStore: readiness and manifests only, no files, no ffmpeg."""

    exact_profiles = False

    def __init__(self, prepared: tuple[str, ...] = ("v1",)) -> None:
        self.prepared = set(prepared)

    def ready_for_start(self, version: str) -> bool:
        return version in self.prepared

    def manifest(self, version: str) -> dict[str, object]:
        return {"profile": PROFILE}

    def public_state(self, version: str) -> dict[str, object]:
        return {"version": version, "status": "ready" if version in self.prepared else "unprepared", "ready": version in self.prepared}

    def version_dir(self, version: str) -> Path:
        return Path("/nonexistent") / version


class FakeCapture:
    """Mocked CaptureRuntime: records what a session would record."""

    def __init__(self) -> None:
        self.starts: list[dict[str, object]] = []
        self.stops = 0

    def guard(self, action) -> None:
        action()

    def start(self, **kwargs: object) -> None:
        self.starts.append(kwargs)

    def stop(self) -> None:
        self.stops += 1

    def wait(self, timeout: float = 30.0) -> None:
        return None

    def snapshot(self) -> dict[str, object]:
        return {}


class FakeProvider:
    """Mocked AWS Secrets Manager: returns pinned secret versions and records each request."""

    def __init__(self, missing: frozenset[tuple[str, str]] = frozenset()) -> None:
        self.missing = missing
        self.requests: list[tuple[str, str]] = []

    def get(self, secret_id: str, version_id: str) -> dict[str, object]:
        self.requests.append((secret_id, version_id))
        if (secret_id, version_id) in self.missing:
            raise DestinationError("secret_unavailable")
        return SECRETS[secret_id][version_id]


class FakeSupervisors:
    """Mocked DestinationRuntime: leaves the counters and live pids a healthy supervisor set would leave."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.active = None
        self.activations: list[list[str]] = []

    def activate(self, plan) -> None:
        self.activations.append([item.destination_id for item in plan.destinations])
        self.state_dir.mkdir(parents=True, exist_ok=True)
        for index, destination in enumerate(plan.destinations, start=1):
            (self.state_dir / f"dest-{index}.id").write_text(f"{destination.destination_id}\n")
            (self.state_dir / f"dest-{index}.state").write_text("waiting\n")
            (self.state_dir / f"dest-{index}.wrapper.pid").write_text(f"{os.getpid()}\n")
        (self.state_dir / "dest.count").write_text(f"{len(plan.destinations)}\n")
        self.active = plan

    def deactivate(self) -> None:
        self.active = None
        for path in self.state_dir.glob("dest-*"):
            path.unlink()
        (self.state_dir / "dest.count").write_text("0\n")


class FakeProcess:
    def __init__(self, args: list[str], env: dict[str, str] | None) -> None:
        self.args = args
        self.env = env
        self.pid = os.getpid()
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return self.returncode

    def terminate(self) -> None:
        self.returncode = 0

    def kill(self) -> None:
        self.returncode = -9

    def wait(self, timeout: float | None = None) -> int:
        return self.returncode or 0


def order(generation: int = 1, lease: int = 60) -> Order:
    """A distribute order with two targets whose keys travel in the order (url + key)."""
    return Order(stream_id=STREAM, role=wire.DISTRIBUTE, generation=generation, lease_seconds=lease,
                 spec="distribute", outputs=(
                     Target("sink-a", "rtmp://ingest.example/live", "fictional-key-a"),
                     Target("sink-b", "rtmps://other.example:443/app", "fictional-key-b"),
                 ))


class RestartRecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.persistent = self.root / "persistent-state"  # the volume: survives docker restart
        self.fillers = self.root / "fillers"
        self.addCleanup(self.temporary.cleanup)
        self.process_spawns: list[FakeProcess] = []
        self.output = io.StringIO()
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(contextlib.redirect_stdout(self.output))

    def boot(self, run: str, *, prepared: tuple[str, ...] = ("v1",), provider: FakeProvider | None = None,
             real_supervisors: bool = False, precreate: bool = False):
        """Load the control server as a new process. Only the persistent directory carries over."""
        global _loads
        _loads += 1
        state = self.root / run
        environment = {
            "STATE_DIR": str(state),
            "CROCCANTE_STATE_DIR": str(self.persistent),
            "FILLER_STORE_DIR": str(self.fillers),
            "CONTROL_BIND": "127.0.0.1",
            "CONTROL_PORT": "0",
        }
        with patch.dict(os.environ, environment, clear=False):
            spec = importlib.util.spec_from_file_location(f"control_server_boot_{_loads}", SERVER_PATH)
            module = importlib.util.module_from_spec(spec)
            assert spec.loader is not None
            spec.loader.exec_module(module)
        def factory(program_id: str, directory: Path):
            program = module.Program(program_id, directory)
            program.filler = FakeFillers(prepared)
            program.capture = FakeCapture()
            program.destinations = (
                DestinationRuntime(program_id, directory, "unused-supervisor") if real_supervisors
                else FakeSupervisors(directory)
            )
            return program

        module.REGISTRY._factory = factory
        module.DESTINATION_PROVIDER = provider or FakeProvider()
        module.ENGINE._authorizer = FakeAuthorizer()
        if precreate:
            module.REGISTRY.create(PROGRAM)
        return module

    def start(self, module, key: str = "start-1", sequence: int = 1):
        return module.apply_command(module.REGISTRY.get(PROGRAM), "start", key, sequence, "v1", parse_selection(SELECTION))

    def every_file_text(self, *roots: Path) -> dict[Path, str]:
        return {
            path: path.read_text(encoding="utf-8", errors="ignore")
            for root in roots for path in root.rglob("*") if path.is_file()
        }

    def fake_popen(self, args, env=None, **_kwargs):
        process = FakeProcess(list(args), dict(env) if env is not None else None)
        self.process_spawns.append(process)
        return process

    # -- #50-1 restart acceptance ------------------------------------------------------------

    def test_after_a_restart_list_is_empty_and_resending_the_order_restarts_outputs(self) -> None:
        before = self.boot("run-before")
        status, created = before.ENGINE.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(before.REGISTRY.get(STREAM).destinations.activations, [["sink-a", "sink-b"]])
        self.assertEqual([item.id for item in status.outputs], ["sink-a", "sink-b"])

        after = self.boot("run-after")  # docker restart: fresh runtime state, same persistent volume
        after.clean_leftovers()
        self.assertEqual(after.ENGINE.list(OPERATOR, True), [])
        self.assertEqual(len(after.REGISTRY), 0)

        status, created = after.ENGINE.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(status.holder_principal_id, "principal-controller")
        self.assertEqual(after.REGISTRY.get(STREAM).destinations.activations, [["sink-a", "sink-b"]])
        self.assertEqual(
            {item.id: item.state for item in after.ENGINE.get(CONTROLLER, STREAM).outputs},
            {"sink-a": wire.WAITING_FOR_SIGNAL, "sink-b": wire.WAITING_FOR_SIGNAL},
        )

    def test_main_cleans_leftovers_before_serving_and_reads_nothing(self) -> None:
        leftover = self.root / "run-after" / "programs" / "stale-stream"
        leftover.mkdir(parents=True)
        (leftover / "dest-1.state").write_text("live\n", encoding="utf-8")
        old_record = self.persistent / "programs" / PROGRAM / "session.json"
        old_record.parent.mkdir(parents=True)
        old_record.write_text(json.dumps({"requestedState": "started"}), encoding="utf-8")
        after = self.boot("run-after")
        observed: dict[str, object] = {}

        class RecordingServer:
            def __init__(self, address, handler) -> None:
                observed["bound"] = [name for name, _ in after.REGISTRY.items()]

            def serve_forever(self) -> None:
                observed["leftover"] = leftover.exists()
                observed["record"] = old_record.exists()
                observed["condell"] = calls

        calls: list[str] = []
        with patch.object(after, "ThreadingHTTPServer", RecordingServer), \
                patch.object(after, "run_capture", lambda: None), \
                patch.object(after, "serve_condell", lambda: calls.append("served")), \
                patch.object(after.signal, "signal"):
            after.main()
        self.assertEqual(observed, {"bound": [], "leftover": False, "record": False, "condell": ["served"]})
        self.assertEqual(after.ENGINE.list(OPERATOR, True), [])

    def test_clean_leftovers_keeps_the_streams_this_process_holds(self) -> None:
        module = self.boot("run-only", precreate=True)
        stale = module.REGISTRY.root / "stale-stream"
        stale.mkdir(parents=True)
        module.clean_leftovers()
        self.assertTrue(module.REGISTRY.get(PROGRAM).directory.exists())
        self.assertFalse(stale.exists())
        # A runtime whose programs directory does not exist yet has nothing to clean.
        fresh = self.boot("run-empty")
        fresh.clean_leftovers()
        self.assertFalse(fresh.REGISTRY.root.exists())

    def test_stopping_a_condell_stream_releases_its_slot_and_runtime_directory(self) -> None:
        module = self.boot("run-only")
        module.ENGINE.apply(CONTROLLER, order())
        program = module.REGISTRY.get(STREAM)
        status = module.ENGINE.stop(CONTROLLER, STREAM, 1)
        self.assertEqual(status.stream_id, STREAM)
        self.assertIsNone(module.REGISTRY.get(STREAM))
        self.assertFalse(program.directory.exists())
        self.assertEqual(module.ENGINE.list(OPERATOR, True), [])

    def test_lease_expiry_stops_the_supervisors_and_releases_the_slot(self) -> None:
        module = self.boot("run-only")
        clock = FakeClock()
        module.ENGINE._clock = clock
        module.ENGINE.apply(CONTROLLER, order(lease=30))
        clock.now += 31
        module.ENGINE.sweep()
        self.assertIsNone(module.REGISTRY.get(STREAM))
        self.assertEqual([item.state for item in module.ENGINE.list(OPERATOR, True)], [wire.EXPIRED])

    def test_a_legacy_start_writes_no_durable_record_and_no_url_reaches_disk(self) -> None:
        before = self.boot("run-before", real_supervisors=True, precreate=True)
        with patch.object(destination_runtime.subprocess, "Popen", self.fake_popen), \
                patch.object(destination_runtime, "time", types.SimpleNamespace(sleep=lambda _s: None, monotonic=time.monotonic)):
            self.assertEqual(self.start(before)[0], 200)
            after = self.boot("run-after", real_supervisors=True)
            after.clean_leftovers()
            self.assertEqual(len(after.REGISTRY), 0)

        self.assertEqual([process.env["CROCCANTE_DESTINATION_URL"] for process in self.process_spawns], [URL_A, URL_B])
        self.assertEqual([process.args[1:] for process in self.process_spawns], [[PROGRAM, "1"], [PROGRAM, "2"]])
        self.assertFalse((self.persistent / "programs").exists())
        runtime = self.every_file_text(self.root / "run-before")
        self.assertTrue(runtime, "the disk scan must cover files")
        for text in runtime.values():
            for secret in (URL_A, URL_B, "fictional-key-a", "fictional-key-b"):
                self.assertNotIn(secret, text)
        self.assertEqual(list(self.root.rglob("dest-*.url")), [])
        self.assertEqual(list(self.root.rglob("session.json")), [])

    # -- ProgramHost: the per-stream runtime behind the engine (croccante#50-1, #50-2, #50-5) --

    def test_an_order_applied_while_a_publisher_is_connected_hands_its_application_to_the_outputs(self) -> None:
        module = self.boot("run-only")
        self.assertTrue(module.ENGINE.publish(STREAM, PUBLISHING_CONTROLLER, "ingest"))
        _status, created = module.ENGINE.apply(CONTROLLER, order())
        self.assertTrue(created)
        program = module.REGISTRY.get(STREAM)
        self.assertTrue(program.condell)
        self.assertEqual(program.publisher_file.read_text(encoding="utf-8").strip(), "ingest")
        self.assertEqual(program.destinations.activations, [["sink-a", "sink-b"]])

    def test_admitting_a_publisher_to_a_condell_stream_marks_no_filler_gap(self) -> None:
        module = self.boot("run-only")
        module.ENGINE.apply(CONTROLLER, order())
        program = module.REGISTRY.get(STREAM)
        module.admit_publisher(STREAM, "ingest")
        self.assertEqual(program.publisher_file.read_text(encoding="utf-8").strip(), "ingest")
        self.assertFalse(program.publisher_seen_file.exists())

    def test_stopping_an_unknown_stream_or_a_legacy_program_keeps_the_legacy_runtime(self) -> None:
        module = self.boot("run-only", precreate=True)
        host = module.ProgramHost()
        host.stop("never-created")
        self.assertIsNone(module.REGISTRY.get("never-created"))
        legacy = module.REGISTRY.get(PROGRAM)
        host.stop(PROGRAM)
        # A /v1/programs program is not a condell stream: its slot and directory stay for the adapter.
        self.assertIs(module.REGISTRY.get(PROGRAM), legacy)
        self.assertTrue(legacy.directory.exists())
        self.assertEqual((legacy.control_dir / "requested.state").read_text(encoding="utf-8").strip(), "stopped")

    def test_dropping_a_publisher_asks_the_local_rtmp_control_without_a_key(self) -> None:
        module = self.boot("run-only")
        requested: list[tuple[str, float]] = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_exc) -> None:
                return None

            def read(self) -> bytes:
                requested.append(("read", 0))
                return b""

        def fake_urlopen(url: str, timeout: float):
            requested.append((url, timeout))
            return Response()

        with patch.object(module, "urlopen", fake_urlopen):
            module.ProgramHost().drop_publisher(STREAM, "ingest")
        self.assertEqual(requested, [
            (f"{module.RTMP_CONTROL_URL}?app=ingest&name={STREAM}", 2),
            ("read", 0),
        ])

    def test_legacy_state_maps_the_session_mode_and_whether_it_is_started(self) -> None:
        module = self.boot("run-only", precreate=True)
        host = module.ProgramHost()
        self.assertEqual(host.legacy_state("never-created"), (wire.ACCEPTED, False))
        self.assertEqual(host.legacy_state(PROGRAM), (wire.ACCEPTED, False))
        self.assertEqual(self.start(module)[0], 200)
        self.assertEqual(host.legacy_state(PROGRAM), (wire.WAITING_FOR_SIGNAL, True))

    def test_legacy_claim_refuses_a_stream_held_by_another_principal_and_a_full_runtime(self) -> None:
        module = self.boot("run-only")
        module.ENGINE.apply(CONTROLLER, order())
        self.assertEqual(module.legacy_claim(STREAM), (409, {"error": "stream is held by another principal"}))
        module.ENGINE.max_streams = 1
        self.assertEqual(module.legacy_claim("program-other"), (409, {"error": "program limit reached"}))
        module.ENGINE.max_streams = 2
        self.assertIsNone(module.legacy_claim("program-other"))
        self.assertEqual(
            {item.stream_id: item.holder_principal_id for item in module.ENGINE.list(OPERATOR, True)},
            {STREAM: "principal-controller", "program-other": "legacy-alana"},
        )

    def test_programs_routes_answer_409_for_a_stream_held_by_another_principal(self) -> None:
        module = self.boot("run-only")
        module.ENGINE.apply(CONTROLLER, order())
        handler = module.Handler.__new__(module.Handler)
        replies: list[tuple[int, dict]] = []
        handler.send_json = lambda status, payload: replies.append((status, payload))
        # GET/POST on an existing program, and the PUT that would create one, both refuse.
        self.assertIsNone(handler.known_program(STREAM))
        self.assertIsNone(handler.create_program(STREAM))
        self.assertEqual(replies, [(409, {"error": "stream is held by another principal"})] * 2)
        self.assertEqual(module.ENGINE.get(CONTROLLER, STREAM).holder_principal_id, "principal-controller")

    def test_serve_condell_keeps_the_server_and_logs_where_it_listens(self) -> None:
        module = self.boot("run-only")
        served: list[tuple[object, str]] = []
        server = object()

        def fake_serve(service, bind):
            served.append((service, bind))
            return server

        with patch.object(module.condell_runtime, "serve", fake_serve):
            module.serve_condell()
        self.assertIs(module.GRPC_SERVER, server)
        self.assertEqual(served[0][1], module.CONDELL_GRPC_BIND)
        self.assertIsInstance(served[0][0], module.condell_runtime.StreamControlService)
        self.assertIn(f"condell StreamControl listening on {module.CONDELL_GRPC_BIND} max_streams=", self.output.getvalue())

    # -- the supervisor receives its URL from its environment -------------------------------

    def test_relay_supervisor_reads_its_url_from_the_environment_not_from_a_file(self) -> None:
        script = (REPOSITORY / "relay-dest.sh").read_text(encoding="utf-8")
        self.assertIn('DST="${CROCCANTE_DESTINATION_URL:-}"', script)
        self.assertNotIn("dest-$IDX.url", script)
        self.assertNotIn("URL_FILE", script)
        self.assertEqual(subprocess.run(["sh", "-n", str(REPOSITORY / "relay-dest.sh")], check=False).returncode, 0)

    def test_entrypoint_creates_only_the_persistent_directory_and_keeps_the_runtime_wipe(self) -> None:
        script = (REPOSITORY / "entrypoint.sh").read_text(encoding="utf-8")
        self.assertIn('mkdir -p "${CROCCANTE_STATE_DIR:-/var/lib/croccante/state}"', script)
        self.assertIn('rm -rf "$STATE_DIR"', script)
        self.assertNotIn("rm -rf \"${CROCCANTE_STATE_DIR", script)


if __name__ == "__main__":
    unittest.main()
