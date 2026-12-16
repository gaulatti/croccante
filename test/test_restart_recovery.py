#!/usr/bin/env python3
"""Restart recovery of a started session (croccante#48-2). Unit tests with every dependency mocked.

The control server is loaded as a fresh module for each "process": the durable record lives in a
persistent directory that survives a restart, the runtime state directory does not. The filler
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

import destination_runtime
from destination_runtime import DestinationRuntime
from destination_store import DestinationError, parse_selection

SERVER_PATH = Path(__file__).resolve().parents[1] / "control-server.py"
REPOSITORY = Path(__file__).resolve().parents[1]
PROGRAM = "program-restart"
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


class RestartRecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.persistent = self.root / "persistent-state"  # the volume: survives docker restart
        self.fillers = self.root / "fillers"
        self.addCleanup(self.temporary.cleanup)
        self.process_spawns: list[FakeProcess] = []
        self.real_supervisors = False

    def boot(self, run: str, *, prepared: tuple[str, ...] = ("v1",), provider: FakeProvider | None = None,
             real_supervisors: bool = False, precreate: bool = True):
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
        if precreate:
            module.REGISTRY.create(PROGRAM)
        return module

    def start(self, module, key: str = "start-1", sequence: int = 1):
        return module.apply_command(module.REGISTRY.get(PROGRAM), "start", key, sequence, "v1", parse_selection(SELECTION))

    @property
    def record_path(self) -> Path:
        return self.persistent / "programs" / PROGRAM / "session.json"

    def session_record(self) -> dict[str, object]:
        return json.loads((self.record_path).read_text(encoding="utf-8"))

    def every_file_text(self, *roots: Path) -> dict[Path, str]:
        return {
            path: path.read_text(encoding="utf-8", errors="ignore")
            for root in roots for path in root.rglob("*") if path.is_file()
        }

    # -- #48-2 restart acceptance ------------------------------------------------------------

    def test_started_program_with_a_filler_and_two_destinations_comes_back_started_after_restart(self) -> None:
        before = self.boot("run-before")
        status, payload = self.start(before)
        self.assertEqual(status, 200, payload)
        self.assertEqual(payload["requestedState"], "started")
        session_id = payload["sessionId"]

        after = self.boot("run-after")  # docker restart: fresh runtime state, same persistent volume
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], "stopped")
        after.readopt_session()

        state = after.current_state(after.REGISTRY.get(PROGRAM))
        self.assertEqual(state["requestedState"], "started")
        self.assertEqual(state["actualState"], "started", state)
        self.assertEqual(state["mode"], "waiting-for-publisher")
        self.assertEqual(state["sessionId"], session_id)
        self.assertEqual(state["filler"]["version"], "v1")
        self.assertEqual(state["destinationConfiguration"]["count"], 2)
        self.assertEqual([item["id"] for item in state["destinations"]], ["sink-a", "sink-b"])
        self.assertEqual(after.REGISTRY.get(PROGRAM).destinations.activations, [["sink-a", "sink-b"]])
        self.assertEqual(len(after.REGISTRY.get(PROGRAM).capture.starts), 1)

    def test_restart_resolves_each_pinned_secret_version_again(self) -> None:
        self.start(self.boot("run-before"))
        provider = FakeProvider()
        after = self.boot("run-after", provider=provider)
        after.readopt_session()
        self.assertEqual(provider.requests, [("secret-a", "version-a"), ("secret-b", "version-b")])

    def test_no_resolved_url_is_written_to_disk_and_the_restart_still_relays_both_destinations(self) -> None:
        before = self.boot("run-before", real_supervisors=True)
        with patch.object(destination_runtime.subprocess, "Popen", self.fake_popen), \
                patch.object(destination_runtime, "time", types.SimpleNamespace(sleep=lambda _s: None, monotonic=time.monotonic)):
            self.assertEqual(self.start(before)[0], 200)
            after = self.boot("run-after", real_supervisors=True)
            after.readopt_session()
            self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["actualState"], "started")

        self.assertEqual([process.env["CROCCANTE_DESTINATION_URL"] for process in self.process_spawns], [URL_A, URL_B, URL_A, URL_B])
        self.assertEqual([process.args[1:] for process in self.process_spawns], [[PROGRAM, "1"], [PROGRAM, "2"], [PROGRAM, "1"], [PROGRAM, "2"]])
        volume = self.every_file_text(self.persistent)
        runtime = self.every_file_text(self.root / "run-before", self.root / "run-after")
        self.assertIn(self.record_path, volume)
        self.assertTrue(volume and runtime, "the disk scan must cover files")
        for text in [*volume.values(), *runtime.values()]:
            for secret in (URL_A, URL_B, "fictional-key-a", "fictional-key-b"):
                self.assertNotIn(secret, text)
                self.assertEqual(list(self.persistent.rglob("dest-*.url")), [])
        self.assertEqual(list((self.root / "run-after").rglob("dest-*.url")), [])

    def fake_popen(self, args, env=None, **_kwargs):
        process = FakeProcess(list(args), dict(env) if env is not None else None)
        self.process_spawns.append(process)
        return process

    # -- re-adoption outcomes -----------------------------------------------------------------

    def test_main_re_adopts_before_the_lifecycle_api_starts_serving(self) -> None:
        self.start(self.boot("run-before"))
        after = self.boot("run-after")
        observed: dict[str, object] = {}

        class RecordingServer:
            def __init__(self, address, handler) -> None:
                observed["bound"] = after.requested_state(after.REGISTRY.get(PROGRAM))

            def serve_forever(self) -> None:
                observed["serving"] = after.requested_state(after.REGISTRY.get(PROGRAM))
                observed["active"] = after.REGISTRY.get(PROGRAM).destinations.active is not None

        with patch.object(after, "ThreadingHTTPServer", RecordingServer), \
                patch.object(after, "run_capture", lambda: None), \
                patch.object(after.signal, "signal"):
            after.main()
        self.assertEqual(observed, {"bound": "started", "serving": "started", "active": True})

    def test_failed_resolution_keeps_the_session_started_and_reports_it_failed(self) -> None:
        self.start(self.boot("run-before"))
        provider = FakeProvider(missing=frozenset({("secret-b", "version-b")}))
        after = self.boot("run-after", provider=provider)
        after.readopt_session()
        state = after.current_state(after.REGISTRY.get(PROGRAM))
        self.assertEqual(state["requestedState"], "started")
        self.assertEqual((state["actualState"], state["mode"]), ("failed", "failed"))
        self.assertIsNone(after.REGISTRY.get(PROGRAM).destinations.active)
        self.assertEqual(after.REGISTRY.get(PROGRAM).capture.starts, [])
        self.assertEqual(after.REGISTRY.get(PROGRAM).destinations.activations, [])

    def test_missing_filler_keeps_the_session_started_and_resolves_nothing(self) -> None:
        self.start(self.boot("run-before"))
        provider = FakeProvider()
        after = self.boot("run-after", prepared=(), provider=provider)
        after.readopt_session()
        state = after.current_state(after.REGISTRY.get(PROGRAM))
        self.assertEqual((state["requestedState"], state["actualState"]), ("started", "failed"))
        self.assertEqual(provider.requests, [])

    def test_a_stopped_session_is_not_re_adopted(self) -> None:
        before = self.boot("run-before")
        self.start(before)
        status, payload = before.apply_command(before.REGISTRY.get(PROGRAM), "stop", "stop-1", 2, None, None)
        self.assertEqual((status, payload["commandResult"]["result"]), (200, "stopped"))
        self.assertEqual(self.session_record()["requestedState"], "stopped")

        provider = FakeProvider()
        after = self.boot("run-after", provider=provider)
        after.readopt_session()
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], "stopped")
        self.assertEqual(provider.requests, [])
        self.assertEqual(after.REGISTRY.get(PROGRAM).destinations.activations, [])

    def test_every_recorded_program_is_re_adopted_and_none_touches_another(self) -> None:
        before = self.boot("run-before")
        second = before.REGISTRY.create("program-two")
        self.assertEqual(self.start(before)[0], 200)
        status, _payload = before.apply_command(second, "start", "start-2", 1, "v1", parse_selection(SELECTION))
        self.assertEqual(status, 200)
        before.apply_command(before.REGISTRY.get(PROGRAM), "stop", "stop-1", 2, None, None)

        after = self.boot("run-after", precreate=False)
        after.readopt_session()
        self.assertEqual([name for name, _ in after.REGISTRY.items()], [PROGRAM, "program-two"])
        self.assertEqual(after.requested_state(after.REGISTRY.get(PROGRAM)), "stopped")
        self.assertEqual(after.requested_state(after.REGISTRY.get("program-two")), "started")
        self.assertEqual(after.REGISTRY.get(PROGRAM).destinations.activations, [])
        self.assertEqual(len(after.REGISTRY.get("program-two").destinations.activations), 1)

    def test_no_record_means_nothing_is_re_adopted(self) -> None:
        after = self.boot("run-only")
        after.readopt_session()
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], "stopped")
        self.assertFalse((self.record_path).exists())

    def test_a_record_whose_selection_hash_no_longer_matches_is_not_resolved(self) -> None:
        self.start(self.boot("run-before"))
        record = self.session_record()
        record["destinationSelectionHash"] = "0" * 64
        (self.record_path).write_text(json.dumps(record), encoding="utf-8")
        provider = FakeProvider()
        after = self.boot("run-after", provider=provider)
        after.readopt_session()
        self.assertEqual((after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], after.current_state(after.REGISTRY.get(PROGRAM))["actualState"]), ("started", "failed"))
        self.assertEqual(provider.requests, [])

    def test_a_record_without_identity_fields_is_re_adopted_as_failed_and_writes_no_identity(self) -> None:
        self.start(self.boot("run-before"))
        record = self.session_record()
        for field in ("sessionId", "startedAt", "fillerVersion"):
            record.pop(field)
        (self.record_path).write_text(json.dumps(record), encoding="utf-8")
        after = self.boot("run-after")
        after.readopt_session()
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["actualState"], "failed")
        self.assertFalse((after.REGISTRY.get(PROGRAM).control_dir / "session.id").exists())
        self.assertFalse((after.REGISTRY.get(PROGRAM).control_dir / "started.at").exists())
        self.assertFalse((after.REGISTRY.get(PROGRAM).control_dir / "active-filler.version").exists())

    def test_an_empty_record_is_ignored_like_a_missing_one(self) -> None:
        self.start(self.boot("run-before"))
        (self.record_path).write_text("", encoding="utf-8")
        after = self.boot("run-after")
        after.readopt_session()
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], "stopped")

    def test_directories_that_are_not_programs_or_exceed_the_maximum_are_not_re_adopted(self) -> None:
        (self.persistent / "programs" / "..not-a-program").mkdir(parents=True)
        (self.persistent / "programs" / PROGRAM).mkdir()
        (self.persistent / "programs" / "program-two").mkdir()
        after = self.boot("run-after", precreate=False)
        after.REGISTRY.maximum = 1
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            after.readopt_session()
        self.assertEqual([name for name, _ in after.REGISTRY.items()], [PROGRAM])
        self.assertIn("program limit reached", output.getvalue())

    def test_an_unreadable_record_is_reported_and_nothing_is_re_adopted(self) -> None:
        self.start(self.boot("run-before"))
        (self.record_path).write_text("{not json", encoding="utf-8")
        provider = FakeProvider()
        after = self.boot("run-after", provider=provider)
        after.readopt_session()
        self.assertEqual(after.current_state(after.REGISTRY.get(PROGRAM))["requestedState"], "stopped")
        self.assertEqual(provider.requests, [])

    def test_a_start_whose_record_and_rollback_writes_both_fail_still_refuses_cleanly(self) -> None:
        before = self.boot("run-before")
        with patch.object(before, "persist_session", side_effect=OSError("disk full")):
            status, payload = self.start(before)
        self.assertEqual((status, payload["error"]), (503, "runtime_activation_failed"))
        self.assertEqual(before.requested_state(before.REGISTRY.get(PROGRAM)), "stopped")
        self.assertEqual(before.REGISTRY.get(PROGRAM).destinations.active, None)

    # -- the durable record ---------------------------------------------------------------------

    def test_the_record_holds_references_and_never_a_url(self) -> None:
        before = self.boot("run-before")
        self.start(before)
        record = self.session_record()
        self.assertEqual(record["requestedState"], "started")
        self.assertEqual(record["fillerVersion"], "v1")
        self.assertEqual(record["destinationVersion"], "destinations-v1")
        self.assertEqual(record["destinations"], SELECTION["destinations"])
        self.assertEqual(oct((self.record_path).stat().st_mode & 0o777), "0o600")
        text = (self.record_path).read_text(encoding="utf-8")
        for secret in (URL_A, URL_B, "fictional-key-a", "fictional-key-b", "rtmp://", "rtmps://"):
            self.assertNotIn(secret, text)

        status, _payload = before.apply_command(before.REGISTRY.get(PROGRAM), "stop", "stop-1", 2, None, None)
        self.assertEqual(status, 200)
        stopped = self.session_record()
        self.assertEqual(stopped["requestedState"], "stopped")
        self.assertIsNotNone(stopped["stoppedAt"])
        self.assertEqual(stopped["destinations"], [])

    def test_a_failed_record_write_refuses_to_stop_and_leaves_the_session_running(self) -> None:
        before = self.boot("run-before")
        self.start(before)
        with patch.object(before, "persist_session", side_effect=OSError("disk full")):
            status, payload = before.apply_command(before.REGISTRY.get(PROGRAM), "stop", "stop-1", 2, None, None)
        self.assertEqual(status, 503)
        self.assertEqual(payload["error"], "runtime_state_unwritable")
        self.assertEqual(before.requested_state(before.REGISTRY.get(PROGRAM)), "started")
        self.assertEqual(self.session_record()["requestedState"], "started")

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
