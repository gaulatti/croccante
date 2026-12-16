#!/usr/bin/env python3
"""Integration: two programs run in one runtime, each with its own fake destination.

Name: *.int.py, so no workflow discovers it (test_*.py is the only unit pattern).
Run it by hand with:  python3 test/multi_program.int.py

Real HTTP reaches the control API, the publish callbacks are real requests,
and each destination is a real supervisor process. The supervisor is a small
shell script that reports the same states relay-dest.sh reports for a relay:
it is not ffmpeg, and no network leaves the machine. Each program's destination
is a fictional sink, so the two programs can be told apart by their state
files alone.
"""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import importlib.util
import io
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode

SERVER_PATH = Path(__file__).resolve().parents[1] / "control-server.py"
TOKEN = "fictional-control-token"
TOKENS = {"program-a": "fictional-publish-token-A", "program-b": "fictional-publish-token-B"}

def selection_for(name: str) -> dict:
    """Each program's own fictional destination: its own secret, its own host."""
    letter = name.rsplit("-", 1)[1]
    return {
        "version": "destinations-v1",
        "destinations": [{"id": f"sink-{letter}", "secretId": f"secret-sink-{letter}", "versionId": "version-sink"}],
    }


SECRETS = {
    **{f"croccante/programs/{name}/publish-token": {"AWSCURRENT": {"token": token}} for name, token in TOKENS.items()},
    **{
        f"secret-sink-{letter}": {
            "version-sink": {"scheme": "rtmp", "host": f"sink-{letter}.example", "application": "live",
                             "streamKey": f"fictional-key-{letter}"},
        }
        for letter in ("a", "b")
    },
}
# A supervisor that reports what relay-dest.sh reports: relaying while the
# program's publisher is admitted, filler while a publisher that was seen is
# gone, waiting before any publisher, idle when stopped. It exits on TERM.
SUPERVISOR = """#!/bin/sh
PROGRAM="$1"; IDX="$2"; DIR="$STATE_DIR/programs/$PROGRAM"
trap 'exit 0' TERM INT
while true; do
  if [ -f "$DIR/control/session.id" ] && [ "$(cat "$DIR/control/requested.state" 2>/dev/null)" = "started" ]; then
    if [ -f "$DIR/publisher" ]; then STATE=relaying
    elif [ -f "$DIR/publisher.seen" ]; then STATE=filler
    else STATE=waiting; fi
  else
    STATE=idle
  fi
  printf '%s\\n' "$STATE" > "$DIR/dest-$IDX.state.tmp" && mv -f "$DIR/dest-$IDX.state.tmp" "$DIR/dest-$IDX.state"
  sleep 0.1
done
"""
PROFILE = {
    "width": 160, "height": 90, "fps": 10, "videoBitrate": "200k",
    "audioRate": 44100, "audioChannels": 2, "audioBitrate": "64k", "gop": 10, "loopSeconds": 2,
}
FILLER_BYTES = b"fictional-filler"


def load_server(environment: dict[str, str]):
    with patch.dict(os.environ, environment, clear=False):
        spec = importlib.util.spec_from_file_location("control_server_integration", SERVER_PATH)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
    return module


class TwoProgramRuntime(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        root = Path(self.temporary.name)
        self.state_root = root / "state"
        self.state_root.mkdir()
        (root / "token").write_text(f"{TOKEN}\n", encoding="utf-8")
        (root / "secrets.json").write_text(json.dumps(SECRETS), encoding="utf-8")
        supervisor = root / "relay-dest.sh"
        supervisor.write_text(SUPERVISOR, encoding="utf-8")
        supervisor.chmod(0o700)
        environment = {
            "STATE_DIR": str(self.state_root),
            "CROCCANTE_STATE_DIR": str(root / "persistent-state"),
            "FILLER_STORE_DIR": str(root / "fillers"),
            "CONTROL_TOKEN_FILE": str(root / "token"),
            "CONTROL_BIND": "127.0.0.1",
            "CONTROL_PORT": "0",
            "RELAY_SUPERVISOR": str(supervisor),
            "DESTINATION_SECRET_PROVIDER": "file",
            "CROCCANTE_ENVIRONMENT": "test",
            "DESTINATION_FAKE_SECRETS_FILE": str(root / "secrets.json"),
        }
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ, environment, clear=False))
        stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
        self.cs = load_server(environment)
        self.server = self.cs.ThreadingHTTPServer(("127.0.0.1", 0), self.cs.Handler)
        self.port = self.server.server_port
        thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        self.addCleanup(self.shutdown, thread)

    def shutdown(self, thread: threading.Thread) -> None:
        self.server.shutdown()
        self.server.server_close()
        thread.join(timeout=5)
        for _name, program in self.cs.REGISTRY.items():
            program.destinations.deactivate()

    # -- HTTP helpers -------------------------------------------------------
    def call(self, method: str, path: str, body: object | None = None, headers: dict[str, str] | None = None,
             token: str | None = TOKEN) -> tuple[int, dict]:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        request_headers = dict(headers or {})
        if token is not None:
            request_headers["Authorization"] = f"Bearer {token}"
        data = json.dumps(body).encode() if body is not None else None
        try:
            connection.request(method, path, body=data, headers=request_headers)
            response = connection.getresponse()
            payload = response.read()
        finally:
            connection.close()
        return response.status, json.loads(payload) if payload.startswith(b"{") else {}

    def publish(self, name: str, token: str, application: str = "ingest") -> int:
        status, _ = self.raw_post("/internal/publish-auth", urlencode({"name": name, "app": application, "token": token}))
        return status

    def publish_done(self, name: str, application: str = "ingest") -> int:
        status, _ = self.raw_post("/internal/publish-done", urlencode({"name": name, "app": application}))
        return status

    def raw_post(self, path: str, form: str) -> tuple[int, dict]:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        try:
            connection.request("POST", path, body=form.encode(), headers={"Content-Type": "application/x-www-form-urlencoded"})
            response = connection.getresponse()
            return response.status, {}
        finally:
            connection.close()

    def start_program(self, name: str, sequence: int = 1, version: str = "v1") -> int:
        status, payload = self.call(
            "POST", f"/v1/programs/{name}/session/start",
            body=selection_for(name), headers={"Idempotency-Key": f"start-{name}-{sequence}", "X-Command-Sequence": str(sequence),
                                     "X-Filler-Version": version},
        )
        self.assertEqual(status, 200, payload)
        return status

    def stop_program(self, name: str, sequence: int) -> None:
        status, payload = self.call(
            "POST", f"/v1/programs/{name}/session/stop",
            headers={"Idempotency-Key": f"stop-{name}-{sequence}", "X-Command-Sequence": str(sequence)},
        )
        self.assertEqual(status, 200, payload)

    def program_state(self, name: str) -> dict:
        status, payload = self.call("GET", f"/v1/programs/{name}/session")
        self.assertEqual(status, 200, payload)
        return payload

    def create_program(self, name: str) -> None:
        status, payload = self.call(
            "PUT", f"/v1/programs/{name}/destinations/destinations-v1",
            body={"commandId": f"create-{name}", **selection_for(name)}, headers={"Idempotency-Key": f"create-{name}"},
        )
        self.assertEqual(status, 200, payload)

    def prepare_filler(self, name: str, version: str) -> None:
        """Make an immutable filler version ready for start, as a successful PUT would."""
        directory = self.cs.REGISTRY.get(name).filler.program_root / version
        directory.mkdir(parents=True)
        (directory / "filler.flv").write_bytes(FILLER_BYTES)
        (directory / "manifest.json").write_text(json.dumps({
            "version": version, "status": "ready", "ready": True, "sourceId": "source-a",
            "sourceSha256": "a" * 64, "artifactSha256": hashlib.sha256(FILLER_BYTES).hexdigest(),
            "profile": PROFILE, "preparedAt": "2026-10-28T00:00:00Z", "requestHash": "b" * 64,
        }), encoding="utf-8")

    def wait_for(self, predicate, description: str, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        self.fail(f"timed out waiting for {description}")

    def relaying(self, name: str) -> bool:
        return self.program_state(name)["destinations"][0]["mode"] == "relaying"

    def destination_mode(self, name: str) -> str:
        destinations = self.program_state(name)["destinations"]
        return destinations[0]["mode"] if destinations else "none"

    # -- the scenario ---------------------------------------------------------
    def test_two_programs_relay_independently_through_stop_publisher_loss_and_filler_switch(self) -> None:
        for name in ("program-a", "program-b"):
            self.create_program(name)
            self.prepare_filler(name, "v1")
        self.prepare_filler("program-a", "v2")
        self.start_program("program-a", sequence=1)
        self.start_program("program-b", sequence=1)

        # Each program's destination is its own: a publisher for A does not touch B.
        self.assertEqual(self.publish("program-a", TOKENS["program-a"]), 200)
        self.wait_for(lambda: self.relaying("program-a"), "program-a relaying")
        self.wait_for(lambda: self.destination_mode("program-b") == "waiting", "program-b waiting before its publisher")
        self.assertEqual(self.publish("program-b", TOKENS["program-b"]), 200)
        self.wait_for(lambda: self.relaying("program-b"), "program-b relaying")
        self.assertTrue(self.relaying("program-a"))

        b_session = self.program_state("program-b")["sessionId"]
        b_supervisor = self.cs.REGISTRY.get("program-b").destinations.processes[0].pid

        # 1. Losing the publisher of A leaves B relaying.
        self.assertEqual(self.publish_done("program-a"), 200)
        self.wait_for(lambda: self.destination_mode("program-a") == "filler", "program-a filling after publisher loss")
        self.assertTrue(self.relaying("program-b"))

        # 2. Stopping A leaves B relaying, with the same session and the same supervisor.
        self.stop_program("program-a", sequence=2)
        self.wait_for(lambda: self.program_state("program-a")["actualState"] == "stopped", "program-a stopped")
        self.assertTrue(self.relaying("program-b"))
        self.assertEqual(self.program_state("program-b")["sessionId"], b_session)
        self.assertEqual(self.cs.REGISTRY.get("program-b").destinations.processes[0].pid, b_supervisor)

        # 3. Filler-switching A (start again on filler v2) leaves B relaying.
        self.start_program("program-a", sequence=3, version="v2")
        self.assertEqual(self.program_state("program-a")["filler"]["version"], "v2")
        self.assertTrue(self.relaying("program-b"))

        # 4. Losing B's publisher and stopping A never mixes state into the other program.
        self.assertEqual(self.publish_done("program-b"), 200)
        self.wait_for(lambda: self.destination_mode("program-b") == "filler", "program-b filling")
        self.assertEqual(self.program_state("program-a")["requestedState"], "started")

    def test_publisher_tokens_are_per_program(self) -> None:
        self.create_program("program-a")
        self.create_program("program-b")
        self.assertEqual(self.publish("program-a", TOKENS["program-b"]), 403)
        self.assertEqual(self.publish("program-b", TOKENS["program-a"]), 403)
        self.assertEqual(self.publish("program-zz", TOKENS["program-a"]), 403)
        self.assertEqual(self.publish("program-a", TOKENS["program-a"]), 200)

    def test_program_seventeen_is_refused_with_409(self) -> None:
        for number in range(1, 17):
            self.cs.REGISTRY.create(f"runtime-{number:02d}")
        status, payload = self.call(
            "PUT", "/v1/programs/program-17/destinations/destinations-v1",
            body={"commandId": "create-17", **selection_for("program-17")}, headers={"Idempotency-Key": "create-17"},
        )
        self.assertEqual(status, 409, payload)


if __name__ == "__main__":
    unittest.main()
