#!/usr/bin/env python3
"""Two-container blue/green end-to-end: cutover under publishing, and rollback.

Integration test (croccante#49-2). It needs Docker, a built croccante image, the
front image (front/) and the sink image (test/sink/), and a filler version that
is already prepared. It is deliberately NOT named test_*.py and lives outside
the unit discovery path, so no workflow invokes it (docs/ci-cd-standard.md).

    CROCCANTE_IMAGE=croccante:dev FRONT_IMAGE=croccante-front:dev \
    SINK_IMAGE=croccante-sink:dev FILLER_VERSION=<prepared> \
    python3 test/integration/bluegreen_cutover.int.spec.py

What it proves:
  * a renderer (host ffmpeg, test pattern) publishes through the front and the
    sink receives bytes before the cutover;
  * `bluegreen.sh deploy` moves the relay from the active colour to the idle one
    while publishing; the sink keeps receiving bytes, the gap measured during
    the deploy is under 5 s, and the old colour ends stopped;
  * a deploy whose import fails at step 3 leaves the active colour relaying and
    removes the idle colour.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "bluegreen.sh"
RUN_ID = str(os.getpid())
NETWORK = f"croccante-bg-e2e-{RUN_ID}"
FRONT = f"croccante-bg-e2e-front-{RUN_ID}"
SINK = "sink-a"  # the destination host named in the selection
MAX_GAP_SECONDS = 5.0


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def running(name: str) -> bool:
    result = docker("inspect", "-f", "{{.State.Running}}", name, check=False)
    return result.returncode == 0 and result.stdout.strip() == "true"


def sink_bytes() -> int:
    out = docker("exec", SINK, "sh", "-c", "cat /rec/*.flv 2>/dev/null | wc -c", check=False).stdout.strip()
    return int(out or 0)


class Renderer(threading.Thread):
    """Publishes a test pattern to the front and reconnects on drop, as a renderer must."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.stopping = threading.Event()

    def run(self) -> None:
        while not self.stopping.is_set():
            process = subprocess.Popen(
                ["ffmpeg", "-loglevel", "error", "-re", "-f", "lavfi", "-i", "testsrc=size=640x360:rate=25",
                 "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-pix_fmt", "yuv420p",
                 "-f", "flv", "rtmp://127.0.0.1:1935/live/program"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            while process.poll() is None and not self.stopping.is_set():
                time.sleep(0.2)
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
            time.sleep(0.5)  # reconnect backoff of 1 s or less, per the front contract


def longest_flat_interval(samples: list[tuple[float, int]]) -> float:
    """Longest span between two samples during which the sink received no new bytes."""
    longest = 0.0
    flat_since: float | None = None
    last_bytes: int | None = None
    for stamp, received in samples:
        if last_bytes is None or received > last_bytes:
            if flat_since is not None:
                longest = max(longest, stamp - flat_since)
            flat_since = stamp
            last_bytes = received
    if flat_since is not None and samples:
        longest = max(longest, samples[-1][0] - flat_since)
    return longest


class BlueGreenCutoverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        required = ["CROCCANTE_IMAGE", "FRONT_IMAGE", "SINK_IMAGE", "FILLER_VERSION"]
        missing = [name for name in required if not os.environ.get(name)]
        if missing:
            raise unittest.SkipTest("integration inputs not set: " + ", ".join(missing))
        cls.tmp = Path(tempfile.mkdtemp(prefix="bg-e2e-"))
        cls.root = cls.tmp / "croccante"
        (cls.root / "fillers").mkdir(parents=True)
        (cls.root / "control-token").write_text("e2e-control-token\n")
        (cls.root / "aws-credentials").write_text("[default]\n")
        cls.secrets = cls.tmp / "destinations.json"
        cls.secrets.write_text(json.dumps({SINK: {"version-a": {
            "scheme": "rtmp", "host": SINK, "port": 1935, "application": "live", "streamKey": "e2e-key"}}}))
        cls.selection = cls.tmp / "selection.json"
        cls.selection.write_text(json.dumps({"version": "dest-e2e", "destinations": [
            {"id": "primary", "secretId": SINK, "versionId": "version-a"}]}))
        docker("network", "create", NETWORK)
        docker("run", "-d", "--name", SINK, "--network", NETWORK, os.environ["SINK_IMAGE"])
        time.sleep(3)

    @classmethod
    def tearDownClass(cls) -> None:
        for name in ("croccante-blue", "croccante-green", FRONT, SINK):
            docker("rm", "-f", name, check=False)
        docker("network", "rm", NETWORK, check=False)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def bluegreen_env(self, filler: str | None = None) -> dict[str, str]:
        return {
            "PATH": os.environ["PATH"],
            "BG_ROOT": str(self.root),
            "BG_NETWORK": NETWORK,
            "BG_FRONT_NAME": FRONT,
            "BG_FRONT_IMAGE": os.environ["FRONT_IMAGE"],
            "BG_IMAGE": os.environ["CROCCANTE_IMAGE"],
            "BG_FILLER_VERSION": filler or os.environ["FILLER_VERSION"],
            "BG_SELECTION_FILE": str(self.selection),
            "BG_SECRET_PROVIDER": "file",
            "BG_RUN_EXTRA": (
                "-e DESTINATION_FAKE_SECRETS_FILE=/run/secrets/destination-fixtures "
                f"--mount type=bind,src={self.secrets},dst=/run/secrets/destination-fixtures,readonly"
            ),
            "BG_STREAM_ID": "e2e-program",
            "AWS_REGION": "eu-west-1",
        }

    def bluegreen(self, *args: str, filler: str | None = None) -> subprocess.CompletedProcess:
        return subprocess.run(["sh", str(SCRIPT), *args], env=self.bluegreen_env(filler),
                              capture_output=True, text=True, timeout=900)

    def active(self) -> str:
        path = self.root / "bluegreen" / "active"
        return path.read_text().strip() if path.exists() else ""

    def test_a_cutover_blue_to_green_while_publishing_with_bounded_gap(self) -> None:
        first = self.bluegreen("deploy")
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        old = self.active()
        new = "green" if old == "blue" else "blue"
        renderer = Renderer()
        renderer.start()
        try:
            deadline = time.monotonic() + 20
            while sink_bytes() == 0 and time.monotonic() < deadline:
                time.sleep(0.5)
            before = sink_bytes()
            self.assertGreater(before, 0, "the sink must receive data before the cutover")

            outcome: dict[str, subprocess.CompletedProcess] = {}
            worker = threading.Thread(target=lambda: outcome.update(result=self.bluegreen("deploy")))
            samples: list[tuple[float, int]] = []
            worker.start()
            while worker.is_alive():
                samples.append((time.monotonic(), sink_bytes()))
                time.sleep(0.2)
            for _ in range(25):  # and five seconds after the swap
                samples.append((time.monotonic(), sink_bytes()))
                time.sleep(0.2)
            result = outcome["result"]
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            gap = longest_flat_interval(samples)
            self.assertLess(gap, MAX_GAP_SECONDS, f"destination gap {gap:.2f}s exceeds {MAX_GAP_SECONDS}s")
            self.assertGreater(samples[-1][1], before, "the sink must receive data after the cutover")
            self.assertEqual(self.active(), new)
            self.assertTrue(running(f"croccante-{new}"))
            self.assertFalse(running(f"croccante-{old}"), "the old colour must end stopped")
        finally:
            renderer.stopping.set()
            renderer.join(timeout=15)

    def test_b_rollback_import_fails_at_step_3_so_active_keeps_relaying_and_idle_is_removed(self) -> None:
        if not self.active():
            self.assertEqual(self.bluegreen("deploy").returncode, 0)
        active = self.active()
        idle = "green" if active == "blue" else "blue"
        renderer = Renderer()
        renderer.start()
        try:
            deadline = time.monotonic() + 20
            while sink_bytes() == 0 and time.monotonic() < deadline:
                time.sleep(0.5)
            result = self.bluegreen("deploy", filler="filler-that-does-not-exist")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("step 3", result.stderr)
            self.assertIn(f"{active} keeps relaying", result.stderr)
            self.assertFalse(running(f"croccante-{idle}"), "the idle colour must be removed")
            self.assertEqual(docker("inspect", f"croccante-{idle}", check=False).returncode, 1)
            self.assertEqual(self.active(), active)
            self.assertTrue(running(f"croccante-{active}"))
            before = sink_bytes()
            deadline = time.monotonic() + 10
            while sink_bytes() <= before and time.monotonic() < deadline:
                time.sleep(0.5)
            self.assertGreater(sink_bytes(), before, "the active colour must keep relaying after the failed import")
        finally:
            renderer.stopping.set()
            renderer.join(timeout=15)


if __name__ == "__main__":
    unittest.main()
