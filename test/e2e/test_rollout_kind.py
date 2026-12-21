#!/usr/bin/env python3
"""Argo Rollouts promotion checks on a throwaway kind or k3d cluster (croccante#51-2).

Promotion code only. No workflow runs this file: it sits under test/e2e/, which unittest
discovery in CI does not reach (no package __init__.py), and it runs only when
CROCCANTE_E2E_KIND=1 is set. It needs a cluster with Argo Rollouts installed and the
base overlay applied, plus the fake renderer and fake destination that the harness
supplies. It is never run against the Helix production context.

Run as the flight's promotion checks:
  CROCCANTE_E2E_KIND=1 python3 -m unittest discover -s test/e2e -p test_rollout_kind.py -k gap -k scale_down
  CROCCANTE_E2E_KIND=1 python3 -m unittest discover -s test/e2e -p test_rollout_kind.py -k rollback

Environment:
  CROCCANTE_E2E_NAMESPACE   namespace (default: croccante)
  CROCCANTE_E2E_IMAGE       image to roll to, digest-pinned (ghcr.io/gaulatti/croccante@sha256:...)
  CROCCANTE_E2E_GAP_LOG     file the fake destination appends one epoch-seconds line to per received chunk
  CROCCANTE_E2E_TIMEOUT     seconds to wait for each rollout step (default: 600)
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
from pathlib import Path

NAMESPACE = os.environ.get("CROCCANTE_E2E_NAMESPACE", "croccante")
IMAGE = os.environ.get("CROCCANTE_E2E_IMAGE", "")
GAP_LOG = Path(os.environ.get("CROCCANTE_E2E_GAP_LOG", ""))
TIMEOUT = int(os.environ.get("CROCCANTE_E2E_TIMEOUT", "600"))
ROLLOUT = "croccante"
CONTAINER = "croccante"
MAX_GAP_SECONDS = 5.0
ENABLED = os.environ.get("CROCCANTE_E2E_KIND") == "1"


def _kubectl(*args: str) -> str:
    result = subprocess.run(
        ["kubectl", *args, "-n", NAMESPACE],
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
        check=False,
    )
    if result.returncode != 0:
        raise AssertionError(f"kubectl {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout


def _wait_until(description: str, condition, timeout: int = TIMEOUT, interval: float = 2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for: {description}")


def _rollout_phase() -> str:
    return _kubectl("get", "rollout", ROLLOUT, "-o", "jsonpath={.status.phase}").strip()


def _gap_samples() -> list[float]:
    if not GAP_LOG.is_file():
        return []
    return [float(line) for line in GAP_LOG.read_text(encoding="utf-8").split() if line.strip()]


def _replicasets() -> list[dict]:
    selector = "app=croccante"
    return json.loads(_kubectl("get", "replicasets", "-l", selector, "-o", "json"))["items"]


@unittest.skipUnless(ENABLED, "set CROCCANTE_E2E_KIND=1 and run against a kind or k3d cluster")
class RolloutKindTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(IMAGE, "CROCCANTE_E2E_IMAGE must name the digest-pinned image")
        self.assertTrue(GAP_LOG.name, "CROCCANTE_E2E_GAP_LOG must name the destination's gap log")

    def _roll_and_promote(self):
        """Start a rollout to the new image, wait for the preview, then promote it."""
        _kubectl("argo", "rollouts", "set", "image", ROLLOUT, f"{CONTAINER}={IMAGE}")
        _wait_until("preview colour paused for promotion", lambda: _rollout_phase() == "Paused")
        promoted_at = time.time()
        _kubectl("argo", "rollouts", "promote", ROLLOUT)
        return promoted_at

    def test_gap_under_five_seconds(self):
        """Publishing continues across the promotion, and the measured gap stays under 5 s."""
        before = len(_gap_samples())
        self.assertGreater(before, 0, "the fake renderer must be publishing before the rollout")
        promoted_at = self._roll_and_promote()
        _wait_until("the new colour relays after promotion", lambda: any(
            sample > promoted_at for sample in _gap_samples()[before:]), interval=1.0)
        samples = sorted(_gap_samples()[before:])
        gaps = [later - earlier for earlier, later in zip(samples, samples[1:])]
        self.assertTrue(gaps, "the destination received no data around the promotion")
        largest = max(gaps)
        self.assertLess(largest, MAX_GAP_SECONDS, f"largest gap {largest:.2f}s")

    def test_old_pod_scale_down(self):
        """After the scale-down delay, only the promoted ReplicaSet keeps a running pod."""
        self._roll_and_promote()

        def only_one_running_colour():
            running = [item for item in _replicasets() if item.get("status", {}).get("replicas", 0) > 0]
            return len(running) == 1

        _wait_until("the old colour scales down", only_one_running_colour)

    def test_rollback_failed_import_aborts_before_promotion(self):
        """A failed handover import aborts before promotion, and the active colour keeps relaying.

        The Rollout has no pre-promotion analysis yet. That is the class 3 work: the
        handover analysis and its credentials wait for the owner ruling. This check
        therefore fails until the analysis is implemented, which is the intended record.
        """
        rollout = json.loads(_kubectl("get", "rollout", ROLLOUT, "-o", "json"))
        blue_green = rollout["spec"]["strategy"]["blueGreen"]
        self.assertIn(
            "prePromotionAnalysis",
            blue_green,
            "blocked on the class 3 ruling: the Rollout has no pre-promotion handover analysis",
        )
        active_before = _kubectl("get", "service", "croccante-ingest", "-o", "jsonpath={.spec.selector}")
        self._roll_and_promote_expecting_abort()
        active_after = _kubectl("get", "service", "croccante-ingest", "-o", "jsonpath={.spec.selector}")
        self.assertEqual(active_before, active_after, "a failed import must not switch the active service")

    def _roll_and_promote_expecting_abort(self):
        _kubectl("argo", "rollouts", "set", "image", ROLLOUT, f"{CONTAINER}={IMAGE}")
        _wait_until("the failed analysis degrades the rollout", lambda: _rollout_phase() == "Degraded")
        _kubectl("argo", "rollouts", "abort", ROLLOUT)


if __name__ == "__main__":
    unittest.main()
