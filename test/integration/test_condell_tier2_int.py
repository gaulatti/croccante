#!/usr/bin/env python3
"""Tier 2 promotion check (croccante#50-3): ffmpeg -> Croccante -> two targets, from one order.

Never run by CI or deploy (leonardo:docs/ci-cd-standard.md). test/integration has no
__init__.py, so CI's `unittest discover -s test` never reaches it. Run by hand:

    CONDELL_IMAGE=croccante:dev CONDELL_SINK_IMAGE=croccante-sink:dev \
    python3 -m unittest discover -s test/integration -p test_condell_tier2_int.py

What it proves, against the built container:
  * one order with two targets (a fake RTMP sink and a Copacabana stand-in, each
    `url` + `key`): both sinks receive the signal and the status shows both `live`;
  * the deploy gate refuses while that stream is live and passes once it is stopped;
  * a failing target does not stop the other, and its lastError says why without a key;
  * no key appears in the container log or in any status.
"""

from __future__ import annotations

import unittest

import condell_harness as harness
from condell_fakes import OPERATOR, PUBLISHING_CONTROLLER, CONTROLLER
from condell_wire import DISTRIBUTE, FAILED, LIVE, Order, Target

SINK_KEY = "tier2-sink-key-never-shown"
COPA_KEY = "tier2-copacabana-pat-never-shown"


def order(stream_id: str, targets: tuple[Target, ...], generation: int = 1) -> Order:
    return Order(stream_id=stream_id, role=DISTRIBUTE, generation=generation, lease_seconds=300,
                 spec="distribute", outputs=targets)


class Tier2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        harness.require_inputs()
        cls.deployment = harness.Deployment(admin_token=OPERATOR)
        cls.addClassCleanup(cls.deployment.close)

    def assert_no_key(self, *texts: str) -> None:
        for text in (self.deployment.logs(), *texts):
            for secret in (SINK_KEY, COPA_KEY, PUBLISHING_CONTROLLER, CONTROLLER, OPERATOR):
                self.assertNotIn(secret, text)

    def test_two_targets_both_receive_signal_and_both_report_live(self) -> None:
        client = self.deployment.client
        stream = "tier2-a"
        client.apply(CONTROLLER, order(stream, (
            Target("sink", "rtmp://sink-a:1935/live", SINK_KEY),
            Target("copacabana", "rtmp://copacabana:1935/live", COPA_KEY),
        )))
        publisher = self.deployment.publish(stream, PUBLISHING_CONTROLLER, seconds=120)
        self.addCleanup(publisher.kill)

        def both_live() -> bool:
            status = client.get(CONTROLLER, stream)
            return status.state == LIVE and [item.state for item in status.outputs] == [LIVE, LIVE]

        self.assertTrue(harness.wait_for(both_live, 60), client.get(CONTROLLER, stream))
        self.assertTrue(harness.wait_for(
            lambda: all(self.deployment.sink_bytes(sink) > 0 for sink in harness.Deployment.SINKS), 30,
        ))
        # #50-4: the gate holds a swap while a stream is live, and passes once it is idle.
        self.assertEqual(self.deployment.gate(), (3, f"on-air:{stream}"))
        client.stop(CONTROLLER, stream, 1)
        self.assertEqual(self.deployment.gate(), (0, "safe"))
        self.assert_no_key(repr(client.list(OPERATOR, True)))

    def test_a_failing_target_does_not_stop_the_other_and_says_why_without_a_key(self) -> None:
        client = self.deployment.client
        stream = "tier2-b"
        client.apply(CONTROLLER, order(stream, (
            Target("sink", "rtmp://sink-a:1935/live", SINK_KEY),
            Target("broken", "rtmp://nowhere.invalid:1935/live", COPA_KEY),
        )))
        publisher = self.deployment.publish(stream, PUBLISHING_CONTROLLER, seconds=120)
        self.addCleanup(publisher.kill)

        def split() -> bool:
            outputs = {item.id: item for item in client.get(CONTROLLER, stream).outputs}
            return outputs["sink"].state == LIVE and outputs["broken"].state == FAILED and outputs["broken"].last_error

        self.assertTrue(harness.wait_for(split, 90), client.get(CONTROLLER, stream))
        status = client.get(CONTROLLER, stream)
        self.assert_no_key(repr(status))
        client.stop(CONTROLLER, stream, 1)


if __name__ == "__main__":
    unittest.main()
