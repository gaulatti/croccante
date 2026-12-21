#!/usr/bin/env python3
"""Distribute-role conformance promotion check (croccante#50-6): condell#1 rules 1-7 and the threat table.

Never run by CI or deploy (leonardo:docs/ci-cd-standard.md). test/integration has no
__init__.py, so CI's `unittest discover -s test` never reaches it. Run by hand:

    CONDELL_IMAGE=croccante:dev CONDELL_SINK_IMAGE=croccante-sink:dev \
    python3 -m unittest discover -s test/integration -p test_condell_conformance_int.py

The cases are written from the supplied condell#1 text (spec/condell-v1.md rules 1-7,
the threat table and vectors/pat.json). The condell conformance kit image is not
published yet; when it is, it replaces this file (owner decision class 4). Rule 6
needs an output-host allowlist, which this image does not configure (no variable
is added for it); it is proved by the unit tests in test/test_condell_unit.py.
The lease case waits 31 seconds.
"""

from __future__ import annotations

import time
import unittest

import condell_harness as harness
from condell_fakes import CONTROLLER, LEGACY, OBS, OPERATOR, OTHER, PUBLISHING_CONTROLLER
from condell_harness import RpcRefused
from condell_wire import DISTRIBUTE, EXPIRED, Order, Target

KEY = "conformance-key-never-shown"


def order(stream_id: str, generation: int = 1, lease: int = 120, url: str = "rtmp://sink-a:1935/live") -> Order:
    return Order(stream_id=stream_id, role=DISTRIBUTE, generation=generation, lease_seconds=lease,
                 spec="distribute", outputs=(Target("sink", url, KEY),))


class ConformanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        harness.require_inputs()
        cls.deployment = harness.Deployment(admin_token=OPERATOR)
        cls.addClassCleanup(cls.deployment.close)
        cls.client = cls.deployment.client

    def refused(self, code: str, reason: str, call, *args) -> None:
        with self.assertRaises(RpcRefused) as caught:
            call(*args)
        self.assertEqual((caught.exception.code, caught.exception.reason), (code, reason))

    def publisher_admitted(self, stream_id: str, key: str) -> bool:
        process = self.deployment.publish(stream_id, key, seconds=30)
        self.addCleanup(process.kill)
        time.sleep(4)
        return process.poll() is None  # nginx drops a refused publisher at once

    def test_capabilities_name_the_distribute_role(self) -> None:
        capabilities = self.client.capabilities()
        self.assertEqual((capabilities.contract, capabilities.roles), ("condell/v1", (DISTRIBUTE,)))

    # Rule 1 / threat "random actor sends an order or publishes".
    def test_rule_1_no_permission_no_action(self) -> None:
        self.refused("UNAUTHENTICATED", "", self.client.apply, None, order("c-r1"))
        self.refused("UNAUTHENTICATED", "", self.client.apply, "fixture-unknown", order("c-r1"))
        # Threat "a stolen token redirects outputs": a stream-key PAT cannot send orders.
        self.refused("PERMISSION_DENIED", "", self.client.apply, OBS, order("c-r1"))
        self.refused("PERMISSION_DENIED", "", self.client.list, CONTROLLER, True)
        self.assertFalse(self.publisher_admitted("c-r1", "fixture-unknown"))
        self.assertFalse(self.publisher_admitted("c-r1", CONTROLLER))

    # Rule 2 / threat "a second principal hijacks a live stream".
    def test_rule_2_holder_claim_and_audited_takeover(self) -> None:
        self.client.apply(CONTROLLER, order("c-r2"))
        self.refused("FAILED_PRECONDITION", "stream-claimed", self.client.apply, OTHER, order("c-r2", 2))
        self.refused("FAILED_PRECONDITION", "stream-claimed", self.client.stop, OTHER, "c-r2", 1)
        status = self.client.apply(OPERATOR, order("c-r2", 5))
        self.assertEqual(status.holder_principal_id, "principal-operator")
        self.assertIn('"reason":"takeover"', self.deployment.logs())
        self.client.stop(OPERATOR, "c-r2", 5)

    # Rule 3 / threat "replay of a captured Apply".
    def test_rule_3_fencing(self) -> None:
        self.client.apply(CONTROLLER, order("c-r3", 3))
        self.refused("FAILED_PRECONDITION", "stale-generation", self.client.apply, CONTROLLER, order("c-r3", 2))
        self.assertEqual(self.client.apply(CONTROLLER, order("c-r3", 3)).generation, 3)  # idempotent
        self.refused("FAILED_PRECONDITION", "generation-conflict", self.client.apply, CONTROLLER,
                     order("c-r3", 3, url="rtmp://copacabana:1935/live"))
        self.client.stop(CONTROLLER, "c-r3", 3)

    # Rules 4 and 5: one publisher, and the publisher must match the holder.
    def test_rules_4_and_5_one_publisher_matching_the_holder(self) -> None:
        self.client.apply(CONTROLLER, order("c-r4"))
        self.assertFalse(self.publisher_admitted("c-r4", OBS))  # not the holder's principal
        self.assertTrue(self.publisher_admitted("c-r4", PUBLISHING_CONTROLLER))
        self.assertFalse(self.publisher_admitted("c-r4", PUBLISHING_CONTROLLER))  # a second publisher
        self.client.apply(CONTROLLER, order("c-r4", 2))  # controlled failover: generation raised
        self.assertTrue(self.publisher_admitted("c-r4", PUBLISHING_CONTROLLER))
        self.assertTrue(self.publisher_admitted("c-r4", OPERATOR))  # takeover
        self.client.stop(OPERATOR, "c-r4", 2)

    # Tier 1: with no order the first authorized publisher holds the stream while connected.
    def test_rule_5_tier_one_first_publisher_holds(self) -> None:
        self.assertTrue(self.publisher_admitted("c-t1", OBS))
        self.assertFalse(self.publisher_admitted("c-t1", PUBLISHING_CONTROLLER))
        self.refused("FAILED_PRECONDITION", "stream-claimed", self.client.apply, CONTROLLER, order("c-t1"))

    # Rule 7: every decision is audited with the principal, never with a token or key.
    def test_rule_7_audit_never_carries_a_token_or_key(self) -> None:
        logs = self.deployment.logs()
        self.assertIn('"principal_id":"principal-controller"', logs)
        for secret in (KEY, CONTROLLER, OTHER, OBS, OPERATOR, PUBLISHING_CONTROLLER, LEGACY):
            self.assertNotIn(secret, logs)

    # Leases: an unrenewed order expires; the claim is released.
    def test_lease_expiry_reports_expired_and_releases_the_claim(self) -> None:
        self.client.apply(CONTROLLER, order("c-lease", lease=30))
        time.sleep(31)
        self.assertEqual([s.state for s in self.client.list(OPERATOR, True) if s.stream_id == "c-lease"], [EXPIRED])
        self.assertEqual(self.client.apply(OTHER, order("c-lease")).holder_principal_id, "principal-other")
        self.client.stop(OTHER, "c-lease", 1)

    # Threat "Pompeii is down": new actions fail closed (runs last: it takes the Authorizer down).
    def test_zz_an_unreachable_authorizer_fails_closed(self) -> None:
        self.deployment.authorizer.decisions.down = True
        try:
            self.refused("UNAVAILABLE", "authorizer-unavailable", self.client.apply, LEGACY, order("c-down"))
        finally:
            self.deployment.authorizer.decisions.down = False


if __name__ == "__main__":
    unittest.main()
