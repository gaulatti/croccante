#!/usr/bin/env python3
"""Unit tests for the condell v1 distribute role (croccante#50): wire codec, engine, gRPC surface, deploy gate.

Every dependency is a fake: the Authorizer answers from the condell#1 PAT vectors
(test/fixtures/condell/pat.json), the supervisor host records calls in memory, the
clock is set by hand, grpc is a stub module and the Secrets Manager resolver is a
lambda. No process, socket, network or file other than the vendored vectors is used.
"""

from __future__ import annotations

import contextlib
import io
import runpy
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, mock_open, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import condell_gate
import condell_runtime as runtime
import condell_wire as wire
from condell_fakes import (
    CONTROLLER, LEGACY, OBS, OPERATOR, OTHER, PUBLISHING_CONTROLLER, VECTORS,
    FakeAuthorizer, FakeClock, FakeHost,
)
from condell_runtime import ControlError, ResolvedOutput, StreamEngine
from condell_wire import Fallback, Order, SecretRef, Target
from destination_store import DestinationError
from pompeii_client import AuthorizeResult, PompeiiUnavailable

STREAM = "stream-a"
SENTINEL_KEY = "sentinel-key-never-shown"


def order(generation: int = 1, *, stream_id: str = STREAM, outputs: tuple[Target, ...] | None = None,
          lease: int = 60, **changes) -> Order:
    if outputs is None:
        outputs = (
            Target("sink", "rtmp://sink.example/live", SENTINEL_KEY),
            Target("copacabana", "rtmp://copacabana.example/live", key_ref=SecretRef("aws-secretsmanager", "copa/pat")),
        )
    values = dict(stream_id=stream_id, role=wire.DISTRIBUTE, generation=generation, lease_seconds=lease,
                  spec="distribute", outputs=outputs)
    values.update(changes)
    return Order(**values)


class EngineCase(unittest.TestCase):
    def setUp(self) -> None:
        self.authorizer = FakeAuthorizer()
        self.host = FakeHost()
        self.clock = FakeClock()
        self.audit: list[dict] = []
        self.keys = {"copa/pat": {"streamKey": "copa-pat-secret"}}
        self.engine = self.make_engine()

    def make_engine(self, **overrides) -> StreamEngine:
        values = dict(
            authorizer=self.authorizer, host=self.host, clock=self.clock, audit=self.audit.append,
            resolve_key=lambda ref: self.keys[ref.secret_id][ref.field or "streamKey"],
            max_streams=4, ingest_rtmp_url="rtmp://croccante.example:1935/ingest/",
        )
        values.update(overrides)
        return StreamEngine(**values)

    def refused(self, code: str, reason: str = "") -> contextlib.AbstractContextManager:
        case = self

        class Expect:
            def __enter__(self):
                return self

            def __exit__(self, kind, error, _trace):
                case.assertIs(kind, ControlError, f"expected {code} {reason}")
                case.assertEqual((error.code, error.reason), (code, reason))
                return True

        return Expect()

    def assert_no_key(self) -> None:
        text = repr(self.audit) + repr(self.engine.list(OPERATOR, True)) + repr(self.host.calls)
        for secret in (SENTINEL_KEY, "copa-pat-secret", CONTROLLER, OBS, OPERATOR):
            self.assertNotIn(secret, text)


class VectorTest(unittest.TestCase):
    """The condell#1 PAT vectors, through the fake Authorizer and the 30 s decision cache."""

    def test_every_shared_vector_holds(self) -> None:
        for case in VECTORS["cases"]:
            with self.subTest(case=case["case"]):
                authorizer = FakeAuthorizer(VECTORS["fixtures"])
                authorizer.down = bool(case.get("source_fails"))
                cached = runtime.CachedAuthorizer(authorizer, clock=FakeClock())
                expect = case["expect"]
                if "error" in expect:
                    with self.assertRaises(PompeiiUnavailable):
                        cached.authorize(case["token"], case["permission"])
                    continue
                result = cached.authorize(case["token"], case["permission"])
                self.assertEqual((result.authenticated, result.allowed, result.reason),
                                 (expect["authenticated"], expect["allowed"], expect["reason"]))
                self.assertEqual(result.principal_id, expect.get("principal_id", ""))

    def test_decisions_are_cached_at_most_thirty_seconds_and_failures_never(self) -> None:
        authorizer, clock = FakeAuthorizer(), FakeClock()
        cached = runtime.CachedAuthorizer(authorizer, clock=clock)
        cached.authorize(OBS, runtime.PUBLISH)
        cached.authorize(OBS, runtime.PUBLISH)
        self.assertEqual(len(authorizer.calls), 1)
        clock.advance(30)
        cached.authorize(OBS, runtime.PUBLISH)
        self.assertEqual(len(authorizer.calls), 2)
        authorizer.down = True
        clock.advance(31)
        for _ in range(2):
            with self.assertRaises(PompeiiUnavailable):
                cached.authorize(OBS, runtime.PUBLISH)
        self.assertEqual(len(authorizer.calls), 4)
        for ttl in (0, 31):
            with self.subTest(ttl=ttl), self.assertRaises(ValueError):
                runtime.CachedAuthorizer(authorizer, ttl_seconds=ttl)

    def test_the_cache_is_bounded_and_drops_expired_decisions_first(self) -> None:
        authorizer, clock = FakeAuthorizer(), FakeClock()
        cached = runtime.CachedAuthorizer(authorizer, clock=clock, ttl_seconds=1)
        with patch.object(runtime, "DECISION_CACHE_LIMIT", 2):
            cached.authorize(OBS, runtime.PUBLISH)
            cached.authorize(OBS, runtime.READ)
            clock.advance(2)
            cached.authorize(CONTROLLER, runtime.APPLY)
        self.assertEqual(len(cached._cache), 1)
        self.assertNotIn(OBS, repr(cached._cache))

    def test_the_authorizer_endpoint_comes_from_condell_authorizer_url(self) -> None:
        cases = (
            ({"CONDELL_AUTHORIZER_URL": "condell-authorizer:50052", "POMPEII_AUTHORIZATION_GRPC_URL": "p:443"},
             "condell-authorizer:50052"),
            ({"POMPEII_AUTHORIZATION_GRPC_URL": "pompeii.internal:443"}, "pompeii.internal:443"),
            ({"POMPEII_AUTHORIZATION_TIMEOUT_MS": "500"}, runtime.DEFAULT_AUTHORIZER),
        )
        for environ, endpoint in cases:
            with self.subTest(endpoint=endpoint):
                authorizer = runtime.authorizer_from_environment(environ)
                self.assertEqual(authorizer.endpoint, endpoint)
        self.assertEqual(runtime.authorizer_from_environment({"POMPEII_AUTHORIZATION_TIMEOUT_MS": "500"}).timeout_seconds, 0.5)
        with patch.dict("os.environ", {"CONDELL_AUTHORIZER_URL": "from-env:1"}):
            self.assertEqual(runtime.authorizer_from_environment().endpoint, "from-env:1")


class RuleOneTest(EngineCase):
    """Rule 1: no permission, no action; an unreachable Authorizer fails closed."""

    def test_missing_unknown_or_narrowed_tokens_are_refused(self) -> None:
        for token, code in (("", "UNAUTHENTICATED"), ("fixture-unknown", "UNAUTHENTICATED"), (OBS, "PERMISSION_DENIED")):
            with self.subTest(code=code), self.refused(code):
                self.engine.apply(token, order())
        self.assertEqual(self.host.calls, [])
        self.assertEqual({entry["decision"] for entry in self.audit}, {"refused"})
        self.assertEqual(self.audit[-1]["principal_id"], "principal-obs")

    def test_an_allowed_decision_without_a_principal_is_unauthenticated(self) -> None:
        authorizer = MagicMock()
        authorizer.authorize.return_value = AuthorizeResult(True, True, "allowed", "", "", (), ())
        with self.refused("UNAUTHENTICATED"):
            self.make_engine(authorizer=authorizer).list("token", False)

    def test_an_unreachable_authorizer_refuses_new_actions_but_live_streams_keep_flowing(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.authorizer.down = True
        with self.refused("UNAVAILABLE", "authorizer-unavailable"):
            self.engine.apply(OTHER, order(stream_id="stream-b"))
        self.assertIn(STREAM, self.host.running)
        self.assertFalse(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest"))

    def test_takeover_checks_fail_closed_too(self) -> None:
        self.engine.apply(CONTROLLER, order())
        real = self.authorizer.authorize

        def no_takeover_answer(token, permission):
            if permission == runtime.TAKEOVER:
                raise PompeiiUnavailable("down")
            return real(token, permission)

        self.authorizer.authorize = no_takeover_answer
        with self.refused("UNAVAILABLE", "authorizer-unavailable"):
            self.engine.apply(OTHER, order())


class ValidationTest(EngineCase):
    def test_orders_outside_the_contract_are_invalid(self) -> None:
        bad = (
            order(stream_id="-bad"),
            order(role=wire.DELIVER),
            order(spec="render"),
            order(generation=-1),
            order(lease=29),
            order(lease=3601),
            order(outputs=()),
            order(outputs=tuple(Target(f"t{i}", f"rtmp://h{i}.example/live") for i in range(21))),
            order(outputs=(Target("a", "rtmp://h.example/x"), Target("a", "rtmp://g.example/x"))),
            order(outputs=(Target("a b", "rtmp://h.example/x"),)),
            order(outputs=(Target("a", "icecast://h.example/x"),)),
            order(outputs=(Target("a", "rtmp:///x"),)),
            order(outputs=(Target("a", "rtmp://user:pw@h.example/x"),)),
            order(outputs=(Target("a", "rtmp://h.example/x", key_ref=SecretRef("vault", "s")),)),
            order(outputs=(Target("a", "rtmp://h.example/x", key_ref=SecretRef("aws-secretsmanager", "")),)),
            order(outputs=(Target("a", "rtmp://h.example/x", "bad key"),)),
        )
        for item in bad:
            with self.subTest(order=item), self.refused("INVALID_ARGUMENT"):
                self.engine.apply(CONTROLLER, item)
        self.assertEqual(self.host.calls, [])
        self.assert_no_key()

    def test_the_fallback_and_labels_are_accepted_and_kept_opaque(self) -> None:
        status, created = self.engine.apply(
            CONTROLLER, order(fallback=Fallback("https://f.example/a.flv", "0" * 64), labels=(("program", "x"),))
        )
        self.assertTrue(created)
        self.assertEqual(status.state, wire.WAITING_FOR_SIGNAL)


class RuleSixTest(EngineCase):
    """Rule 6: outputs guard by configured host set."""

    def test_an_output_outside_the_configured_hosts_is_permission_denied(self) -> None:
        engine = self.make_engine(allowed_output_hosts=["SINK.example"])
        with self.refused("PERMISSION_DENIED"):
            engine.apply(CONTROLLER, order())
        self.assertEqual(self.audit[-1]["decision"], "refused")
        self.assertEqual(self.host.calls, [])
        status, _ = engine.apply(CONTROLLER, order(outputs=(Target("sink", "rtmp://sink.example/live", "k"),)))
        self.assertEqual([item.id for item in status.outputs], ["sink"])

    def test_without_a_configured_set_no_host_is_restricted(self) -> None:
        status, _ = self.engine.apply(CONTROLLER, order())
        self.assertEqual(len(status.outputs), 2)


class DistributeRoleTest(EngineCase):
    """#50-1 and #50-3: live orders, restart, outputs and their failures."""

    def test_capabilities_name_the_distribute_role(self) -> None:
        capabilities = self.engine.capabilities()
        self.assertEqual((capabilities.contract, capabilities.roles, capabilities.max_streams),
                         ("condell/v1", (wire.DISTRIBUTE,), 4))
        self.assertEqual(capabilities.ingest_rtmp_url, "rtmp://croccante.example:1935/ingest")
        self.assertEqual(capabilities.output_schemes, ("rtmp", "rtmps", "srt"))

    def test_after_a_restart_list_is_empty_and_resending_the_order_creates_it_and_restarts_outputs(self) -> None:
        self.engine.apply(CONTROLLER, order())
        restarted = self.make_engine()  # a new process: nothing is read from anywhere
        self.assertEqual(restarted.list(OPERATOR, True), [])
        self.assertEqual(restarted.list(CONTROLLER, False), [])
        self.host.calls.clear()
        status, created = restarted.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(self.host.calls, [("start", STREAM, ("sink", "copacabana"), None)])
        self.assertEqual(status.holder_principal_id, "principal-controller")
        self.assertEqual(status.publish_url, "rtmp://croccante.example:1935/ingest/stream-a")
        self.assertEqual(status.lease_expires_at, runtime.iso(self.clock.now + 60))

    def test_targets_carry_their_key_or_a_resolved_key_ref_and_status_reports_each(self) -> None:
        self.engine.apply(CONTROLLER, order())
        outputs = self.host.running[STREAM]
        self.assertEqual([item.url for item in outputs], [
            f"rtmp://sink.example/live/{SENTINEL_KEY}",
            "rtmp://copacabana.example/live/copa-pat-secret",
        ])
        self.host.states[STREAM] = {"sink": (wire.LIVE, ""), "copacabana": (wire.LIVE, "")}
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "1"))
        status = self.engine.get(CONTROLLER, STREAM)
        self.assertEqual(status.state, wire.LIVE)
        self.assertTrue(status.input_connected)
        self.assertEqual([(item.id, item.state) for item in status.outputs], [("sink", wire.LIVE), ("copacabana", wire.LIVE)])
        self.assert_no_key()

    def test_a_failing_target_does_not_stop_the_others_and_says_why_without_a_key(self) -> None:
        self.keys = {}
        status, _ = self.engine.apply(CONTROLLER, order())
        self.assertEqual(self.host.calls, [("start", STREAM, ("sink",), None)])
        failed = {item.id: item for item in status.outputs}["copacabana"]
        self.assertEqual((failed.state, failed.last_error), (wire.FAILED, "key_unavailable"))
        self.host.states[STREAM] = {"sink": (wire.FAILED, "output failed after 2s (ffmpeg exit 1); retrying in 4s")}
        sink = {item.id: item for item in self.engine.get(CONTROLLER, STREAM).outputs}["sink"]
        self.assertEqual(sink.state, wire.FAILED)
        self.assertIn("ffmpeg exit 1", sink.last_error)
        self.assert_no_key()

    def test_a_secret_store_reason_is_kept_and_duplicate_destinations_are_refused_per_target(self) -> None:
        def resolve(ref):
            raise DestinationError("secret_unavailable")

        engine = self.make_engine(resolve_key=resolve)
        outputs = (
            Target("a", "rtmp://h.example/live", "k"),
            Target("b", "rtmp://h.example/live", "k"),
            Target("c", "rtmp://h.example/live", key_ref=SecretRef("aws-secretsmanager", "s")),
        )
        status, _ = engine.apply(CONTROLLER, order(outputs=outputs))
        self.assertEqual([(item.id, item.state, item.last_error) for item in status.outputs], [
            ("a", wire.ACCEPTED, ""), ("b", wire.FAILED, "duplicate_destination"), ("c", wire.FAILED, "secret_unavailable"),
        ])

    def test_when_no_target_resolves_no_supervisor_runs(self) -> None:
        self.keys = {}
        outputs = (Target("c", "rtmp://h.example/live", key_ref=SecretRef("aws-secretsmanager", "s")),)
        status, _ = self.engine.apply(CONTROLLER, order(outputs=outputs))
        self.assertEqual(self.host.calls, [("stop", STREAM)])
        self.assertEqual(status.outputs[0].state, wire.FAILED)

    def test_a_supervisor_start_failure_marks_each_output_with_a_bounded_reason(self) -> None:
        self.host.fail_start = DestinationError("supervisor_start_failed")
        status, _ = self.engine.apply(CONTROLLER, order())
        self.assertEqual({item.last_error for item in status.outputs}, {"supervisor_start_failed"})
        self.host.fail_start = RuntimeError(f"boom {SENTINEL_KEY}")
        status, _ = self.engine.apply(CONTROLLER, order(2))
        self.assertEqual({item.last_error for item in status.outputs}, {"supervisor_start_failed"})
        self.host.fail_start = DestinationError("program_limit_reached")
        status, _ = self.engine.apply(CONTROLLER, order(3))
        self.assertEqual({item.last_error for item in status.outputs}, {"program_limit_reached"})
        self.assert_no_key()

    def test_capacity_is_max_streams_and_unclaimed_records_make_room(self) -> None:
        engine = self.make_engine(max_streams=1)
        engine.apply(CONTROLLER, order())
        with self.refused("RESOURCE_EXHAUSTED", "capacity"):
            engine.apply(CONTROLLER, order(stream_id="stream-b"))
        self.clock.advance(61)
        status, created = engine.apply(CONTROLLER, order(stream_id="stream-b"))
        self.assertTrue(created)
        self.assertEqual([item.stream_id for item in engine.list(OPERATOR, True)], ["stream-b"])


class LeaseTest(EngineCase):
    """#50-1: lease expiry reports expired, releases the claim, stops supervisors and cuts the publisher."""

    def test_expiry_reports_expired_releases_the_claim_and_stops_supervisors(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.clock.advance(59)
        self.engine.sweep()
        self.assertIn(STREAM, self.host.running)
        self.clock.advance(1)
        status = self.engine.get(CONTROLLER, STREAM)
        self.assertEqual(status.state, wire.EXPIRED)
        self.assertEqual({item.state for item in status.outputs}, {wire.EXPIRED})
        self.assertNotIn(STREAM, self.host.running)
        self.assertEqual(self.audit[-1]["reason"], "lease-expired")
        status, created = self.engine.apply(OTHER, order())
        self.assertTrue(created)
        self.assertEqual(status.holder_principal_id, "principal-other")

    def test_expiry_cuts_the_publisher_so_it_reconnects_to_the_copy_that_holds_the_order(self) -> None:
        """After a promotion the old copy's lease lapses while the renderer is still connected to it."""
        self.engine.apply(CONTROLLER, order())
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "7"))
        self.clock.advance(120)
        self.engine.sweep()
        status = self.engine.get(CONTROLLER, STREAM)
        self.assertEqual(status.state, wire.EXPIRED)
        self.assertEqual(self.host.calls[-2:], [("stop", STREAM), ("drop", STREAM, "ingest")])
        self.engine.sweep()
        self.assertEqual([call[0] for call in self.host.calls].count("drop"), 1)
        # The holder re-applies: the stream is created again with the publisher already flowing.
        status, created = self.engine.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(self.host.calls[-1], ("start", STREAM, ("sink", "copacabana"), "ingest"))
        self.assertEqual(status.state, wire.LIVE)

    def test_renewal_keeps_the_stream_alive(self) -> None:
        self.engine.apply(CONTROLLER, order())
        for _ in range(3):
            self.clock.advance(50)
            self.assertFalse(self.engine.apply(CONTROLLER, order())[1])
        self.assertEqual(self.engine.get(CONTROLLER, STREAM).state, wire.WAITING_FOR_SIGNAL)
        self.assertEqual([call[0] for call in self.host.calls], ["start"])

    def test_a_failing_stop_is_audited_and_never_raised(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.host.fail_stop = DestinationError("stop_failed")
        self.clock.advance(61)
        self.engine.sweep()
        self.assertEqual(self.audit[-2]["action"], "stop-outputs")
        self.assertEqual(self.engine.get(CONTROLLER, STREAM).state, wire.EXPIRED)


class RuleTwoTest(EngineCase):
    """Rule 2: the first accepted Apply makes its principal the holder; takeover is explicit and audited."""

    def test_another_principal_gets_stream_claimed_for_apply_and_stop(self) -> None:
        self.engine.apply(CONTROLLER, order())
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(OTHER, order(5))
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.stop(OTHER, STREAM, 1)
        self.assertEqual(self.engine.get(CONTROLLER, STREAM).holder_principal_id, "principal-controller")
        with self.refused("PERMISSION_DENIED"):
            self.engine.get(OTHER, STREAM)

    def test_a_takeover_principal_displaces_the_holder_and_is_logged_as_one(self) -> None:
        self.engine.apply(CONTROLLER, order(3))
        status, created = self.engine.apply(OPERATOR, order(1))
        self.assertTrue(created)
        self.assertEqual(status.holder_principal_id, "principal-operator")
        self.assertEqual(self.audit[-1]["reason"], "takeover")
        self.assertEqual(self.audit[-1]["principal_id"], "principal-operator")
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(CONTROLLER, order(4))

    def test_the_holder_is_released_by_stop(self) -> None:
        self.engine.apply(CONTROLLER, order())
        status = self.engine.stop(CONTROLLER, STREAM, 1)
        self.assertEqual((status.stream_id, status.state, status.holder_principal_id), (STREAM, wire.STATE_UNSPECIFIED, ""))
        self.assertEqual(self.host.calls[-1], ("stop", STREAM))
        self.assertEqual(self.engine.list(OPERATOR, True), [])
        self.assertTrue(self.engine.apply(OTHER, order())[1])


class HeldStreamsTest(EngineCase):
    """The program monitor's set (livekit_monitor.py): streams held by a live order or legacy claim."""

    def test_apply_holds_a_stream_and_stop_releases_it(self) -> None:
        self.assertEqual(self.engine.held_streams(), [])
        self.engine.apply(CONTROLLER, order())
        self.engine.apply(OTHER, order(stream_id="stream-b"))
        self.assertEqual(self.engine.held_streams(), [STREAM, "stream-b"])
        self.engine.stop(CONTROLLER, STREAM, 1)
        self.assertEqual(self.engine.held_streams(), ["stream-b"])

    def test_expiry_releases_it_even_while_a_publisher_flows(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "7"))
        self.clock.advance(59)
        self.assertEqual(self.engine.held_streams(), [STREAM])
        self.clock.advance(1)
        self.assertEqual(self.engine.held_streams(), [])
        self.engine.apply(CONTROLLER, order())
        self.assertEqual(self.engine.held_streams(), [STREAM])

    def test_a_legacy_claim_is_held_until_it_lapses(self) -> None:
        self.engine.legacy_claim(STREAM)
        self.assertEqual(self.engine.held_streams(), [STREAM])
        self.clock.advance(runtime.LEGACY_LEASE_SECONDS + 1)
        self.assertEqual(self.engine.held_streams(), [])


class RuleThreeTest(EngineCase):
    """Rule 3: fencing by generation for the same holder."""

    def test_lower_generation_is_stale_same_identical_is_idempotent_same_different_conflicts(self) -> None:
        self.engine.apply(CONTROLLER, order(5))
        with self.refused("FAILED_PRECONDITION", "stale-generation"):
            self.engine.apply(CONTROLLER, order(4))
        status, created = self.engine.apply(CONTROLLER, order(5))
        self.assertFalse(created)
        self.assertEqual(status.generation, 5)
        self.assertEqual(self.audit[-1]["reason"], "renewed")
        with self.refused("FAILED_PRECONDITION", "generation-conflict"):
            self.engine.apply(CONTROLLER, order(5, lease=90))
        with self.refused("FAILED_PRECONDITION", "stale-generation"):
            self.engine.stop(CONTROLLER, STREAM, 4)
        self.assertEqual([call[0] for call in self.host.calls], ["start"])

    def test_a_higher_generation_updates_and_restarts_outputs_only_when_they_change(self) -> None:
        self.engine.apply(CONTROLLER, order(1))
        status, created = self.engine.apply(CONTROLLER, order(2, lease=90))
        self.assertFalse(created)
        self.assertEqual((status.generation, self.audit[-1]["reason"]), (2, "updated"))
        self.assertEqual([call[0] for call in self.host.calls], ["start"])
        self.engine.apply(CONTROLLER, order(3, outputs=(Target("sink", "rtmp://sink.example/other", "k"),)))
        # A changed output list on a running stream is an update: unchanged outputs are not restarted.
        self.assertEqual(self.host.calls[-1], ("update", STREAM, ("sink",)))
        self.assertEqual([call[0] for call in self.host.calls], ["start", "update"])
        # If the update fails, the stream is restarted whole, and the refusal is audited key-free.
        self.host.fail_update = RuntimeError("rtmp://sink.example/secret-key")
        self.engine.apply(CONTROLLER, order(4, outputs=(Target("sink", "rtmp://sink.example/third", "k"),)))
        self.assertEqual([call[0] for call in self.host.calls][-2:], ["update", "start"])
        self.assertNotIn("secret-key", str(self.audit))
        self.assertEqual(self.engine.stop(CONTROLLER, STREAM, 0).state, wire.STATE_UNSPECIFIED)


class StopTest(EngineCase):
    def test_stop_without_a_claim_is_an_idempotent_no_op(self) -> None:
        status = self.engine.stop(CONTROLLER, "nothing-here", 3)
        self.assertEqual((status.stream_id, status.generation, status.state), ("nothing-here", 3, wire.STATE_UNSPECIFIED))
        self.engine.apply(CONTROLLER, order())
        self.clock.advance(61)
        self.assertEqual(self.engine.stop(OTHER, STREAM, 1).state, wire.EXPIRED)
        self.assertEqual(self.audit[-1]["reason"], "no-claim")

    def test_a_takeover_principal_may_stop_and_a_connected_publisher_keeps_a_tier_one_claim(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "1"))
        status = self.engine.stop(OPERATOR, STREAM, 0)
        self.assertEqual(self.audit[-1]["reason"], "takeover")
        self.assertEqual((status.state, status.holder_principal_id, status.outputs), (wire.LIVE, "principal-controller", ()))
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(OTHER, order())
        self.assertEqual(self.engine.stop(PUBLISHING_CONTROLLER.replace("publishing-", ""), STREAM, 0).state, wire.LIVE)


class PublishTest(EngineCase):
    """#50-2: rules 4 and 5 on nginx's on_publish, with PATs narrowed to condell:stream:publish."""

    def test_invalid_streams_applications_and_keys_are_refused_without_asking_twice(self) -> None:
        self.assertFalse(self.engine.publish("-bad", OBS, "ingest"))
        self.assertFalse(self.engine.publish(STREAM, OBS, "other"))
        self.assertEqual(self.authorizer.calls, [])
        for key in ("", "fixture-unknown", CONTROLLER):
            with self.subTest(key=key):
                self.assertFalse(self.engine.publish(STREAM, key, "ingest"))
        self.assertEqual(self.engine.list(OPERATOR, True), [])

    def test_tier_one_the_first_authorized_publisher_holds_the_stream_while_connected(self) -> None:
        self.assertTrue(self.engine.publish(STREAM, OBS, "ingest", "1"))
        status = self.engine.list(OPERATOR, True)[0]
        self.assertEqual((status.state, status.holder_principal_id, status.input_connected), (wire.LIVE, "principal-obs", True))
        self.assertFalse(self.engine.publish(STREAM, OBS, "ingest", "2"), "a second publisher is refused")
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(CONTROLLER, order())
        self.assertTrue(self.engine.publish_done(STREAM, "ingest", "1"))
        self.assertEqual(self.engine.list(OPERATOR, True), [])
        self.assertTrue(self.engine.apply(CONTROLLER, order())[1])

    def test_while_an_order_is_live_only_its_holder_may_publish(self) -> None:
        self.engine.apply(CONTROLLER, order())
        self.assertFalse(self.engine.publish(STREAM, OBS, "ingest"))
        self.assertEqual(self.audit[-1]["reason"], "stream-claimed")
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "live", "1"))

    def test_a_second_publisher_is_refused_until_the_holder_raises_the_generation(self) -> None:
        self.engine.apply(CONTROLLER, order(1))
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "1"))
        self.assertFalse(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "2"))
        self.engine.apply(CONTROLLER, order(2))
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "3"))
        self.assertIn(("drop", STREAM, "ingest"), self.host.calls)
        self.assertEqual(self.audit[-2]["reason"], "takeover")
        # The displaced publisher's end report does not clear its successor.
        self.assertFalse(self.engine.publish_done(STREAM, "ingest", "1"))
        self.assertTrue(self.engine.get(CONTROLLER, STREAM).input_connected)
        self.assertFalse(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "4"))

    def test_a_takeover_principal_may_displace_a_publisher_and_a_failed_drop_is_audited(self) -> None:
        self.assertTrue(self.engine.publish(STREAM, OBS, "ingest", "1"))
        self.host.fail_drop = OSError("nginx control unavailable")
        self.assertTrue(self.engine.publish(STREAM, OPERATOR, "ingest", "2"))
        self.assertIn("drop-publisher", [entry["action"] for entry in self.audit])
        self.assertEqual(self.engine.list(OPERATOR, True)[0].holder_principal_id, "principal-obs")

    def test_an_unreachable_authorizer_refuses_a_takeover_publish(self) -> None:
        self.assertTrue(self.engine.publish(STREAM, OBS, "ingest", "1"))
        real = self.authorizer.authorize

        def flaky(token, permission):
            if permission == runtime.TAKEOVER:
                raise PompeiiUnavailable("down")
            return real(token, permission)

        self.authorizer.authorize = flaky
        self.assertFalse(self.engine.publish(STREAM, LEGACY, "ingest", "2"))

    def test_publish_done_names_its_publisher(self) -> None:
        self.assertFalse(self.engine.publish_done(STREAM, "ingest"))
        self.engine.apply(CONTROLLER, order())
        self.assertFalse(self.engine.publish_done(STREAM, "ingest"))
        self.assertTrue(self.engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", ""))
        self.assertFalse(self.engine.publish_done(STREAM, "live"))
        self.assertTrue(self.engine.publish_done(STREAM, "ingest", "any"))
        self.assertEqual(self.engine.get(CONTROLLER, STREAM).state, wire.WAITING_FOR_SIGNAL)

    def test_a_full_runtime_refuses_a_tier_one_publisher(self) -> None:
        engine = self.make_engine(max_streams=1)
        engine.apply(CONTROLLER, order())
        self.assertFalse(engine.publish("stream-b", OBS, "ingest"))
        self.assertEqual(self.audit[-1]["reason"], "capacity")

    def test_keys_never_appear_in_logs_or_status(self) -> None:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            engine = self.make_engine(audit=runtime.print_audit)
            engine.apply(CONTROLLER, order())
            engine.publish(STREAM, PUBLISHING_CONTROLLER, "ingest", "1")
            engine.publish(STREAM, OBS, "ingest", "2")
            listed = engine.list(OPERATOR, True)
        text = printed.getvalue() + repr(listed) + repr(order()) + repr(ResolvedOutput("a", "rtmp://x/k"))
        self.assertIn('"principal_id":"principal-controller"', printed.getvalue())
        for secret in (SENTINEL_KEY, "copa-pat-secret", CONTROLLER, OBS, PUBLISHING_CONTROLLER, "rtmp://x/k"):
            self.assertNotIn(secret, text)


class LegacyAdapterTest(EngineCase):
    """#50-5: /v1/programs calls hold their stream as principal legacy-alana."""

    def test_a_legacy_stream_is_listed_with_legacy_alana_and_another_principal_is_refused(self) -> None:
        self.engine.legacy_claim(STREAM)
        self.host.legacy = {STREAM: (wire.LIVE, True)}
        self.host.states = {STREAM: {"dest-a": (wire.LIVE, "")}}
        listed = self.engine.list(OPERATOR, True)
        self.assertEqual([(item.stream_id, item.holder_principal_id, item.state) for item in listed],
                         [(STREAM, "legacy-alana", wire.LIVE)])
        self.assertEqual(listed[0].outputs, (wire.TargetStatus("dest-a", wire.LIVE, ""),))
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(CONTROLLER, order())
        self.assertEqual([item.stream_id for item in self.engine.list(LEGACY, False)], [STREAM])
        self.assertTrue(self.engine.publish(STREAM, LEGACY, "live", "1"))
        self.assertFalse(self.engine.publish(STREAM, OBS, "ingest", "2"))

    def test_a_started_legacy_session_keeps_its_claim_past_the_lease_and_a_stopped_one_lapses(self) -> None:
        self.engine.legacy_claim(STREAM)
        self.host.legacy = {STREAM: (wire.LIVE, True)}
        self.clock.advance(runtime.LEGACY_LEASE_SECONDS + 1)
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.apply(CONTROLLER, order())
        self.host.legacy = {STREAM: (wire.ACCEPTED, False)}
        status, created = self.engine.apply(CONTROLLER, order())
        self.assertTrue(created)
        self.assertEqual(status.holder_principal_id, "principal-controller")
        with self.refused("FAILED_PRECONDITION", "stream-claimed"):
            self.engine.legacy_claim(STREAM)

    def test_a_takeover_stop_ends_the_legacy_session(self) -> None:
        self.engine.legacy_claim(STREAM)
        self.engine.stop(OPERATOR, STREAM, 0)
        self.assertEqual(self.host.calls, [("stop", STREAM)])
        self.engine.legacy_claim(STREAM)
        self.engine.legacy_claim(STREAM)

    def test_the_legacy_adapter_respects_capacity(self) -> None:
        engine = self.make_engine(max_streams=1)
        engine.apply(CONTROLLER, order())
        with self.refused("RESOURCE_EXHAUSTED", "capacity"):
            engine.legacy_claim("program-b")


class HelperTest(unittest.TestCase):
    def test_compose_url_appends_the_key_by_scheme(self) -> None:
        self.assertEqual(runtime.compose_url("rtmp://h/live/", "a+b/c"), "rtmp://h/live/a%2Bb%2Fc")
        self.assertEqual(runtime.compose_url("srt://h:9000", "pass/word"), "srt://h:9000?passphrase=pass%2Fword")
        self.assertEqual(runtime.compose_url("srt://h:9000?streamid=x", "p"), "srt://h:9000?streamid=x&passphrase=p")
        self.assertEqual(runtime.compose_url("rtmp://h/live", None), "rtmp://h/live")

    def test_compose_url_turns_a_condell_pat_into_the_condell_stream_key(self) -> None:
        # condell#1: a condell service admits `<streamId>?key=<PAT>`; platform keys stay a path segment.
        self.assertEqual(
            runtime.compose_url("rtmp://192.168.0.99:1935/live/", "pmp_pat_Ab_1", "modoitaliano.tv"),
            "rtmp://192.168.0.99:1935/live/modoitaliano.tv?key=pmp_pat_Ab_1",
        )
        self.assertEqual(runtime.compose_url("rtmp://h/live", "pmp_pat_x"), "rtmp://h/live/pmp_pat_x")
        self.assertEqual(runtime.compose_url("rtmp://h/live", "yt-key", "s"), "rtmp://h/live/yt-key")
        for key in ("", "x" * 513, "tab\tkey", "new\nline"):
            with self.subTest(key=key), self.assertRaises(DestinationError):
                runtime.compose_url("rtmp://h/live", key)

    def test_key_ref_resolution_reads_the_named_field_or_stream_key(self) -> None:
        provider = MagicMock()
        provider.current.return_value = {"streamKey": "k1", "pat": "k2", "bad": 3}
        resolve = runtime.key_ref_resolver(lambda: provider)
        self.assertEqual(resolve(SecretRef("aws-secretsmanager", "s")), "k1")
        self.assertEqual(resolve(SecretRef("aws-secretsmanager", "s", "pat")), "k2")
        with self.assertRaises(DestinationError):
            resolve(SecretRef("aws-secretsmanager", "s", "bad"))
        provider.current.assert_called_with("s")

    def test_small_helpers(self) -> None:
        self.assertEqual(runtime.output_state("relaying"), wire.LIVE)
        self.assertEqual(runtime.output_state("filler"), wire.STANDBY)
        self.assertEqual(runtime.output_state("mystery"), wire.ACCEPTED)
        self.assertEqual(runtime.safe_reason(DestinationError("secret_unavailable"), "x"), "secret_unavailable")
        self.assertEqual(runtime.safe_reason(DestinationError("Not Safe!"), "x"), "x")
        self.assertEqual(runtime.safe_reason(ValueError("v"), "x"), "x")
        self.assertEqual(runtime.iso(0), "1970-01-01T00:00:00Z")
        self.assertEqual(runtime.bearer_token([("x-other", "1"), ("Authorization", "Bearer  tok ")]), "tok")
        self.assertEqual(runtime.bearer_token([("authorization", "Basic abc"), ("authorization", b"Bearer x")]), "")
        self.assertEqual(ControlError("NOT_FOUND").message, "not found")


# --- wire ---------------------------------------------------------------------

class WireTest(unittest.TestCase):
    def test_field_numbers_match_the_pinned_contract(self) -> None:
        self.assertEqual(wire.encode_get_request("ab"), b"\x0a\x02ab")
        self.assertEqual(wire.encode_list_request(True), b"\x08\x01")
        self.assertEqual(wire.encode_list_request(False), b"")
        self.assertEqual(wire.encode_stop_request("s", 7), b"\x0a\x01s\x10\x07")
        minimal = Order("s", wire.DISTRIBUTE, 1, 30, "distribute", (Target("t", "u"),))
        self.assertEqual(
            wire.encode_order(minimal),
            b"\x0a\x01s" b"\x10\x02" b"\x18\x01" b"\x20\x1e" b"\x2a\x06\x0a\x01t\x12\x01u" b"\x5a\x00",
        )
        self.assertEqual(wire.encode_target(Target("t", "u", "k")), b"\x0a\x01t\x12\x01u\x1a\x01k")
        self.assertEqual(
            wire.encode_target(Target("t", "u", key_ref=SecretRef("p", "s", "f"))),
            b"\x0a\x01t\x12\x01u\x22\x09\x0a\x01p\x12\x01s\x1a\x01f",
        )
        status = wire.StreamStatus("s", 2, wire.LIVE, "h", "e", "p", True, "i", (wire.TargetStatus("t", wire.FAILED, "x"),))
        self.assertEqual(
            wire.encode_stream_status(status),
            b"\x0a\x01s\x10\x02\x18\x03\x22\x01h\x2a\x01e\x32\x01p\x38\x01\x42\x01i\x4a\x08\x0a\x01t\x10\x05\x1a\x01x",
        )

    def test_orders_round_trip_including_every_optional_part(self) -> None:
        full = order(9, fallback=Fallback("https://f/a", "ab"), labels=(("a", "1"), ("b", "2")))
        self.assertEqual(wire.decode_apply_request(wire.encode_apply_request(full)), full)
        for spec in ("deliver", "render", ""):
            with self.subTest(spec=spec):
                item = Order("s", wire.RENDER, 0, 30, spec)
                self.assertEqual(wire.decode_order(wire.encode_order(item)), item)
        negative = Order("s", wire.DISTRIBUTE, -1, 30, "distribute")
        self.assertEqual(wire.decode_order(wire.encode_order(negative)).generation, -1)
        self.assertNotIn(SENTINEL_KEY, repr(full))

    def test_requests_and_responses_round_trip(self) -> None:
        self.assertEqual(wire.decode_get_request(wire.encode_get_request("x")), "x")
        self.assertTrue(wire.decode_list_request(wire.encode_list_request(True)))
        self.assertEqual(wire.decode_stop_request(wire.encode_stop_request("x", 3)), ("x", 3))
        statuses = (wire.StreamStatus("a", 1, wire.LIVE, outputs=(wire.TargetStatus("t", 3, ""),)), wire.StreamStatus("b"))
        self.assertEqual(wire.decode_list_response(wire.encode_list_response(statuses)), statuses)
        self.assertEqual(wire.decode_stream_status(wire.encode_stream_status(statuses[0])), statuses[0])
        capabilities = wire.Capabilities("condell/v1", (2, 1), "croccante", "v", 16, "rtmp://h/ingest", ("rtmp", "srt"))
        self.assertEqual(wire.decode_capabilities(wire.encode_capabilities(capabilities)), capabilities)
        packed = b"\x12\x02\x02\x01"
        self.assertEqual(wire.decode_capabilities(packed).roles, (2, 1))

    def test_malformed_messages_raise_wire_error(self) -> None:
        bad = (
            b"\x80",                        # truncated varint
            b"\xff" * 11,                   # oversized varint
            b"\x00\x01",                    # field number zero
            b"\x0a\x05ab",                  # truncated length-delimited
            b"\x09\x00",                    # truncated fixed64
            b"\x0d\x00",                    # truncated fixed32
            b"\x0b",                        # start-group wire type
        )
        for data in bad:
            with self.subTest(data=data), self.assertRaises(wire.WireError):
                wire.parse(data)
        self.assertEqual(wire.parse(b"\x09" + b"\x00" * 8 + b"\x15" + b"\x00" * 4), {1: [None], 2: [None]})
        with self.assertRaises(wire.WireError):
            wire.decode_apply_request(b"")
        with self.assertRaises(wire.WireError):
            wire.decode_get_request(b"\x08\x01")        # stream_id as a varint
        with self.assertRaises(wire.WireError):
            wire.decode_get_request(b"\x0a\x01\xff")    # not UTF-8
        with self.assertRaises(wire.WireError):
            wire.decode_list_response(b"\x08\x01")      # streams as a varint
        # key and key_ref together: a well-formed target that the oneof forbids.
        with self.assertRaisesRegex(wire.WireError, "both key and key_ref"):
            wire.decode_order(b"\x2a\x05\x1a\x01k\x22\x00")

    def test_status_details_carry_the_error_info_reason(self) -> None:
        details = wire.encode_status_details(9, "stream-claimed", "stream-claimed")
        self.assertEqual(wire.decode_status_reason(details), "stream-claimed")
        self.assertEqual(wire.decode_status_reason(wire.encode_status_details(7, "denied", "")), "")
        other = b"\x1a\x05\x0a\x03abc"
        self.assertEqual(wire.decode_status_reason(other), "")


# --- gRPC surface -----------------------------------------------------------

class Aborted(Exception):
    pass


class FakeContext:
    def __init__(self, token: str = CONTROLLER, raises: bool = True) -> None:
        self.metadata = (("authorization", f"Bearer {token}"),) if token else ()
        self.trailers = ()
        self.aborted = None
        self.raises = raises

    def invocation_metadata(self):
        return self.metadata

    def set_trailing_metadata(self, trailers) -> None:
        self.trailers = trailers

    def abort(self, code, message) -> None:
        self.aborted = (code, message)
        if self.raises:
            raise Aborted(message)


class ServiceTest(EngineCase):
    def setUp(self) -> None:
        super().setUp()
        self.service = runtime.StreamControlService(self.engine)

    def test_every_method_serves_the_engine(self) -> None:
        handlers = self.service.method_handlers()
        self.assertEqual(set(handlers), {"Capabilities", "Apply", "Get", "List", "Stop", "ListRecordings"})
        capabilities = wire.decode_capabilities(handlers["Capabilities"](b"", FakeContext("")))
        self.assertEqual(capabilities.roles, (wire.DISTRIBUTE,))
        applied = wire.decode_stream_status(handlers["Apply"](wire.encode_apply_request(order()), FakeContext()))
        self.assertEqual(applied.holder_principal_id, "principal-controller")
        got = wire.decode_stream_status(handlers["Get"](wire.encode_get_request(STREAM), FakeContext()))
        self.assertEqual(got.stream_id, STREAM)
        listed = wire.decode_list_response(handlers["List"](wire.encode_list_request(True), FakeContext(OPERATOR)))
        self.assertEqual([item.stream_id for item in listed], [STREAM])
        stopped = wire.decode_stream_status(handlers["Stop"](wire.encode_stop_request(STREAM, 1), FakeContext()))
        self.assertEqual(stopped.state, wire.STATE_UNSPECIFIED)

    def test_refusals_abort_with_the_code_and_the_error_info_reason(self) -> None:
        self.engine.apply(CONTROLLER, order())
        context = FakeContext(OTHER)
        with self.assertRaises(Aborted):
            self.service.apply(wire.encode_apply_request(order()), context)
        self.assertEqual(context.aborted, ("FAILED_PRECONDITION", "stream-claimed"))
        name, details = context.trailers[0]
        self.assertEqual(name, "grpc-status-details-bin")
        self.assertEqual(wire.decode_status_reason(details), "stream-claimed")
        context = FakeContext("")
        with self.assertRaises(Aborted):
            self.service.list(b"", context)
        self.assertEqual(context.aborted[0], "UNAUTHENTICATED")

    def test_a_malformed_request_is_invalid_argument(self) -> None:
        context = FakeContext()
        with self.assertRaises(Aborted):
            self.service.apply(b"\x80", context)
        self.assertEqual(context.aborted, ("INVALID_ARGUMENT", "malformed request"))

    def test_an_abort_that_returns_is_a_programming_error(self) -> None:
        with self.assertRaises(AssertionError):
            self.service.get(wire.encode_get_request("missing"), FakeContext(raises=False))


def fake_grpc(bind_result: int = 1) -> types.SimpleNamespace:
    server = MagicMock()
    server.add_insecure_port.return_value = bind_result
    module = types.SimpleNamespace(
        StatusCode=types.SimpleNamespace(NOT_FOUND="code:not-found"),
        server=MagicMock(return_value=server),
        unary_unary_rpc_method_handler=lambda method: ("handler", method),
        unary_stream_rpc_method_handler=lambda method: ("stream-handler", method),
        method_handlers_generic_handler=lambda service, handlers: (service, handlers),
        RpcError=type("RpcError", (Exception,), {}),
    )
    return module


class ServeTest(EngineCase):
    def test_serve_registers_stream_control_and_binds(self) -> None:
        grpc = fake_grpc()
        service = runtime.StreamControlService(self.engine)
        server = runtime.serve(service, "127.0.0.1:50051", grpc_module=grpc)
        server.add_insecure_port.assert_called_once_with("127.0.0.1:50051")
        server.start.assert_called_once_with()
        (generic,), = server.add_generic_rpc_handlers.call_args.args
        self.assertEqual(generic[0], "condell.v1.StreamControl")
        self.assertEqual({name for name, handler in generic[1].items() if handler[0] == "handler"},
                         {"Capabilities", "Apply", "Get", "List", "Stop", "ListRecordings"})
        # The download is the one server-streaming method (croccante#68).
        self.assertEqual({name for name, handler in generic[1].items() if handler[0] == "stream-handler"}, {"ReadRecording"})
        self.assertEqual(service.status_code("NOT_FOUND"), "code:not-found")

    def test_serve_imports_grpc_lazily_and_refuses_a_failed_bind(self) -> None:
        grpc = fake_grpc(bind_result=0)
        with patch.dict(sys.modules, {"grpc": grpc}), self.assertRaises(OSError):
            runtime.serve(runtime.StreamControlService(self.engine), "bad")


# --- deploy gate -----------------------------------------------------------

class GateTest(unittest.TestCase):
    def run_gate(self, *, response=None, error=None, token="admin-pat\n", environ=None):
        grpc = fake_grpc()
        channel = MagicMock()
        grpc.insecure_channel = MagicMock(return_value=channel)
        call = MagicMock()
        if error is not None:
            call.side_effect = error(grpc)
        else:
            call.return_value = response
        channel.unary_unary.return_value = call
        printed = io.StringIO()
        opener = mock_open(read_data=token) if token is not None else MagicMock(side_effect=OSError("missing"))
        with patch("builtins.open", opener), contextlib.redirect_stdout(printed):
            code = condell_gate.main([], grpc_module=grpc, environ=environ or {})
        return code, printed.getvalue().strip(), grpc, channel, call

    def test_the_gate_refuses_while_a_stream_is_live_and_passes_once_idle(self) -> None:
        live = wire.encode_list_response((wire.StreamStatus("b", state=wire.LIVE), wire.StreamStatus("a", state=wire.STANDBY),
                                          wire.StreamStatus("c", state=wire.WAITING_FOR_SIGNAL)))
        code, line, grpc, channel, call = self.run_gate(response=live)
        self.assertEqual((code, line), (3, "on-air:a,b"))
        grpc.insecure_channel.assert_called_once_with("127.0.0.1:50051")
        channel.unary_unary.assert_called_once_with("/condell.v1.StreamControl/List")
        self.assertEqual(call.call_args.args, (b"\x08\x01",))
        self.assertEqual(call.call_args.kwargs["metadata"], (("authorization", "Bearer admin-pat"),))
        channel.close.assert_called_once_with()
        idle = wire.encode_list_response((wire.StreamStatus("c", state=wire.WAITING_FOR_SIGNAL),
                                          wire.StreamStatus("d", state=wire.EXPIRED)))
        self.assertEqual(self.run_gate(response=idle)[:2], (0, "safe"))
        self.assertEqual(self.run_gate(response=b"")[:2], (0, "safe"))

    def test_the_gate_fails_closed_without_an_answer_and_never_prints_the_token(self) -> None:
        def denied(grpc):
            error = grpc.RpcError()
            error.code = lambda: types.SimpleNamespace(name="PERMISSION_DENIED")
            return error

        for kwargs, expected in (
            ({"token": None}, "error:admin-token-missing"),
            ({"token": "  \n"}, "error:admin-token-missing"),
            ({"error": denied}, "error:PERMISSION_DENIED"),
            ({"response": b"\x80"}, "error:undecodable"),
        ):
            with self.subTest(expected=expected):
                code, line, *_ = self.run_gate(**kwargs)
                self.assertEqual((code, line), (2, expected))
                self.assertNotIn("admin-pat", line)

    def test_the_gate_reads_its_target_and_token_file_from_the_environment(self) -> None:
        environ = {"CONDELL_GRPC_BIND": "127.0.0.1:6000", "CONDELL_ADMIN_TOKEN_FILE": "/elsewhere"}
        _code, _line, grpc, *_ = self.run_gate(response=b"", environ=environ)
        grpc.insecure_channel.assert_called_once_with("127.0.0.1:6000")

    def test_running_the_file_imports_grpc_and_exits_with_the_gate_code(self) -> None:
        grpc = fake_grpc()
        grpc.insecure_channel = MagicMock()
        printed = io.StringIO()
        with patch.dict(sys.modules, {"grpc": grpc}), patch("builtins.open", MagicMock(side_effect=OSError)), \
                contextlib.redirect_stdout(printed), self.assertRaises(SystemExit) as raised:
            runpy.run_path(str(ROOT / "condell_gate.py"), run_name="__main__")
        self.assertEqual(raised.exception.code, 2)
        with patch.dict(sys.modules, {"grpc": grpc}), patch("builtins.open", mock_open(read_data="t")), \
                contextlib.redirect_stdout(printed):
            grpc.insecure_channel.return_value.unary_unary.return_value.return_value = b""
            self.assertEqual(condell_gate.main(), 0)


if __name__ == "__main__":
    unittest.main()
