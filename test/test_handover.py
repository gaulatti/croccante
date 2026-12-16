#!/usr/bin/env python3
"""Unit tests for the program handover contract (handover.py).

Every dependency is a fake: the filler and secret stores, the runtime, the clock
and the transport. No socket, file, secret provider or process is touched, and
the schema is read as plain text so no optional validator is needed in CI.
"""

from __future__ import annotations

import copy
import json
import re
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import destination_store
import handover
from destination_store import parse_selection
from handover import HandoverError, ProgramBinding

PROGRAM = "program-a"
CONTROL_TOKEN = "fictional-control-token"
HANDOVER_TOKEN = "fictional-handover-token"
NOW = "2026-12-15T10:00:00Z"
SESSION_ID = "6f1c0e2a-9b7d-4c3e-8a51-2d4b9e7f0a11"
SCHEMA_PATH = Path(__file__).resolve().parents[1] / "contracts" / "handover-v1.schema.json"
# Fictional secret material. None of these may reach an exported document or the schema.
SECRET_MATERIAL = ("fictional-stream-key-a", "fictional-passphrase-b", "ingest.example", "rtmp://")

SELECTION = parse_selection({
    "version": "destinations-v1",
    "destinations": [
        {"id": "sink-a", "secretId": "secret-a", "versionId": "version-a"},
        {"id": "sink-b", "secretId": "secret-b", "versionId": "version-b"},
    ],
})
STARTED = ProgramBinding("started", SESSION_ID, "filler-a", SELECTION)
STOPPED = ProgramBinding("stopped", None, None, None)
AUTH = {"Authorization": f"Bearer {CONTROL_TOKEN}", "X-Handover-Token": HANDOVER_TOKEN}


class FakeOps:
    """Records every side effect so tests can assert order and absence."""

    def __init__(
        self,
        *,
        binding: ProgramBinding = STARTED,
        stopped: bool = True,
        fillers: tuple[str, ...] = ("filler-a",),
        secrets: tuple[tuple[str, str], ...] = (("secret-a", "version-a"), ("secret-b", "version-b")),
        outputs_error: Exception | None = None,
        publisher_error: Exception | None = None,
        secret_error: HandoverError | None = None,
    ) -> None:
        self._binding = binding
        self._stopped = stopped
        self.fillers = set(fillers)
        self.secrets = set(secrets)
        self.outputs_error = outputs_error
        self.publisher_error = publisher_error
        self.secret_error = secret_error
        self.calls: list[str] = []

    def binding(self) -> ProgramBinding:
        return self._binding

    def is_stopped(self) -> bool:
        return self._stopped

    def known_filler(self, version: str) -> bool:
        self.calls.append(f"filler:{version}")
        return version in self.fillers

    def known_secret(self, secret_id: str, version_id: str) -> bool:
        self.calls.append(f"secret:{secret_id}:{version_id}")
        if self.secret_error is not None:
            raise self.secret_error
        return (secret_id, version_id) in self.secrets

    def release_outputs(self) -> None:
        self.calls.append("outputs")
        if self.outputs_error is not None:
            raise self.outputs_error

    def release_publisher(self) -> None:
        self.calls.append("publisher")
        if self.publisher_error is not None:
            raise self.publisher_error

    def now(self) -> str:
        return NOW


def import_with(document: object, ops: FakeOps) -> dict[str, object]:
    return handover.import_document(
        document, program_id=PROGRAM, known_filler=ops.known_filler, known_secret=ops.known_secret,
    )


def valid_document() -> dict[str, object]:
    return handover.export_document(PROGRAM, STARTED, NOW)


def schema_property_names(node: object) -> set[str]:
    """Every property name declared anywhere in a JSON schema document."""
    names: set[str] = set()
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "properties" and isinstance(value, dict):
                names |= set(value)
            names |= schema_property_names(value)
    elif isinstance(node, list):
        for value in node:
            names |= schema_property_names(value)
    return names


def document_keys(node: object) -> set[str]:
    names: set[str] = set()
    if isinstance(node, dict):
        for key, value in node.items():
            names.add(key)
            names |= document_keys(value)
    elif isinstance(node, list):
        for value in node:
            names |= document_keys(value)
    return names


class RoundTripTests(unittest.TestCase):
    def test_started_export_imports_to_the_same_document(self) -> None:
        exported = valid_document()

        accepted = import_with(copy.deepcopy(exported), FakeOps())

        self.assertEqual(accepted, exported)

    def test_reexport_after_import_matches_the_original_binding(self) -> None:
        exported = valid_document()
        import_with(copy.deepcopy(exported), FakeOps())

        again = handover.export_document(PROGRAM, STARTED, "2026-12-15T10:05:00Z")

        self.assertEqual({**again, "exportedAt": NOW}, exported)

    def test_stopped_program_round_trips_with_no_bindings(self) -> None:
        exported = handover.export_document(PROGRAM, STOPPED, NOW)

        accepted = import_with(copy.deepcopy(exported), FakeOps(stopped=True))

        self.assertEqual(accepted, exported)
        self.assertEqual(exported["filler"], {"activeVersion": None})
        self.assertEqual(exported["destinations"], {"version": None, "selectionHash": None, "references": []})

    def test_stopped_program_exports_no_bindings_even_if_a_stale_binding_is_present(self) -> None:
        stale = ProgramBinding("stopped", SESSION_ID, "filler-a", SELECTION)

        exported = handover.export_document(PROGRAM, stale, NOW)

        self.assertEqual(exported["filler"], {"activeVersion": None})
        self.assertEqual(exported["destinations"]["references"], [])
        self.assertEqual(exported["session"]["sessionId"], SESSION_ID)

    def test_started_binding_without_filler_or_destinations_cannot_be_exported(self) -> None:
        for binding in (
            ProgramBinding("started", SESSION_ID, None, SELECTION),
            ProgramBinding("started", SESSION_ID, "filler-a", None),
        ):
            with self.subTest(binding=binding):
                with self.assertRaises(HandoverError) as raised:
                    handover.export_document(PROGRAM, binding, NOW)
                self.assertEqual(raised.exception.reason, "incomplete_binding")

    def test_unknown_requested_state_cannot_be_exported(self) -> None:
        with self.assertRaises(HandoverError) as raised:
            handover.export_document(PROGRAM, ProgramBinding("paused", None, None, None), NOW)
        self.assertEqual(raised.exception.reason, "invalid_state")


class ClockFormatTests(unittest.TestCase):
    def test_timestamp_is_utc_with_millisecond_precision(self) -> None:
        moment = datetime(2026, 12, 15, 10, 0, 0, 123456, tzinfo=timezone.utc)

        self.assertEqual(handover.format_timestamp(moment), "2026-12-15T10:00:00.123Z")
        self.assertEqual(handover.format_timestamp(datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)), "2026-12-15T10:00:00.000Z")

    def test_a_microsecond_clock_value_is_refused_and_the_formatted_one_round_trips(self) -> None:
        # Regression: a raw isoformat() clock carries microseconds, which the schema refuses.
        raw_clock = datetime(2026, 12, 15, 10, 0, 0, 123456, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        with self.assertRaises(HandoverError) as raised:
            import_with({**valid_document(), "exportedAt": raw_clock}, FakeOps())
        self.assertEqual(raised.exception.reason, "invalid_document")

        formatted = handover.format_timestamp(datetime(2026, 12, 15, 10, 0, 0, 123456, tzinfo=timezone.utc))
        exported = handover.export_document(PROGRAM, STARTED, formatted)
        self.assertEqual(import_with(copy.deepcopy(exported), FakeOps()), exported)


class ImportRejectionTests(unittest.TestCase):
    def test_unknown_filler_version_is_rejected(self) -> None:
        ops = FakeOps(fillers=("filler-other",))

        with self.assertRaises(HandoverError) as raised:
            import_with(valid_document(), ops)

        self.assertEqual(raised.exception.reason, "unknown_filler_version")

    def test_unknown_secret_version_is_rejected(self) -> None:
        ops = FakeOps(secrets=(("secret-a", "version-a"), ("secret-b", "version-other")))

        with self.assertRaises(HandoverError) as raised:
            import_with(valid_document(), ops)

        self.assertEqual(raised.exception.reason, "unknown_secret_version")

    def test_unavailable_secret_provider_is_reported_not_treated_as_unknown(self) -> None:
        ops = FakeOps(secret_error=HandoverError("secret_unavailable"))

        with self.assertRaises(HandoverError) as raised:
            import_with(valid_document(), ops)

        self.assertEqual(raised.exception.reason, "secret_unavailable")

    def test_each_structural_mutation_is_refused_as_invalid(self) -> None:
        def mutate(document: dict[str, object], path: tuple[str, ...], value: object) -> dict[str, object]:
            copied = copy.deepcopy(document)
            target = copied
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = value
            return copied

        base = valid_document()
        cases = {
            "unknown top-level key": {**base, "extra": "x"},
            "missing session": {k: v for k, v in base.items() if k != "session"},
            "non-object document": ["not", "an", "object"],
            "bad timestamp": mutate(base, ("exportedAt",), "yesterday"),
            "bad requested state": mutate(base, ("session", "requestedState"), "paused"),
            "bad session id": mutate(base, ("session", "sessionId"), "not-a-uuid"),
            "started with no references": mutate(base, ("destinations", "references"), []),
            "reference with a secret field": mutate(
                base, ("destinations", "references"),
                [{"id": "sink-a", "secretId": "secret-a", "versionId": "version-a", "streamKey": "x"}],
            ),
            "references not a list": mutate(base, ("destinations", "references"), {"id": "sink-a"}),
            "bad filler version": mutate(base, ("filler", "activeVersion"), "bad version!"),
            "bad selection version": mutate(base, ("destinations", "version"), "bad version!"),
        }
        for label, document in cases.items():
            with self.subTest(case=label):
                with self.assertRaises(HandoverError) as raised:
                    import_with(document, FakeOps())
                self.assertEqual(raised.exception.reason, "invalid_document")

    def test_a_selection_hash_that_does_not_match_its_references_is_refused(self) -> None:
        document = {**valid_document(), "destinations": {**valid_document()["destinations"], "selectionHash": "0" * 64}}

        with self.assertRaises(HandoverError) as raised:
            import_with(document, FakeOps())

        self.assertEqual(raised.exception.reason, "selection_hash_mismatch")

    def test_unsupported_schema_version_is_refused(self) -> None:
        document = {**valid_document(), "schemaVersion": "handover-v2"}

        with self.assertRaises(HandoverError) as raised:
            import_with(document, FakeOps())

        self.assertEqual(raised.exception.reason, "unsupported_schema_version")

    def test_document_for_another_program_is_refused(self) -> None:
        document = {**valid_document(), "programId": "program-b"}

        with self.assertRaises(HandoverError) as raised:
            import_with(document, FakeOps())

        self.assertEqual(raised.exception.reason, "program_mismatch")

    def test_stopped_document_that_names_a_filler_is_refused(self) -> None:
        document = copy.deepcopy(handover.export_document(PROGRAM, STOPPED, NOW))
        document["filler"]["activeVersion"] = "filler-a"

        with self.assertRaises(HandoverError) as raised:
            import_with(document, FakeOps())

        self.assertEqual(raised.exception.reason, "invalid_document")

    def test_unknown_version_is_checked_before_a_valid_document_is_accepted(self) -> None:
        ops = FakeOps(fillers=())

        with self.assertRaises(HandoverError):
            import_with(valid_document(), ops)

        self.assertNotIn("secret:secret-a:version-a", ops.calls, "filler is checked before secrets")


class ReleaseOrderingTests(unittest.TestCase):
    def test_outputs_are_released_before_the_publisher(self) -> None:
        ops = FakeOps()

        order = handover.release(ops.release_outputs, ops.release_publisher)

        self.assertEqual(ops.calls, ["outputs", "publisher"])
        self.assertEqual(order, ("outputs", "publisher"))

    def test_a_failed_output_release_never_releases_the_publisher(self) -> None:
        ops = FakeOps(outputs_error=RuntimeError("supervisor did not exit"))

        with self.assertRaises(HandoverError) as raised:
            handover.release(ops.release_outputs, ops.release_publisher)

        self.assertEqual(raised.exception.reason, "outputs_release_failed")
        self.assertEqual(ops.calls, ["outputs"])

    def test_a_failed_publisher_release_is_reported_after_outputs(self) -> None:
        ops = FakeOps(publisher_error=OSError("cannot unlink"))

        with self.assertRaises(HandoverError) as raised:
            handover.release(ops.release_outputs, ops.release_publisher)

        self.assertEqual(raised.exception.reason, "publisher_release_failed")
        self.assertEqual(ops.calls, ["outputs", "publisher"])


class AuthorizationTests(unittest.TestCase):
    def test_both_tokens_are_required(self) -> None:
        self.assertTrue(handover.authorized(AUTH, CONTROL_TOKEN, HANDOVER_TOKEN))
        self.assertFalse(handover.authorized({"Authorization": f"Bearer {CONTROL_TOKEN}"}, CONTROL_TOKEN, HANDOVER_TOKEN))
        self.assertFalse(handover.authorized({"X-Handover-Token": HANDOVER_TOKEN}, CONTROL_TOKEN, HANDOVER_TOKEN))
        self.assertFalse(handover.authorized(
            {"Authorization": f"Bearer {CONTROL_TOKEN}", "X-Handover-Token": "wrong"}, CONTROL_TOKEN, HANDOVER_TOKEN,
        ))
        self.assertFalse(handover.authorized(
            {"Authorization": "Bearer wrong", "X-Handover-Token": HANDOVER_TOKEN}, CONTROL_TOKEN, HANDOVER_TOKEN,
        ))

    def test_an_unconfigured_token_disables_the_surface(self) -> None:
        self.assertFalse(handover.authorized(AUTH, CONTROL_TOKEN, ""))
        self.assertFalse(handover.authorized(AUTH, "", HANDOVER_TOKEN))

    def test_non_ascii_header_is_refused_without_raising(self) -> None:
        self.assertFalse(handover.authorized({"Authorization": "Bearer é", "X-Handover-Token": "é"}, CONTROL_TOKEN, HANDOVER_TOKEN))


class RouterTests(unittest.TestCase):
    def setUp(self) -> None:
        for key in handover._COUNTS:
            handover._COUNTS[key] = 0

    def call(self, method: str, path: str, *, headers: dict[str, str] | None = None, body: bytes | None = b"", ops: FakeOps | None = None):
        return handover.handle(
            method, path, AUTH if headers is None else headers, body,
            program_id=PROGRAM, control_token=CONTROL_TOKEN, handover_token=HANDOVER_TOKEN,
            ops=ops or FakeOps(),
        )

    def test_export_returns_the_document(self) -> None:
        status, payload = self.call("GET", "/internal/handover")

        self.assertEqual(status, 200)
        self.assertEqual(payload, valid_document())
        self.assertEqual(handover._COUNTS[("export", "success")], 1)

    def test_export_of_an_inconsistent_binding_is_a_conflict(self) -> None:
        ops = FakeOps(binding=ProgramBinding("started", SESSION_ID, None, SELECTION))

        status, payload = self.call("GET", "/internal/handover", ops=ops)

        self.assertEqual((status, payload), (409, {"error": "incomplete_binding"}))

    def test_missing_or_wrong_credentials_are_unauthorized_for_every_route(self) -> None:
        cases = {
            "no headers": {},
            "control token only": {"Authorization": f"Bearer {CONTROL_TOKEN}"},
            "handover token only": {"X-Handover-Token": HANDOVER_TOKEN},
        }
        for label, headers in cases.items():
            for method, path in (("GET", "/internal/handover"), ("PUT", "/internal/handover"), ("POST", f"/internal/programs/{PROGRAM}/release")):
                with self.subTest(case=label, route=method):
                    ops = FakeOps()
                    status, payload = self.call(method, path, headers=headers, ops=ops)
                    self.assertEqual((status, payload), (401, {"error": "unauthorized"}))
                    self.assertEqual(ops.calls, [], "an unauthorized request touches no state")

    def test_unknown_internal_paths_are_not_found_before_authorization(self) -> None:
        for method, path in (("GET", "/internal/other"), ("POST", "/internal/handover"), ("GET", f"/internal/programs/{PROGRAM}/release")):
            with self.subTest(route=method + " " + path):
                self.assertEqual(self.call(method, path, headers={})[0], 404)

    def test_valid_import_is_accepted_and_returns_the_canonical_document(self) -> None:
        body = json.dumps(valid_document()).encode("utf-8")

        status, payload = self.call("PUT", "/internal/handover", body=body)

        self.assertEqual(status, 200)
        self.assertEqual(payload, {"result": "accepted", "handover": valid_document()})
        self.assertEqual(handover._COUNTS[("import", "success")], 1)

    def test_import_into_a_running_session_is_a_conflict_before_any_version_check(self) -> None:
        ops = FakeOps(stopped=False, fillers=())
        body = json.dumps(valid_document()).encode("utf-8")

        status, payload = self.call("PUT", "/internal/handover", body=body, ops=ops)

        self.assertEqual((status, payload), (409, {"error": "handover import requires a stopped session"}))
        self.assertEqual(ops.calls, [])

    def test_import_failures_map_to_their_status_and_metric_outcome(self) -> None:
        body = json.dumps(valid_document()).encode("utf-8")
        cases = [
            (FakeOps(fillers=()), 422, "unknown_filler_version", "unknown_version"),
            (FakeOps(secrets=()), 422, "unknown_secret_version", "unknown_version"),
            (FakeOps(secret_error=HandoverError("provider_unavailable")), 503, "provider_unavailable", "unavailable"),
        ]
        for ops, status_code, reason, outcome in cases:
            with self.subTest(reason=reason):
                handover._COUNTS[("import", outcome)] = 0
                status, payload = self.call("PUT", "/internal/handover", body=body, ops=ops)
                self.assertEqual((status, payload), (status_code, {"error": reason}))
                self.assertEqual(handover._COUNTS[("import", outcome)], 1)

    def test_import_body_problems_are_refused_before_validation(self) -> None:
        self.assertEqual(self.call("PUT", "/internal/handover", body=None)[0], 413)
        self.assertEqual(self.call("PUT", "/internal/handover", body=b"{not json")[0], 400)
        self.assertEqual(self.call("PUT", "/internal/handover", body=b"")[0], 400)

    def test_release_of_another_program_is_not_found_and_touches_nothing(self) -> None:
        ops = FakeOps()

        status, payload = self.call("POST", "/internal/programs/program-b/release", ops=ops)

        self.assertEqual((status, payload), (404, {"error": "program not found"}))
        self.assertEqual(ops.calls, [])

    def test_release_runs_outputs_then_publisher_and_reports_the_order(self) -> None:
        ops = FakeOps()

        status, payload = self.call("POST", f"/internal/programs/{PROGRAM}/release", ops=ops)

        self.assertEqual((status, payload), (200, {"programId": PROGRAM, "released": ["outputs", "publisher"]}))
        self.assertEqual(ops.calls, ["outputs", "publisher"])
        self.assertEqual(handover._COUNTS[("release", "success")], 1)

    def test_release_with_a_failed_output_stops_before_the_publisher(self) -> None:
        ops = FakeOps(outputs_error=RuntimeError("stuck"))

        status, payload = self.call("POST", f"/internal/programs/{PROGRAM}/release", ops=ops)

        self.assertEqual((status, payload), (503, {"error": "outputs_release_failed"}))
        self.assertEqual(ops.calls, ["outputs"])
        self.assertEqual(handover._COUNTS[("release", "unavailable")], 1)

    def test_route_labels_are_bounded_to_known_routes(self) -> None:
        self.assertEqual(handover.route_label("/internal/handover"), "handover")
        self.assertEqual(handover.route_label(f"/internal/programs/{PROGRAM}/release"), "release")
        self.assertEqual(handover.route_label("/internal/other"), "unknown")
        self.assertTrue(handover.is_internal("/internal/handover"))
        self.assertFalse(handover.is_internal("/v1/programs/x/session"))


class SecretMaterialTests(unittest.TestCase):
    def test_exported_document_carries_no_secret_material(self) -> None:
        serialised = json.dumps(valid_document())

        for secret in SECRET_MATERIAL:
            with self.subTest(secret=secret):
                self.assertNotIn(secret, serialised)

    def test_schema_declares_no_secret_bearing_property(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        forbidden = {"streamKey", "passphrase", "streamId", "host", "port", "url", "scheme", "application", "password", "token"}

        self.assertFalse(schema_property_names(schema) & forbidden)

    def test_schema_matches_the_exported_document_shape(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        document = valid_document()

        self.assertEqual(set(schema["required"]), set(document))
        self.assertEqual(set(schema["properties"]), set(document))
        self.assertEqual(
            set(schema["properties"]["destinations"]["properties"]["references"]["items"]["properties"]),
            {"id", "secretId", "versionId"},
        )
        self.assertLessEqual(document_keys(document), schema_property_names(schema))

    def test_schema_patterns_agree_with_the_module_identifier_rules(self) -> None:
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        defs = schema["$defs"]
        reference = schema["properties"]["destinations"]["properties"]["references"]["items"]["properties"]

        self.assertEqual(defs["fillerVersion"]["pattern"], handover.FILLER_VERSION.pattern)
        self.assertEqual(defs["destinationVersion"]["pattern"], destination_store._VERSION.pattern)
        self.assertEqual(reference["id"]["pattern"], destination_store._ID.pattern)
        self.assertEqual(reference["secretId"]["pattern"], destination_store._SECRET_ID.pattern)
        self.assertEqual(defs["sha256"]["pattern"], handover.SHA256.pattern)
        self.assertEqual(defs["uuid"]["pattern"], handover.UUID.pattern)


class MetricsTests(unittest.TestCase):
    def setUp(self) -> None:
        for key in handover._COUNTS:
            handover._COUNTS[key] = 0

    def test_metrics_render_only_bounded_labels(self) -> None:
        handover.record("export", "success")
        handover.record("release", "unavailable")

        lines = handover.render_metrics().splitlines()

        self.assertEqual(lines[0], "# HELP croccante_handover_total Handover export, import and release outcomes.")
        self.assertEqual(lines[1], "# TYPE croccante_handover_total counter")
        samples = lines[2:]
        self.assertEqual(len(samples), len(handover.OPERATIONS) * len(handover.OUTCOMES))
        pattern = re.compile(r'^croccante_handover_total\{operation="(\w+)",outcome="(\w+)"\} (\d+)$')
        seen = set()
        for line in samples:
            match = pattern.fullmatch(line)
            self.assertIsNotNone(match, line)
            operation, outcome, _value = match.groups()
            self.assertIn(operation, handover.OPERATIONS)
            self.assertIn(outcome, handover.OUTCOMES)
            seen.add((operation, outcome))
        self.assertEqual(len(seen), len(samples))
        self.assertIn('croccante_handover_total{operation="release",outcome="unavailable"} 1', samples)


if __name__ == "__main__":
    unittest.main()


class OutcomeMappingTests(unittest.TestCase):
    def test_reasons_map_to_metric_outcomes(self) -> None:
        self.assertEqual(handover._outcome_for("unknown_filler_version"), "unknown_version")
        self.assertEqual(handover._outcome_for("secret_unavailable"), "unavailable")
        self.assertEqual(handover._outcome_for("publisher_release_failed"), "unavailable")
        self.assertEqual(handover._outcome_for("invalid_document"), "invalid")
