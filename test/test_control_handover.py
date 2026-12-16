#!/usr/bin/env python3
"""In-process tests for the internal handover routes wired into control-server.py.

Same harness as test_control_server.py: the real handler and state machine run in
this process, the outside world is faked (supervisor script, file secret provider).
"""

from __future__ import annotations

import json
import types
import unittest
from unittest.mock import patch

import test_control_server as base
from destination_store import DestinationError
from filler_store import PreparationError

HANDOVER_TOKEN = "fictional-handover-token"


class ControlHandoverTests(base.ControlServerCase):
    def setUp(self) -> None:
        super().setUp()
        handover_file = self.root / "handover-token"
        handover_file.write_text(f"{HANDOVER_TOKEN}\n", encoding="utf-8")
        self.cs.HANDOVER_TOKEN_FILE = str(handover_file)

    def internal(self, method: str, path: str, *, body: object | None = None, raw: bytes | None = None,
                 headers: dict[str, str] | None = None, handover: str | None = HANDOVER_TOKEN):
        supplied = dict(headers or {})
        if handover is not None:
            supplied["X-Handover-Token"] = handover
        return self.call(method, path, body=body, raw=raw, headers=supplied)[:2]

    def started_document(self) -> dict:
        self.prepare_version()
        self.assertEqual(self.start()[0], 200)
        status, document = self.internal("GET", "/internal/handover")
        self.assertEqual(status, 200)
        return document

    def test_unconfigured_or_wrong_handover_token_is_refused(self) -> None:
        self.assertEqual(self.internal("GET", "/internal/handover", handover=None)[0], 401)
        self.assertEqual(self.internal("GET", "/internal/handover", handover="wrong")[0], 401)
        self.cs.HANDOVER_TOKEN_FILE = ""
        self.assertEqual(self.internal("GET", "/internal/handover")[0], 401)

    def test_export_while_stopped_and_started_carries_no_secret_material(self) -> None:
        status, stopped = self.internal("GET", "/internal/handover")
        self.assertEqual((status, stopped["session"]["requestedState"]), (200, "stopped"))
        started = self.started_document()
        self.assertEqual(started["session"]["requestedState"], "started")
        self.assertNotIn("fictional-key-a", json.dumps(started))

    def test_export_then_import_round_trips_through_the_real_stores(self) -> None:
        document = self.started_document()
        self.assertEqual(self.stop()[0], 200)
        status, payload = self.internal("PUT", "/internal/handover", body=document)
        self.assertEqual((status, payload["result"]), (200, "accepted"))

    def test_import_rejects_unknown_filler_and_secret_versions(self) -> None:
        document = self.started_document()
        self.assertEqual(self.stop()[0], 200)
        unknown_filler = json.loads(json.dumps(document))
        unknown_filler["filler"]["activeVersion"] = "missing-version"
        self.assertEqual(self.internal("PUT", "/internal/handover", body=unknown_filler)[0], 422)
        missing = types.SimpleNamespace(get=lambda _secret, _version: (_ for _ in ()).throw(DestinationError("secret_not_found")))
        with patch.object(self.cs, "destination_provider", lambda: missing):
            status, payload = self.internal("PUT", "/internal/handover", body=document)
        self.assertEqual((status, payload["error"]), (422, "unknown_secret_version"))

    def test_import_for_a_new_program_creates_it_and_a_full_runtime_refuses_with_409(self) -> None:
        document = self.started_document()
        self.assertEqual(self.stop()[0], 200)
        document["programId"] = "program-new"
        self.assertIsNone(self.cs.REGISTRY.get("program-new"))
        self.internal("PUT", "/internal/handover?program=program-new", body=document)
        self.assertIsNotNone(self.cs.REGISTRY.get("program-new"))
        for number in range(3, 17):
            self.cs.REGISTRY.create(f"program-{number:02d}")
        document["programId"] = "program-17"
        status, payload = self.internal("PUT", "/internal/handover", body=document)
        self.assertEqual((status, payload), (409, {"error": "program_limit_reached"}))
        self.assertIsNone(self.cs.REGISTRY.get("program-17"))

    def test_import_requires_a_stopped_session(self) -> None:
        document = self.started_document()
        self.assertEqual(self.internal("PUT", "/internal/handover", body=document)[0], 409)

    def test_import_body_limits(self) -> None:
        self.assertEqual(self.internal("PUT", "/internal/handover", raw=b"x" * 70000)[0], 413)
        self.assertEqual(self.internal("PUT", "/internal/handover", raw=b"{}", headers={"Content-Length": "bad"})[0], 400)
        self.assertEqual(self.internal("PUT", "/internal/handover", raw=b"not json")[0], 400)

    def test_negative_content_length_reads_nothing(self) -> None:
        self.assertEqual(self.internal("PUT", "/internal/handover", headers={"Content-Length": "-5"})[0], 400)

    def test_release_goes_outputs_first_and_is_repeatable(self) -> None:
        self.started_document()
        path = f"/internal/programs/{base.PROGRAM}/release"
        status, payload = self.internal("POST", path)
        self.assertEqual((status, payload["released"]), (200, ["outputs", "publisher"]))
        self.assertEqual(self.internal("GET", "/internal/handover")[1]["session"]["requestedState"], "stopped")
        self.assertEqual(self.internal("POST", path)[0], 200)
        self.assertEqual(self.internal("POST", "/internal/programs/other/release")[0], 404)

    def test_filler_and_secret_lookups_map_provider_failures(self) -> None:
        ops = self.cs.ControlHandoverOps(self.program)
        with patch.object(self.program.filler, "ready_for_start", side_effect=PreparationError("x")):
            self.assertFalse(ops.known_filler("v1"))

        def provider(error: Exception):
            def get(_secret: str, _version: str):
                raise error
            return types.SimpleNamespace(get=get)

        with patch.object(self.cs, "destination_provider", lambda: provider(DestinationError("secret_not_found"))):
            self.assertFalse(ops.known_secret("a", "b"))
        with patch.object(self.cs, "destination_provider", lambda: provider(DestinationError("secret_unavailable"))):
            with self.assertRaises(self.cs.HandoverError) as caught:
                ops.known_secret("a", "b")
            self.assertEqual(caught.exception.reason, "secret_unavailable")
        with patch.object(self.cs, "destination_provider", lambda: provider(RuntimeError("boom"))):
            with self.assertRaises(self.cs.HandoverError):
                ops.known_secret("a", "b")


if __name__ == "__main__":
    unittest.main()
