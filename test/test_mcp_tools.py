#!/usr/bin/env python3
"""Unit tests for the three read-only MCP tools.

The readers are fakes that deliberately carry stream keys, source URLs and
command records. The tests prove none of them reach a tool result.
"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mcp_auth import REQUIRED_PERMISSION
from mcp_tools import HANDLERS, TOOL_NAMES, TOOLS, Readers, call_tool

STREAM_KEY = "fictional-stream-key-XYZ"
SOURCE_URL = "rtmp://127.0.0.1:1935/live/private-stream-name"
DESTINATION_URL = "rtmps://ingest.example/app/fictional-stream-key-XYZ"


def destinations():
    return [
        {
            "index": 1,
            "id": "primary",
            "mode": "relaying",
            "supervisorHealthy": True,
            "publisherProcessHealthy": True,
            "streamKey": STREAM_KEY,
            "url": DESTINATION_URL,
            "programId": "program-a",
        },
        {"index": 2, "id": None, "mode": "backoff", "supervisorHealthy": False, "publisherProcessHealthy": False,
         "programId": "program-a"},
    ]


def capture():
    return {
        "state": "recording",
        "segments": 4,
        "bytes": 2048,
        "recorder_failures": 0,
        "live_source": SOURCE_URL,
        "filler_source": "/var/lib/croccante/fillers/v1/filler.flv",
    }


def health():
    return {
        "programId": "program-a",
        "requestedState": "started",
        "actualState": "started",
        "sessionId": "session-1",
        "mode": "live",
        "publisherConnected": True,
        "destinations": destinations(),
        "destinationConfiguration": {"version": "v1", "selectionHash": "abc", "count": 2},
        "lastCommand": {"id": "cmd-1", "destinationSelectionHash": "abc"},
        "filler": None,
    }


def readers(**overrides) -> Readers:
    values = {
        "destinations": destinations,
        "as_aired": lambda: {"program-a": capture()},
        "health": lambda: {"programs": [health()]},
    }
    values.update(overrides)
    return Readers(**values)


class ToolTableTest(unittest.TestCase):
    def test_exactly_three_read_tools(self) -> None:
        self.assertEqual(TOOL_NAMES, {"list_destinations", "get_as_aired", "get_health"})
        self.assertEqual(len(TOOLS), 3)
        self.assertEqual(set(HANDLERS), TOOL_NAMES)

    def test_each_tool_states_the_read_permission(self) -> None:
        for spec in TOOLS:
            with self.subTest(tool=spec.name):
                self.assertIn(REQUIRED_PERMISSION, spec.description)
        self.assertEqual(REQUIRED_PERMISSION, "croccante:destinations:read")


class ListDestinationsTest(unittest.TestCase):
    def test_returns_health_fields_and_untrusted_identifiers_only(self) -> None:
        outcome = call_tool("list_destinations", readers())
        self.assertTrue(outcome.ok)
        self.assertEqual(
            outcome.payload["destinations"],
            [
                {"programId": "program-a", "index": 1, "mode": "relaying", "supervisorHealthy": True, "publisherProcessHealthy": True},
                {"programId": "program-a", "index": 2, "mode": "backoff", "supervisorHealthy": False, "publisherProcessHealthy": False},
            ],
        )
        self.assertEqual(outcome.payload["untrusted"], {"destinationIds": ["primary"]})

    def test_no_stream_key_or_destination_url_in_any_output(self) -> None:
        outcome = call_tool("list_destinations", readers())
        text = json.dumps(outcome.payload)
        self.assertNotIn(STREAM_KEY, text)
        self.assertNotIn("rtmps://", text)
        self.assertNotIn("streamKey", text)


class AsAiredTest(unittest.TestCase):
    def test_summarizes_counts_without_source_urls(self) -> None:
        outcome = call_tool("get_as_aired", readers())
        self.assertEqual(
            outcome.payload,
            {"captures": [{"programId": "program-a", "capture": {"state": "recording", "segments": 4, "bytes": 2048, "recorderFailures": 0}}]},
        )
        text = json.dumps(outcome.payload)
        self.assertNotIn("private-stream-name", text)
        self.assertNotIn("rtmp://", text)

    def test_missing_fields_take_safe_defaults(self) -> None:
        outcome = call_tool("get_as_aired", readers(as_aired=lambda: {"program-a": {}}))
        self.assertEqual(
            outcome.payload,
            {"captures": [{"programId": "program-a", "capture": {"state": "unavailable", "segments": 0, "bytes": 0, "recorderFailures": 0}}]},
        )


class HealthTest(unittest.TestCase):
    def test_reports_lifecycle_without_the_command_record_or_configuration(self) -> None:
        outcome = call_tool("get_health", readers())
        self.assertEqual(
            outcome.payload,
            {
                "programs": [
                    {
                        "programId": "program-a",
                        "health": {
                            "requestedState": "started",
                            "actualState": "started",
                            "mode": "live",
                            "publisherConnected": True,
                            "destinationModes": ["relaying", "backoff"],
                        },
                    }
                ]
            },
        )
        text = json.dumps(outcome.payload)
        for leaked in (STREAM_KEY, DESTINATION_URL, "cmd-1", "selectionHash", "session-1"):
            self.assertNotIn(leaked, text)


class ToolFaultTest(unittest.TestCase):
    def test_reader_fault_is_a_generic_error_result(self) -> None:
        def broken():
            raise RuntimeError(f"socket said {STREAM_KEY}")

        outcome = call_tool("list_destinations", readers(destinations=broken))
        self.assertFalse(outcome.ok)
        self.assertEqual(outcome.payload, {"error": "tool unavailable"})
        self.assertNotIn(STREAM_KEY, json.dumps(outcome.payload))


if __name__ == "__main__":
    unittest.main()
