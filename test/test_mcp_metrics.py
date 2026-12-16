#!/usr/bin/env python3
"""Unit tests for the closed-set MCP metrics."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import mcp_metrics
from test_metrics import parse_exposition


class ClosedSetMetricsTest(unittest.TestCase):
    def delta(self, action) -> dict[str, int]:
        before = mcp_metrics.snapshot()
        action()
        after = mcp_metrics.snapshot()
        return {key: after[key] - before[key] for key in after if after[key] != before[key]}

    def test_request_outcomes_count_into_their_own_series(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_request("denied"))
        self.assertEqual(change, {"requests:denied": 1})

    def test_unknown_request_outcome_folds_into_invalid(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_request("bearer-token-123"))
        self.assertEqual(change, {"requests:invalid": 1})

    def test_tool_calls_fold_unknown_names_into_other(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_tool("peer-203.0.113.9", "success"))
        self.assertEqual(change, {"tools:other:success": 1})

    def test_tool_outcome_folds_unknown_values_into_error(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_tool("get_health", "weird"))
        self.assertEqual(change, {"tools:get_health:error": 1})

    def test_oauth_steps_and_outcomes_are_closed(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_oauth("token", "success"))
        self.assertEqual(change, {"oauth:token:success": 1})
        change = self.delta(lambda: mcp_metrics.record_oauth("/oauth/anything", "nope"))
        self.assertEqual(change, {"oauth:discovery:rejected": 1})

    def test_known_tool_names_are_kept(self) -> None:
        change = self.delta(lambda: mcp_metrics.record_tool("list_destinations", "error"))
        self.assertEqual(change, {"tools:list_destinations:error": 1})


class ExpositionTest(unittest.TestCase):
    def test_render_is_valid_exposition_with_one_series_per_closed_value(self) -> None:
        samples = parse_exposition(mcp_metrics.render())
        names = {name for name, _labels, _value in samples}
        self.assertEqual(
            names,
            {"croccante_mcp_requests_total", "croccante_mcp_tool_calls_total", "croccante_mcp_oauth_total"},
        )
        request_series = [labels for name, labels, _ in samples if name == "croccante_mcp_requests_total"]
        self.assertEqual(len(request_series), len(mcp_metrics.REQUEST_OUTCOMES))
        tool_series = [labels for name, labels, _ in samples if name == "croccante_mcp_tool_calls_total"]
        self.assertEqual(len(tool_series), len(mcp_metrics.TOOLS) * len(mcp_metrics.TOOL_OUTCOMES))
        oauth_series = [labels for name, labels, _ in samples if name == "croccante_mcp_oauth_total"]
        self.assertEqual(len(oauth_series), len(mcp_metrics.OAUTH_STEPS) * len(mcp_metrics.OAUTH_OUTCOMES))

    def test_rendered_values_reflect_recorded_counts_and_no_identity(self) -> None:
        mcp_metrics.record_request("unauthorized")
        text = mcp_metrics.render()
        self.assertIn('croccante_mcp_requests_total{outcome="unauthorized"}', text)
        self.assertNotIn("203.0.113", text)
        self.assertNotIn("pmp_pat_", text)


if __name__ == "__main__":
    unittest.main()
