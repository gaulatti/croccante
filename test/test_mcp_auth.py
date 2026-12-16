#!/usr/bin/env python3
"""Unit tests for MCP credential routing, access decisions and the failure limiter.

Pompeii's Authorize is a fake callable; nothing here opens a socket.
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mcp_auth import (
    PEER_CAPACITY,
    REQUIRED_PERMISSION,
    FailureLimiter,
    bearer_token,
    credential_shape,
    decide,
)
from pompeii_client import AuthorizeResult, PompeiiUnavailable

GOOD_PAT = "pmp_pat_" + "A" * 40
GOOD_TOKEN = "eyJhbGciOiJSUzI1NiJ9.payload.signature"


def result(authenticated: bool = True, allowed: bool = True) -> AuthorizeResult:
    return AuthorizeResult(
        authenticated=authenticated,
        allowed=allowed,
        reason="",
        subject="sub-1",
        principal_id="",
        roles=(),
        effective_permissions=(),
    )


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class BearerTest(unittest.TestCase):
    def test_extracts_the_token_from_a_bearer_header(self) -> None:
        self.assertEqual(bearer_token("Bearer abc"), "abc")
        self.assertEqual(bearer_token("bearer   abc  "), "abc")

    def test_refuses_missing_wrong_scheme_and_empty_values(self) -> None:
        for header in (None, "", "Basic abc", "Bearer", "Bearer    ", "Token abc"):
            with self.subTest(header=header):
                self.assertIsNone(bearer_token(header))


class ShapeTest(unittest.TestCase):
    def test_well_formed_personal_access_token(self) -> None:
        self.assertEqual(credential_shape(GOOD_PAT), "pat")

    def test_prefix_with_a_bad_body_is_malformed(self) -> None:
        for token in ("pmp_pat_short", "pmp_pat_" + "A" * 40 + " ", "pmp_pat_" + "!" * 40, "pmp_pat_" + "A" * 300):
            with self.subTest(token=token[:12]):
                self.assertEqual(credential_shape(token), "malformed-pat")

    def test_anything_else_is_a_token_for_pompeii_to_judge(self) -> None:
        self.assertEqual(credential_shape(GOOD_TOKEN), "token")


class DecideTest(unittest.TestCase):
    def test_no_credential_is_401_and_makes_no_call(self) -> None:
        authorize = MagicMock()
        decision = decide(None, authorize)
        self.assertEqual((decision.status, decision.error), (401, "unauthorized"))
        self.assertTrue(decision.counts_as_failure)
        authorize.assert_not_called()

    def test_malformed_pat_is_401_and_never_reaches_pompeii(self) -> None:
        authorize = MagicMock()
        decision = decide("pmp_pat_nope", authorize)
        self.assertEqual(decision.status, 401)
        self.assertTrue(decision.counts_as_failure)
        authorize.assert_not_called()

    def test_pompeii_silence_is_503_with_retry_after_five_and_grants_nothing(self) -> None:
        authorize = MagicMock(side_effect=PompeiiUnavailable("no decision"))
        decision = decide(GOOD_TOKEN, authorize)
        self.assertEqual((decision.status, decision.retry_after), (503, 5))
        self.assertFalse(decision.counts_as_failure)

    def test_not_authenticated_is_401(self) -> None:
        decision = decide(GOOD_TOKEN, MagicMock(return_value=result(authenticated=False, allowed=False)))
        self.assertEqual(decision.status, 401)
        self.assertTrue(decision.counts_as_failure)

    def test_authenticated_but_not_allowed_is_403(self) -> None:
        decision = decide(GOOD_PAT, MagicMock(return_value=result(allowed=False)))
        self.assertEqual((decision.status, decision.error), (403, "forbidden"))
        self.assertTrue(decision.counts_as_failure)

    def test_allowed_is_200_and_asks_for_the_read_permission(self) -> None:
        authorize = MagicMock(return_value=result())
        decision = decide(GOOD_TOKEN, authorize)
        self.assertEqual(decision.status, 200)
        self.assertFalse(decision.counts_as_failure)
        authorize.assert_called_once_with(GOOD_TOKEN, REQUIRED_PERMISSION)
        self.assertEqual(REQUIRED_PERMISSION, "croccante:destinations:read")

    def test_decision_text_never_carries_the_token(self) -> None:
        decision = decide(GOOD_TOKEN, MagicMock(return_value=result(allowed=False)))
        self.assertNotIn(GOOD_TOKEN, repr(decision))


class FailureLimiterTest(unittest.TestCase):
    def test_not_blocked_up_to_five_failures_then_blocked(self) -> None:
        clock = FakeClock()
        limiter = FailureLimiter(clock=clock)
        for _ in range(5):
            self.assertIsNone(limiter.retry_after("203.0.113.1"))
            limiter.record_failure("203.0.113.1")
        self.assertIsNone(limiter.retry_after("203.0.113.1"))
        limiter.record_failure("203.0.113.1")
        self.assertEqual(limiter.retry_after("203.0.113.1"), 60)

    def test_block_lifts_as_failures_age_out_of_the_window(self) -> None:
        clock = FakeClock()
        limiter = FailureLimiter(clock=clock)
        for second in range(6):
            clock.now = 1000.0 + second * 10
            limiter.record_failure("203.0.113.2")
        clock.now = 1050.0
        self.assertEqual(limiter.retry_after("203.0.113.2"), 10)
        clock.now = 1060.0
        self.assertIsNone(limiter.retry_after("203.0.113.2"))

    def test_peers_are_counted_separately(self) -> None:
        limiter = FailureLimiter(clock=FakeClock())
        for _ in range(6):
            limiter.record_failure("203.0.113.3")
        self.assertIsNotNone(limiter.retry_after("203.0.113.3"))
        self.assertIsNone(limiter.retry_after("203.0.113.4"))

    def test_a_peer_with_no_recent_failures_is_dropped_from_the_table(self) -> None:
        clock = FakeClock()
        limiter = FailureLimiter(clock=clock)
        limiter.record_failure("203.0.113.5")
        self.assertEqual(len(limiter), 1)
        clock.now += 61
        self.assertIsNone(limiter.retry_after("203.0.113.5"))
        self.assertEqual(len(limiter), 0)

    def test_peer_table_is_capped_at_one_thousand_and_drops_the_oldest(self) -> None:
        limiter = FailureLimiter(clock=FakeClock())
        self.assertEqual(PEER_CAPACITY, 1000)
        for index in range(1001):
            limiter.record_failure(f"198.51.100.{index}")
        self.assertEqual(len(limiter), 1000)
        self.assertEqual(limiter._failures.get("198.51.100.0"), None)
        self.assertIn("198.51.100.1000", limiter._failures)

    def test_small_capacity_is_honoured(self) -> None:
        limiter = FailureLimiter(clock=FakeClock(), capacity=2)
        for peer in ("a", "b", "c"):
            limiter.record_failure(peer)
        self.assertEqual(len(limiter), 2)

    def test_retry_after_is_at_least_one_second(self) -> None:
        clock = FakeClock()
        limiter = FailureLimiter(clock=clock)
        for _ in range(6):
            limiter.record_failure("203.0.113.6")
        clock.now += 59.9
        self.assertEqual(limiter.retry_after("203.0.113.6"), 1)


if __name__ == "__main__":
    unittest.main()
