"""Fakes for the condell tests: an Authorizer built from the condell#1 PAT vectors, a host and a clock.

Not a test module (no ``test_`` prefix). Nothing here opens a socket, a process or a file
other than the vendored vector fixture.
"""

from __future__ import annotations

import json
from pathlib import Path

import condell_wire as wire
from pompeii_client import AuthorizeResult, PompeiiUnavailable

VECTORS = json.loads((Path(__file__).resolve().parent / "fixtures" / "condell" / "pat.json").read_text(encoding="utf-8"))
FIXTURES = {item["id"]: item for item in VECTORS["fixtures"]}
OBS = FIXTURES["obs-publisher"]["token"]
CONTROLLER = FIXTURES["controller"]["token"]
OTHER = FIXTURES["other-controller"]["token"]
OPERATOR = FIXTURES["operator"]["token"]
# Test-only principals beyond the vectors: the legacy adapter's service account, and a controller
# that may also publish (a stream key minted for the holder's own principal).
LEGACY = "fixture-pat-legacy-alana"
PUBLISHING_CONTROLLER = "fixture-pat-publishing-controller"
EXTRA_FIXTURES = [
    {"token": LEGACY, "principal_id": "legacy-alana",
     "permissions": ["condell:stream:publish", "condell:stream:read"]},
    {"token": PUBLISHING_CONTROLLER, "principal_id": "principal-controller",
     "permissions": ["condell:stream:publish"]},
]


class FakeAuthorizer:
    """Answers like the condell-authorizer with fixed principals. ``down`` makes it unreachable."""

    def __init__(self, fixtures: list[dict] | None = None) -> None:
        entries = VECTORS["fixtures"] + EXTRA_FIXTURES if fixtures is None else fixtures
        self.tokens = {item["token"]: item for item in entries}
        self.down = False
        self.calls: list[tuple[str, str]] = []

    def authorize(self, bearer_token: str, permission: str) -> AuthorizeResult:
        self.calls.append((bearer_token, permission))
        if self.down:
            raise PompeiiUnavailable("authorizer-unavailable")
        fixture = self.tokens.get(bearer_token)
        if fixture is None:
            return AuthorizeResult(False, False, "invalid-token", "", "", (), ())
        allowed = permission in fixture["permissions"]
        return AuthorizeResult(
            True, allowed, "allowed" if allowed else "permission-denied", fixture["principal_id"],
            fixture["principal_id"], tuple(fixture.get("roles", ())), tuple(fixture["permissions"]),
        )


class FakeClock:
    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeHost:
    """Records supervisor lifecycle per stream; output states are set by the test."""

    def __init__(self) -> None:
        self.running: dict[str, tuple] = {}
        self.calls: list[tuple] = []
        self.states: dict[str, dict[str, tuple[int, str]]] = {}
        self.legacy: dict[str, tuple[int, bool]] = {}
        self.fail_start: Exception | None = None
        self.fail_update: Exception | None = None
        self.fail_stop: Exception | None = None
        self.fail_drop: Exception | None = None

    def start(self, stream_id, outputs, publisher_application):
        self.calls.append(("start", stream_id, tuple(item.id for item in outputs), publisher_application))
        if self.fail_start is not None:
            raise self.fail_start
        self.running[stream_id] = outputs

    def update(self, stream_id, outputs):
        self.calls.append(("update", stream_id, tuple(item.id for item in outputs)))
        if self.fail_update is not None:
            raise self.fail_update
        self.running[stream_id] = outputs

    def stop(self, stream_id):
        self.calls.append(("stop", stream_id))
        if self.fail_stop is not None:
            raise self.fail_stop
        self.running.pop(stream_id, None)

    def output_states(self, stream_id):
        return self.states.get(stream_id, {})

    def drop_publisher(self, stream_id, application):
        self.calls.append(("drop", stream_id, application))
        if self.fail_drop is not None:
            raise self.fail_drop

    def legacy_state(self, stream_id):
        return self.legacy.get(stream_id, (wire.ACCEPTED, False))
