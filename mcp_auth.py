"""Credential routing and access decisions for the MCP endpoint.

Pure logic: the Pompeii call is an injected ``authorize(token, permission)``
callable, so nothing here opens a socket. A token is never stored in a log
line, a reply or an exception message.

Decision table for POST /mcp:
- no bearer credential                  -> 401, no Pompeii call, counts as a failure
- malformed ``pmp_pat_`` credential     -> 401, no Pompeii call, counts as a failure
- Pompeii does not return a decision    -> 503 with Retry-After: 5, counts as nothing
- Pompeii says not authenticated        -> 401, counts as a failure
- Pompeii says not allowed              -> 403 naming croccante:destinations:read, counts as a failure
- allowed                               -> 200 (the caller proceeds)
More than five failures from one peer within 60 seconds -> 429 with Retry-After.
"""

from __future__ import annotations

import math
import re
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass

from pompeii_client import AuthorizeResult, PompeiiUnavailable

REQUIRED_PERMISSION = "croccante:destinations:read"
PAT_PREFIX = "pmp_pat_"
# A personal access token is the prefix followed by a bounded URL-safe body.
PAT_PATTERN = re.compile(r"pmp_pat_[A-Za-z0-9_-]{32,256}\Z")
UNAVAILABLE_RETRY_AFTER_SECONDS = 5
MAX_FAILURES = 5
FAILURE_WINDOW_SECONDS = 60.0
PEER_CAPACITY = 1000


@dataclass(frozen=True)
class Reply:
    """A transport-neutral HTTP reply. The control server writes it unchanged."""

    status: int
    headers: tuple[tuple[str, str], ...]
    body: bytes


@dataclass(frozen=True)
class AuthDecision:
    status: int
    error: str
    retry_after: int | None
    counts_as_failure: bool


def bearer_token(authorization: str | None) -> str | None:
    """The token from ``Authorization: Bearer <token>``, or None when there is none."""
    if not authorization:
        return None
    scheme, _, value = authorization.strip().partition(" ")
    token = value.strip()
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def credential_shape(token: str) -> str:
    """``pat`` for a well-formed personal access token, ``malformed-pat`` for one that
    only claims the prefix, and ``token`` for anything else (a Cognito ID token)."""
    if token.startswith(PAT_PREFIX):
        return "pat" if PAT_PATTERN.match(token) else "malformed-pat"
    return "token"


Authorize = Callable[[str, str], AuthorizeResult]


def decide(token: str | None, authorize: Authorize) -> AuthDecision:
    if token is None:
        return AuthDecision(401, "unauthorized", None, True)
    if credential_shape(token) == "malformed-pat":
        # Rejected locally: a malformed personal access token never reaches Pompeii.
        return AuthDecision(401, "unauthorized", None, True)
    try:
        result = authorize(token, REQUIRED_PERMISSION)
    except PompeiiUnavailable:
        return AuthDecision(503, "authorization unavailable", UNAVAILABLE_RETRY_AFTER_SECONDS, False)
    if not result.authenticated:
        return AuthDecision(401, "unauthorized", None, True)
    if not result.allowed:
        return AuthDecision(403, "forbidden", None, True)
    return AuthDecision(200, "", None, False)


class FailureLimiter:
    """Sliding-window failure count per peer address. The peer table holds at most
    ``capacity`` addresses; the least recently failing one is dropped first."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        limit: int = MAX_FAILURES,
        window: float = FAILURE_WINDOW_SECONDS,
        capacity: int = PEER_CAPACITY,
    ) -> None:
        self._clock = clock
        self._limit = limit
        self._window = window
        self._capacity = capacity
        self._failures: OrderedDict[str, deque[float]] = OrderedDict()
        self._lock = threading.Lock()

    def _recent(self, peer: str) -> deque[float]:
        now = self._clock()
        entries = self._failures.get(peer, deque())
        while entries and entries[0] <= now - self._window:
            entries.popleft()
        if entries:
            self._failures[peer] = entries
            self._failures.move_to_end(peer)
        else:
            self._failures.pop(peer, None)
        return entries

    def retry_after(self, peer: str) -> int | None:
        """Seconds until this peer may try again, or None when it is not blocked."""
        with self._lock:
            recent = self._recent(peer)
            if len(recent) <= self._limit:
                return None
            # The request becomes allowed once enough failures age out to reach the limit.
            release_at = recent[len(recent) - self._limit - 1] + self._window
            return max(1, math.ceil(release_at - self._clock()))

    def record_failure(self, peer: str) -> None:
        with self._lock:
            recent = self._recent(peer)
            recent.append(self._clock())
            self._failures[peer] = recent
            self._failures.move_to_end(peer)
            while len(self._failures) > self._capacity:
                self._failures.popitem(last=False)

    def __len__(self) -> int:
        with self._lock:
            return len(self._failures)
