"""Program registry, per-program paths and RTMP publish authorization.

One Croccante runtime serves many programs. A program is created by the first
authenticated destination or filler PUT for its identifier, and the runtime
refuses to hold more than ``CROCCANTE_MAX_PROGRAMS`` of them. A publisher is
admitted by nginx only when its program is already known and presents that
program's publish token. The token is read from Secrets Manager at most once
per ``TOKEN_CACHE_SECONDS`` and compared in constant time.
"""

from __future__ import annotations

import hmac
import re
import threading
import time
from pathlib import Path
from typing import Callable, Generic, Mapping, TypeVar

PROGRAM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
DEFAULT_MAX_PROGRAMS = 16
MAX_PROGRAMS_CEILING = 64
# Publishers land in `ingest`. `live` is the pre-multi-program application and
# stays accepted for one release, under the same known-program and token rules.
PUBLISH_APPLICATIONS = frozenset({"ingest", "live"})
TOKEN_CACHE_SECONDS = 60.0
PUBLISH_TOKEN_VERSION = "AWSCURRENT"

T = TypeVar("T")


class ProgramError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def valid_program_id(value: object) -> bool:
    return isinstance(value, str) and PROGRAM_ID.fullmatch(value) is not None


def publish_token_secret_id(program_id: str) -> str:
    """The Secrets Manager secret that holds one program's publish token."""

    if not valid_program_id(program_id):
        raise ProgramError("invalid_program_id")
    return f"croccante/programs/{program_id}/publish-token"


def maximum_from_environment(environ: Mapping[str, str]) -> int:
    raw = environ.get("CROCCANTE_MAX_PROGRAMS", "").strip()
    if not raw:
        return DEFAULT_MAX_PROGRAMS
    if not raw.isdigit() or not 1 <= int(raw) <= MAX_PROGRAMS_CEILING:
        raise ProgramError("invalid_max_programs")
    return int(raw)


class ProgramRegistry(Generic[T]):
    """Known programs, keyed by identifier, bounded by a maximum.

    ``factory(program_id, directory)`` builds the runtime for one program and
    owns creating its directory. Creation is idempotent for a known identifier
    and refused, not evicted, once the maximum is reached.
    """

    def __init__(self, state_dir: Path, maximum: int, factory: Callable[[str, Path], T]) -> None:
        if not 1 <= maximum <= MAX_PROGRAMS_CEILING:
            raise ProgramError("invalid_max_programs")
        self.state_dir = state_dir
        self.maximum = maximum
        self._factory = factory
        self._programs: dict[str, T] = {}
        self._lock = threading.RLock()

    @property
    def root(self) -> Path:
        return self.state_dir / "programs"

    def get(self, program_id: str) -> T | None:
        with self._lock:
            return self._programs.get(program_id) if valid_program_id(program_id) else None

    def create(self, program_id: str) -> T:
        if not valid_program_id(program_id):
            raise ProgramError("invalid_program_id")
        with self._lock:
            existing = self._programs.get(program_id)
            if existing is not None:
                return existing
            if len(self._programs) >= self.maximum:
                raise ProgramError("program_limit_reached")
            program = self._factory(program_id, self.root / program_id)
            self._programs[program_id] = program
            return program

    def items(self) -> list[tuple[str, T]]:
        with self._lock:
            return sorted(self._programs.items())

    def __len__(self) -> int:
        with self._lock:
            return len(self._programs)


class PublishAuthorizer:
    """Decides whether nginx may admit one publisher. Fails closed on every doubt."""

    def __init__(
        self,
        *,
        is_known: Callable[[str], bool],
        lookup_token: Callable[[str], str],
        clock: Callable[[], float] = time.monotonic,
        ttl_seconds: float = TOKEN_CACHE_SECONDS,
    ) -> None:
        if not 0 < ttl_seconds <= TOKEN_CACHE_SECONDS:
            raise ProgramError("invalid_token_cache_ttl")
        self._is_known = is_known
        self._lookup_token = lookup_token
        self._clock = clock
        self._ttl = ttl_seconds
        self._cache: dict[str, tuple[float, str]] = {}
        self._lock = threading.Lock()

    def _expected_token(self, program_id: str) -> str | None:
        now = self._clock()
        with self._lock:
            cached = self._cache.get(program_id)
            if cached is not None and now < cached[0]:
                return cached[1]
        try:
            token = self._lookup_token(program_id)
        except Exception:  # noqa: BLE001 - an unreadable secret refuses the publisher
            return None
        if not isinstance(token, str) or not token:
            return None
        with self._lock:
            self._cache[program_id] = (now + self._ttl, token)
        return token

    def authorize(self, name: str, application: str, token: str) -> bool:
        if application not in PUBLISH_APPLICATIONS or not valid_program_id(name):
            return False
        if not token or not self._is_known(name):
            return False
        expected = self._expected_token(name)
        if expected is None:
            return False
        return hmac.compare_digest(token.encode("utf-8"), expected.encode("utf-8"))

    def forget(self, program_id: str) -> None:
        with self._lock:
            self._cache.pop(program_id, None)
