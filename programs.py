"""Stream registry and per-stream paths.

One Croccante runtime serves many streams (programs, in the legacy API). A
stream's runtime is created by its condell order or by the first authenticated
destination or filler PUT of the /v1/programs adapter, and the runtime refuses
to hold more than ``CROCCANTE_MAX_PROGRAMS`` (condell ``maxStreams``) of them.
Publishers are admitted by condell_runtime, by personal access token; there is
no per-program publish secret (croccante#50-2).
"""

from __future__ import annotations

import re
import threading
from pathlib import Path
from typing import Callable, Generic, Mapping, TypeVar

STREAM_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
DEFAULT_MAX_PROGRAMS = 16
MAX_PROGRAMS_CEILING = 64

T = TypeVar("T")


class ProgramError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def valid_program_id(value: object) -> bool:
    return isinstance(value, str) and STREAM_ID_PATTERN.fullmatch(value) is not None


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

    def remove(self, program_id: str) -> T | None:
        """Forget one stream's runtime, freeing its slot. Its directory is the caller's to clean."""
        with self._lock:
            return self._programs.pop(program_id, None)

    def items(self) -> list[tuple[str, T]]:
        with self._lock:
            return sorted(self._programs.items())

    def __len__(self) -> int:
        with self._lock:
            return len(self._programs)
