#!/usr/bin/env python3
"""Unit tests for the stream registry (programs.py).

Every dependency is a fake: the program factory. No socket, secret store or
file outside a temporary directory is used. Publish authorization moved to
condell_runtime (PAT through the Authorizer, croccante#50-2); its tests are in
test_condell_unit.py.
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import programs
from programs import (
    DEFAULT_MAX_PROGRAMS,
    MAX_PROGRAMS_CEILING,
    ProgramError,
    ProgramRegistry,
    maximum_from_environment,
    valid_program_id,
)


class ValidProgramIdTest(unittest.TestCase):
    def test_accepts_opaque_identifiers_of_bounded_length(self) -> None:
        for value in ("a", "program-a", "Show_2026.12", "x" * 64):
            with self.subTest(value=value):
                self.assertTrue(valid_program_id(value))

    def test_refuses_paths_urls_whitespace_and_non_strings(self) -> None:
        for value in ("", "../escape", "a/b", "rtmp://x", "a b", ".hidden", "-leading", "x" * 65, None, 7):
            with self.subTest(value=value):
                self.assertFalse(valid_program_id(value))

    def test_no_per_program_publish_secret_remains(self) -> None:
        # croccante#50-2: publishers present a PAT checked through the Authorizer;
        # there is no croccante/programs/<id>/publish-token secret any more.
        for name in ("publish_token_secret_id", "PublishAuthorizer", "TOKEN_CACHE_SECONDS", "PROGRAM_ID"):
            with self.subTest(name=name):
                self.assertFalse(hasattr(programs, name))


class MaximumConfigurationTest(unittest.TestCase):
    def test_defaults_to_sixteen_programs(self) -> None:
        self.assertEqual(DEFAULT_MAX_PROGRAMS, 16)
        self.assertEqual(maximum_from_environment({}), 16)
        self.assertEqual(maximum_from_environment({"CROCCANTE_MAX_PROGRAMS": "  "}), 16)

    def test_accepts_an_explicit_bound_within_the_ceiling(self) -> None:
        self.assertEqual(maximum_from_environment({"CROCCANTE_MAX_PROGRAMS": "4"}), 4)
        self.assertEqual(maximum_from_environment({"CROCCANTE_MAX_PROGRAMS": str(MAX_PROGRAMS_CEILING)}), MAX_PROGRAMS_CEILING)

    def test_refuses_malformed_or_out_of_range_bounds_at_startup(self) -> None:
        for raw in ("0", "-1", "65", "many", "1.5", str(MAX_PROGRAMS_CEILING + 1)):
            with self.subTest(raw=raw), self.assertRaises(ProgramError) as refused:
                maximum_from_environment({"CROCCANTE_MAX_PROGRAMS": raw})
            self.assertEqual(refused.exception.reason, "invalid_max_programs")


class RegistryTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.built: list[tuple[str, Path]] = []

    def factory(self, program_id: str, directory: Path) -> dict[str, object]:
        self.built.append((program_id, directory))
        return {"id": program_id, "directory": directory}

    def registry(self, maximum: int) -> ProgramRegistry:
        return ProgramRegistry(Path(self.temporary.name), maximum, self.factory)

    def test_a_registry_maximum_outside_the_ceiling_is_refused(self) -> None:
        for maximum in (0, MAX_PROGRAMS_CEILING + 1):
            with self.subTest(maximum=maximum), self.assertRaises(ProgramError) as refused:
                self.registry(maximum)
            self.assertEqual(refused.exception.reason, "invalid_max_programs")

    def test_creating_an_invalid_identifier_is_refused(self) -> None:
        with self.assertRaises(ProgramError) as refused:
            self.registry(2).create("../escape")
        self.assertEqual(refused.exception.reason, "invalid_program_id")
        self.assertEqual(self.built, [])

    def test_each_program_lives_under_its_own_directory(self) -> None:
        registry = self.registry(16)
        registry.create("program-a")
        registry.create("program-b")
        self.assertEqual(
            [(name, path) for name, path in self.built],
            [("program-a", Path(self.temporary.name) / "programs" / "program-a"),
             ("program-b", Path(self.temporary.name) / "programs" / "program-b")],
        )

    def test_creation_is_idempotent_for_a_known_program(self) -> None:
        registry = self.registry(16)
        first = registry.create("program-a")
        self.assertIs(registry.create("program-a"), first)
        self.assertEqual(len(self.built), 1)
        self.assertIs(registry.get("program-a"), first)

    def test_unknown_or_invalid_programs_are_never_created_by_lookup(self) -> None:
        registry = self.registry(16)
        self.assertIsNone(registry.get("program-a"))
        self.assertIsNone(registry.get("../program-a"))
        self.assertEqual(len(registry), 0)

    def test_the_seventeenth_program_is_refused_at_the_default_bound(self) -> None:
        registry = self.registry(DEFAULT_MAX_PROGRAMS)
        for number in range(1, DEFAULT_MAX_PROGRAMS + 1):
            registry.create(f"program-{number:02d}")
        with self.assertRaises(ProgramError) as refused:
            registry.create("program-17")
        self.assertEqual(refused.exception.reason, "program_limit_reached")
        self.assertIsNone(registry.get("program-17"))
        self.assertEqual(len(registry), DEFAULT_MAX_PROGRAMS)

    def test_a_refused_program_creates_no_directory(self) -> None:
        registry = self.registry(1)
        registry.create("program-a")
        with self.assertRaises(ProgramError):
            registry.create("program-b")
        self.assertEqual([name for name, _ in self.built], ["program-a"])

    def test_removing_a_stream_frees_its_slot(self) -> None:
        registry = self.registry(1)
        first = registry.create("program-a")
        self.assertIs(registry.remove("program-a"), first)
        self.assertIsNone(registry.remove("program-a"))
        self.assertEqual(len(registry), 0)
        registry.create("program-b")
        self.assertEqual([name for name, _ in registry.items()], ["program-b"])

    def test_items_are_sorted_by_identifier(self) -> None:
        registry = self.registry(16)
        for name in ("zeta", "alpha", "mid"):
            registry.create(name)
        self.assertEqual([name for name, _ in registry.items()], ["alpha", "mid", "zeta"])


if __name__ == "__main__":
    unittest.main()
