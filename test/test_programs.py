#!/usr/bin/env python3
"""Unit tests for the program registry and publish authorization (programs.py).

Every dependency is a fake: the program factory, the token lookup and the
clock. No socket, secret store or file outside a temporary directory is used.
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
    TOKEN_CACHE_SECONDS,
    ProgramError,
    ProgramRegistry,
    PublishAuthorizer,
    maximum_from_environment,
    publish_token_secret_id,
    valid_program_id,
)

TOKEN = "fictional-publish-token-A"


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class ValidProgramIdTest(unittest.TestCase):
    def test_accepts_opaque_identifiers_of_bounded_length(self) -> None:
        for value in ("a", "program-a", "Show_2026.12", "x" * 64):
            with self.subTest(value=value):
                self.assertTrue(valid_program_id(value))

    def test_refuses_paths_urls_whitespace_and_non_strings(self) -> None:
        for value in ("", "../escape", "a/b", "rtmp://x", "a b", ".hidden", "-leading", "x" * 65, None, 7):
            with self.subTest(value=value):
                self.assertFalse(valid_program_id(value))

    def test_secret_identifier_is_derived_only_from_a_valid_program(self) -> None:
        self.assertEqual(publish_token_secret_id("program-a"), "croccante/programs/program-a/publish-token")
        with self.assertRaises(ProgramError) as refused:
            publish_token_secret_id("../program-a")
        self.assertEqual(refused.exception.reason, "invalid_program_id")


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

    def test_items_are_sorted_by_identifier(self) -> None:
        registry = self.registry(16)
        for name in ("zeta", "alpha", "mid"):
            registry.create(name)
        self.assertEqual([name for name, _ in registry.items()], ["alpha", "mid", "zeta"])


class PublishAuthorizerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.known = {"program-a", "program-b"}
        self.lookups: list[str] = []
        self.tokens = {"program-a": TOKEN, "program-b": "fictional-publish-token-B"}
        self.authorizer = PublishAuthorizer(
            is_known=lambda name: name in self.known,
            lookup_token=self.lookup,
            clock=self.clock,
        )

    def lookup(self, program_id: str) -> str:
        self.lookups.append(program_id)
        return self.tokens[program_id]

    def test_admits_a_known_program_with_its_own_token_on_either_application(self) -> None:
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.assertTrue(self.authorizer.authorize("program-a", "live", TOKEN))

    def test_refuses_a_wrong_or_missing_token(self) -> None:
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", "wrong"))
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", ""))
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", TOKEN + "x"))

    def test_a_token_of_another_program_is_refused(self) -> None:
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", self.tokens["program-b"]))

    def test_refuses_an_unknown_program_without_reading_any_secret(self) -> None:
        self.assertFalse(self.authorizer.authorize("program-zz", "ingest", TOKEN))
        self.assertEqual(self.lookups, [])

    def test_refuses_an_application_it_does_not_publish_to(self) -> None:
        for application in ("", "other", "ingest/..", "LIVE"):
            with self.subTest(application=application):
                self.assertFalse(self.authorizer.authorize("program-a", application, TOKEN))

    def test_refuses_an_invalid_program_identifier(self) -> None:
        self.assertFalse(self.authorizer.authorize("../program-a", "ingest", TOKEN))

    def test_the_token_is_cached_for_at_most_sixty_seconds(self) -> None:
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.clock.now += TOKEN_CACHE_SECONDS - 1
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.assertEqual(self.lookups, ["program-a"])
        self.clock.now += 1.5
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.assertEqual(self.lookups, ["program-a", "program-a"])

    def test_a_rotated_token_takes_effect_within_the_cache_window(self) -> None:
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.tokens["program-a"] = "rotated-token"
        # Inside the window the cached value still decides: rotation lands within 60 s.
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.clock.now += TOKEN_CACHE_SECONDS
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", "rotated-token"))

    def test_an_unreadable_secret_refuses_and_is_not_cached(self) -> None:
        def unreadable(program_id: str) -> str:
            raise RuntimeError("secret store unreachable")

        self.authorizer._lookup_token = unreadable
        self.assertFalse(self.authorizer.authorize("program-a", "ingest", TOKEN))
        self.authorizer._lookup_token = self.lookup
        self.assertTrue(self.authorizer.authorize("program-a", "ingest", TOKEN))

    def test_an_empty_or_non_string_secret_refuses(self) -> None:
        for value in ("", None, 17):
            with self.subTest(value=value):
                self.authorizer._cache.clear()
                self.authorizer._lookup_token = lambda program_id, value=value: value
                self.assertFalse(self.authorizer.authorize("program-a", "ingest", ""))
                self.assertFalse(self.authorizer.authorize("program-a", "ingest", str(value)))

    def test_forgetting_a_program_drops_its_cached_token(self) -> None:
        self.authorizer.authorize("program-a", "ingest", TOKEN)
        self.authorizer.forget("program-a")
        self.authorizer.authorize("program-a", "ingest", TOKEN)
        self.assertEqual(self.lookups, ["program-a", "program-a"])

    def test_a_ttl_beyond_the_contract_is_refused(self) -> None:
        with self.assertRaises(ProgramError):
            PublishAuthorizer(is_known=lambda name: True, lookup_token=self.lookup, ttl_seconds=TOKEN_CACHE_SECONDS + 1)


if __name__ == "__main__":
    unittest.main()
