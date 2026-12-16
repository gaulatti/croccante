#!/usr/bin/env python3
"""Unit tests for the hand-written Pompeii Authorize client.

grpc is replaced by a fake installed through sys.modules or passed in, so no
channel is ever opened. The wire vectors below are worked out by hand from
pompeii's authorization.proto field numbers.
"""

from __future__ import annotations

import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pompeii_client
from pompeii_client import (
    DEFAULT_ENDPOINT,
    SERVICE_METHOD,
    PompeiiAuthorizer,
    PompeiiUnavailable,
    authorizer_from_environment,
    decode_authorize_response,
    encode_authorize_request,
)


def field(number: int, wire_type: int, payload: bytes) -> bytes:
    return bytes([(number << 3) | wire_type]) + payload


def text_field(number: int, value: str) -> bytes:
    raw = value.encode("utf-8")
    return field(number, 2, bytes([len(raw)]) + raw)


def flag_field(number: int) -> bytes:
    return field(number, 0, b"\x01")


class FakeChannel:
    def __init__(self, reply=b"", error: Exception | None = None) -> None:
        self.reply = reply
        self.error = error
        self.calls: list[tuple[bytes, float]] = []
        self.method: str | None = None
        self.serializer = None

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        self.method = method
        self.serializer = request_serializer

        def call(request, timeout):
            self.calls.append((request, timeout))
            if self.error is not None:
                raise self.error
            return self.reply

        return call


class FakeGrpc:
    def __init__(self, channel: FakeChannel) -> None:
        self.channel = channel
        self.secure: list[tuple[str, object]] = []
        self.insecure: list[str] = []

    def secure_channel(self, endpoint, credentials):
        self.secure.append((endpoint, credentials))
        return self.channel

    def insecure_channel(self, endpoint):
        self.insecure.append(endpoint)
        return self.channel

    def ssl_channel_credentials(self):
        return "ssl-credentials"


class EncodingTest(unittest.TestCase):
    def test_request_vector_includes_team_when_positive(self) -> None:
        # bearer_token "t" (1), permission "p" (2), team_id 300 (3, varint 0xac 0x02)
        self.assertEqual(
            encode_authorize_request("t", "p", 300),
            b"\x0a\x01t\x12\x01p\x18\xac\x02",
        )

    def test_request_omits_zero_team_and_empty_strings(self) -> None:
        self.assertEqual(encode_authorize_request("t", "p"), b"\x0a\x01t\x12\x01p")
        self.assertEqual(encode_authorize_request("", "p"), b"\x12\x01p")

    def test_negative_team_id_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            encode_authorize_request("t", "p", -1)

    def test_multibyte_strings_use_byte_lengths(self) -> None:
        encoded = encode_authorize_request("é", "p")
        self.assertEqual(encoded, b"\x0a\x02\xc3\xa9\x12\x01p")

    def test_large_varint_spans_several_bytes(self) -> None:
        self.assertEqual(pompeii_client._encode_varint(0), b"\x00")
        self.assertEqual(pompeii_client._encode_varint(127), b"\x7f")
        self.assertEqual(pompeii_client._encode_varint(128), b"\x80\x01")


class DecodingTest(unittest.TestCase):
    def test_decodes_all_documented_fields(self) -> None:
        payload = (
            flag_field(1)
            + flag_field(2)
            + text_field(3, "ok")
            + text_field(4, "sub-1")
            + text_field(5, "application:read")
            + text_field(5, "application:write")
            + text_field(6, "viewer")
            + text_field(7, "principal-9")
        )
        result = decode_authorize_response(payload)
        self.assertTrue(result.authenticated)
        self.assertTrue(result.allowed)
        self.assertEqual(result.reason, "ok")
        self.assertEqual(result.subject, "sub-1")
        self.assertEqual(result.effective_permissions, ("application:read", "application:write"))
        self.assertEqual(result.roles, ("viewer",))
        self.assertEqual(result.principal_id, "principal-9")

    def test_empty_reply_is_a_denial_not_an_allowance(self) -> None:
        result = decode_authorize_response(b"")
        self.assertFalse(result.authenticated)
        self.assertFalse(result.allowed)
        self.assertEqual(result.roles, ())
        self.assertEqual(result.principal_id, "")

    def test_unknown_fields_of_every_wire_type_are_skipped(self) -> None:
        payload = (
            field(9, 1, b"\x00" * 8)  # fixed64
            + field(10, 5, b"\x00" * 4)  # fixed32
            + field(11, 0, b"\x05")  # varint
            + field(12, 2, b"\x02hi")  # length-delimited
            + flag_field(2)
        )
        result = decode_authorize_response(payload)
        self.assertTrue(result.allowed)
        self.assertFalse(result.authenticated)

    def test_last_occurrence_of_a_singular_field_wins(self) -> None:
        result = decode_authorize_response(text_field(3, "first") + text_field(3, "second"))
        self.assertEqual(result.reason, "second")

    def test_invalid_utf8_is_replaced_not_raised(self) -> None:
        result = decode_authorize_response(field(3, 2, b"\x01\xff"))
        self.assertEqual(result.reason, "�")

    def test_malformed_replies_raise_unavailable(self) -> None:
        cases = {
            "truncated varint": b"\x08\x80",
            "varint too long": b"\x08" + b"\x80" * 11,
            "field number zero": b"\x00\x01",
            "length beyond end": b"\x1a\x09ab",
            "group wire type": b"\x0b",
            "truncated fixed64": field(9, 1, b"\x00\x00"),
            "truncated fixed32": field(10, 5, b"\x00"),
            "string field with varint": field(3, 0, b"\x01"),
            "bool field with string": field(1, 2, b"\x01x"),
            "repeated field with varint": field(5, 0, b"\x01"),
        }
        for label, payload in cases.items():
            with self.subTest(label=label):
                with self.assertRaises(PompeiiUnavailable):
                    decode_authorize_response(payload)


class AuthorizerTest(unittest.TestCase):
    REPLY = flag_field(1) + flag_field(2) + text_field(4, "sub-1")

    def test_authorize_sends_the_documented_method_and_deadline(self) -> None:
        channel = FakeChannel(self.REPLY)
        authorizer = PompeiiAuthorizer("pompeii.internal:50087", 1.5, grpc_module=FakeGrpc(channel))
        result = authorizer.authorize("id-token", "croccante:destinations:read")
        self.assertTrue(result.allowed)
        self.assertEqual(result.subject, "sub-1")
        self.assertEqual(channel.method, SERVICE_METHOD)
        self.assertEqual(SERVICE_METHOD, "/pompeii.authorization.v1.AuthorizationService/Authorize")
        request, timeout = channel.calls[0]
        self.assertEqual(timeout, 1.5)
        self.assertEqual(request, encode_authorize_request("id-token", "croccante:destinations:read"))

    def test_port_443_uses_tls_and_other_ports_do_not(self) -> None:
        secure_grpc = FakeGrpc(FakeChannel(self.REPLY))
        PompeiiAuthorizer(DEFAULT_ENDPOINT, 2.0, grpc_module=secure_grpc).authorize("t", "p")
        self.assertEqual(secure_grpc.secure, [(DEFAULT_ENDPOINT, "ssl-credentials")])
        self.assertEqual(secure_grpc.insecure, [])

        plain_grpc = FakeGrpc(FakeChannel(self.REPLY))
        PompeiiAuthorizer("pompeii.internal:50087", 2.0, grpc_module=plain_grpc).authorize("t", "p")
        self.assertEqual(plain_grpc.insecure, ["pompeii.internal:50087"])
        self.assertEqual(plain_grpc.secure, [])

    def test_channel_opens_once_and_is_reused(self) -> None:
        grpc = FakeGrpc(FakeChannel(self.REPLY))
        authorizer = PompeiiAuthorizer("pompeii.internal:50087", 2.0, grpc_module=grpc)
        authorizer.authorize("t", "p")
        authorizer.authorize("t", "p")
        self.assertEqual(len(grpc.insecure), 1)
        self.assertEqual(len(grpc.channel.calls), 2)

    def test_transport_failures_become_unavailable_without_leaking_detail(self) -> None:
        class RpcError(Exception):
            pass

        secret_detail = "bearer id-token-value rejected by peer"
        authorizer = PompeiiAuthorizer(
            "pompeii.internal:50087", 2.0, grpc_module=FakeGrpc(FakeChannel(error=RpcError(secret_detail)))
        )
        with self.assertRaises(PompeiiUnavailable) as raised:
            authorizer.authorize("id-token-value", "p")
        self.assertNotIn("id-token-value", str(raised.exception))
        self.assertIn("RpcError", str(raised.exception))

    def test_empty_or_non_bytes_reply_is_unavailable(self) -> None:
        for reply in (None, "text"):
            with self.subTest(reply=reply):
                authorizer = PompeiiAuthorizer("pompeii.internal:50087", 2.0, grpc_module=FakeGrpc(FakeChannel(reply)))
                with self.assertRaises(PompeiiUnavailable):
                    authorizer.authorize("t", "p")

    def test_undecodable_reply_is_unavailable(self) -> None:
        authorizer = PompeiiAuthorizer("pompeii.internal:50087", 2.0, grpc_module=FakeGrpc(FakeChannel(b"\x08\x80")))
        with self.assertRaises(PompeiiUnavailable):
            authorizer.authorize("t", "p")

    def test_timeout_must_be_positive(self) -> None:
        with self.assertRaises(ValueError):
            PompeiiAuthorizer("pompeii.internal:50087", 0)

    def test_grpc_is_imported_lazily_when_not_injected(self) -> None:
        fake = types.ModuleType("grpc")
        channel = FakeChannel(self.REPLY)
        grpc = FakeGrpc(channel)
        fake.secure_channel = grpc.secure_channel
        fake.insecure_channel = grpc.insecure_channel
        fake.ssl_channel_credentials = grpc.ssl_channel_credentials
        with patch.dict(sys.modules, {"grpc": fake}):
            authorizer = PompeiiAuthorizer("pompeii.internal:50087", 2.0)
            self.assertTrue(authorizer.authorize("t", "p").authenticated)
        self.assertEqual(grpc.insecure, ["pompeii.internal:50087"])


class EnvironmentTest(unittest.TestCase):
    def test_defaults_point_at_production_with_the_default_deadline(self) -> None:
        authorizer = authorizer_from_environment({})
        self.assertEqual(authorizer.endpoint, DEFAULT_ENDPOINT)
        self.assertEqual(authorizer.timeout_seconds, 2.0)

    def test_environment_overrides_endpoint_and_deadline(self) -> None:
        authorizer = authorizer_from_environment(
            {"POMPEII_AUTHORIZATION_GRPC_URL": " pompeii.test:50087 ", "POMPEII_AUTHORIZATION_TIMEOUT_MS": "750"}
        )
        self.assertEqual(authorizer.endpoint, "pompeii.test:50087")
        self.assertEqual(authorizer.timeout_seconds, 0.75)

    def test_blank_endpoint_falls_back_to_the_default(self) -> None:
        self.assertEqual(authorizer_from_environment({"POMPEII_AUTHORIZATION_GRPC_URL": "  "}).endpoint, DEFAULT_ENDPOINT)

    def test_defaults_to_the_process_environment(self) -> None:
        with patch.dict(os.environ, {"POMPEII_AUTHORIZATION_TIMEOUT_MS": "500"}, clear=False):
            self.assertEqual(authorizer_from_environment().timeout_seconds, 0.5)

    def test_non_positive_deadline_is_refused(self) -> None:
        with self.assertRaises(ValueError):
            authorizer_from_environment({"POMPEII_AUTHORIZATION_TIMEOUT_MS": "0"})


if __name__ == "__main__":
    unittest.main()
