#!/usr/bin/env python3
"""Unit tests for the stateless MCP endpoint.

The official mcp SDK is stubbed through sys.modules: its Tool and
ToolAnnotations models are replaced by small classes with the same
model_dump contract. Pompeii's Authorize is a fake. No socket is opened.
"""

from __future__ import annotations

import contextlib
import importlib
import io
import json
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from mcp_auth import FailureLimiter
from mcp_tools import Readers
from pompeii_client import AuthorizeResult, PompeiiUnavailable

TOKEN = "eyJhbGciOiJSUzI1NiJ9.fictional-id-token.signature"
PERMISSION = "croccante:destinations:read"


class _Model:
    def __init__(self, **fields: object) -> None:
        self._fields = fields

    def model_dump(self, mode: str = "python", exclude_none: bool = False, by_alias: bool = False) -> dict:
        out: dict[str, object] = {}
        for key, value in self._fields.items():
            if exclude_none and value is None:
                continue
            out[key] = value._fields if isinstance(value, _Model) else value
        return out


class _Tool(_Model):
    pass


class _ToolAnnotations(_Model):
    pass


def sdk_stubs() -> dict[str, types.ModuleType]:
    package = types.ModuleType("mcp")
    kinds = types.ModuleType("mcp.types")
    kinds.Tool = _Tool
    kinds.ToolAnnotations = _ToolAnnotations
    kinds.LATEST_PROTOCOL_VERSION = "2025-11-25"
    package.types = kinds
    return {"mcp": package, "mcp.types": kinds}


def load_mcp_server():
    with patch.dict(sys.modules, sdk_stubs()):
        sys.modules.pop("mcp_server", None)
        return importlib.import_module("mcp_server")


mcp_server = load_mcp_server()


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def allowed() -> AuthorizeResult:
    return AuthorizeResult(True, True, "", "sub-1", "", (), (PERMISSION,))


def readers() -> Readers:
    return Readers(
        destinations=lambda: [{"index": 1, "id": "primary", "mode": "relaying", "supervisorHealthy": True, "publisherProcessHealthy": True}],
        as_aired=lambda: {"program-a": {"state": "recording", "segments": 2, "bytes": 10, "recorder_failures": 0}},
        health=lambda: {"programs": [{
            "programId": "program-a",
            "requestedState": "started",
            "actualState": "started",
            "mode": "live",
            "publisherConnected": True,
            "destinations": [{"mode": "relaying"}],
        }]},
    )


class EndpointTest(unittest.TestCase):
    def setUp(self) -> None:
        self.authorize = MagicMock(return_value=allowed())
        self.clock = FakeClock()
        self.endpoint = mcp_server.McpEndpoint(
            authorize=self.authorize,
            readers=readers(),
            server_version="test-build",
            resource_metadata_url="https://croccante.test/.well-known/oauth-protected-resource",
            limiter=FailureLimiter(clock=self.clock),
        )

    def post(self, message=None, *, authorization: str | None = f"Bearer {TOKEN}", peer: str = "203.0.113.10", raw: bytes | None = None):
        body = raw if raw is not None else json.dumps(message if message is not None else {"jsonrpc": "2.0", "id": 1, "method": "ping"}).encode()
        return self.endpoint.handle_post(peer, authorization, body)

    def json_body(self, reply) -> dict:
        return json.loads(reply.body)

    def rpc(self, method: str, params=None, request_id: int = 1) -> dict:
        message = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            message["params"] = params
        reply = self.post(message)
        self.assertEqual(reply.status, 200)
        return self.json_body(reply)

    # --- gate ---------------------------------------------------------------

    def test_no_credential_is_401_with_a_discovery_challenge_and_no_call(self) -> None:
        reply = self.post(authorization=None)
        self.assertEqual(reply.status, 401)
        headers = dict(reply.headers)
        self.assertIn('resource_metadata="https://croccante.test/.well-known/oauth-protected-resource"', headers["WWW-Authenticate"])
        self.authorize.assert_not_called()

    def test_malformed_pat_is_401_and_pompeii_is_never_called(self) -> None:
        reply = self.post(authorization="Bearer pmp_pat_bad")
        self.assertEqual(reply.status, 401)
        self.authorize.assert_not_called()

    def test_deny_is_403_naming_the_read_permission(self) -> None:
        self.authorize.return_value = AuthorizeResult(True, False, "no role", "sub-1", "", (), ())
        reply = self.post()
        self.assertEqual(reply.status, 403)
        document = self.json_body(reply)
        self.assertEqual(document["required_permission"], PERMISSION)
        self.assertNotIn(TOKEN, reply.body.decode())

    def test_pompeii_silence_is_503_with_retry_after_five(self) -> None:
        self.authorize.side_effect = PompeiiUnavailable("timeout")
        reply = self.post()
        self.assertEqual(reply.status, 503)
        self.assertIn(("Retry-After", "5"), reply.headers)

    def test_repeated_failures_are_429_with_retry_after_and_stop_calling_pompeii(self) -> None:
        self.authorize.return_value = AuthorizeResult(False, False, "", "", "", (), ())
        for _ in range(6):
            self.assertEqual(self.post().status, 401)
        calls_before = self.authorize.call_count
        reply = self.post()
        self.assertEqual(reply.status, 429)
        self.assertIn("Retry-After", dict(reply.headers))
        self.assertEqual(self.authorize.call_count, calls_before)

    def test_a_different_peer_is_not_throttled_by_another(self) -> None:
        self.authorize.return_value = AuthorizeResult(False, False, "", "", "", (), ())
        for _ in range(6):
            self.post(peer="203.0.113.20")
        self.assertEqual(self.post(peer="203.0.113.21").status, 401)

    def test_credential_never_appears_in_any_reply_or_output(self) -> None:
        captured = io.StringIO()
        with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
            replies = [
                self.post(),
                self.post(authorization="Bearer pmp_pat_bad"),
            ]
            self.authorize.side_effect = PompeiiUnavailable("boom")
            replies.append(self.post())
        for reply in replies:
            self.assertNotIn(TOKEN, reply.body.decode())
        self.assertNotIn(TOKEN, captured.getvalue())

    def test_default_limiter_is_created_when_none_is_given(self) -> None:
        endpoint = mcp_server.McpEndpoint(
            authorize=self.authorize,
            readers=readers(),
            server_version="v",
            resource_metadata_url="https://croccante.test/x",
        )
        self.assertIsInstance(endpoint.limiter, FailureLimiter)

    # --- JSON-RPC -------------------------------------------------------------

    def test_initialize_echoes_a_supported_version_and_falls_back_otherwise(self) -> None:
        result = self.rpc("initialize", {"protocolVersion": "2025-06-18"})["result"]
        self.assertEqual(result["protocolVersion"], "2025-06-18")
        self.assertEqual(result["serverInfo"], {"name": "croccante", "version": "test-build"})
        self.assertEqual(result["capabilities"], {"tools": {"listChanged": False}})
        self.assertEqual(self.rpc("initialize", {"protocolVersion": "1999-01-01"})["result"]["protocolVersion"], "2025-11-25")
        self.assertEqual(self.rpc("initialize", {"protocolVersion": ["x"]})["result"]["protocolVersion"], "2025-11-25")
        self.assertEqual(self.rpc("initialize")["result"]["protocolVersion"], "2025-11-25")

    def test_notification_is_acknowledged_with_202_and_no_body(self) -> None:
        reply = self.post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.assertEqual(reply.status, 202)
        self.assertEqual(reply.body, b"")

    def test_ping_returns_an_empty_result(self) -> None:
        self.assertEqual(self.rpc("ping")["result"], {})

    def test_tools_list_returns_the_three_read_tools_each_stating_the_permission(self) -> None:
        tools = self.rpc("tools/list")["result"]["tools"]
        self.assertEqual([tool["name"] for tool in tools], ["list_destinations", "get_as_aired", "get_health"])
        for tool in tools:
            with self.subTest(tool=tool["name"]):
                self.assertIn(PERMISSION, tool["description"])
                self.assertTrue(tool["annotations"]["readOnlyHint"])
                self.assertEqual(tool["inputSchema"]["type"], "object")

    def test_tools_call_returns_structured_and_text_content(self) -> None:
        result = self.rpc("tools/call", {"name": "get_health", "arguments": {}})["result"]
        self.assertFalse(result["isError"])
        self.assertEqual(result["structuredContent"]["programs"][0]["health"]["mode"], "live")
        self.assertEqual(json.loads(result["content"][0]["text"]), result["structuredContent"])

    def test_tool_reader_fault_is_reported_as_an_error_result(self) -> None:
        def broken():
            raise RuntimeError("secret detail")

        self.endpoint.readers = Readers(destinations=broken, as_aired=readers().as_aired, health=readers().health)
        result = self.rpc("tools/call", {"name": "list_destinations"})["result"]
        self.assertTrue(result["isError"])
        self.assertNotIn("secret detail", json.dumps(result))

    def test_tool_call_refusals_are_invalid_params(self) -> None:
        cases = [
            {"name": "write_destination"},
            {"name": 7},
            {"name": "get_health", "arguments": {"x": 1}},
            {"name": "get_health", "arguments": ["not", "an", "object"]},
        ]
        for params in cases:
            with self.subTest(params=params):
                error = self.rpc("tools/call", params)["error"]
                self.assertEqual(error["code"], -32602)

    def test_unknown_method_is_method_not_found(self) -> None:
        self.assertEqual(self.rpc("resources/list")["error"]["code"], -32601)

    def test_invalid_params_shape_is_refused(self) -> None:
        self.assertEqual(self.rpc("tools/list", params=["x"])["error"]["code"], -32602)

    def test_malformed_envelopes_are_invalid_requests(self) -> None:
        envelopes = [
            [],
            {"jsonrpc": "1.0", "id": 1, "method": "ping"},
            {"jsonrpc": "2.0", "id": 1},
            {"jsonrpc": "2.0", "id": True, "method": "ping"},
            {"jsonrpc": "2.0", "id": {"nested": 1}, "method": "ping"},
            5,
        ]
        for envelope in envelopes:
            with self.subTest(envelope=envelope):
                reply = self.post(envelope)
                self.assertEqual(reply.status, 200)
                self.assertEqual(self.json_body(reply)["error"]["code"], -32600)

    def test_unparseable_json_is_a_400_parse_error(self) -> None:
        reply = self.post(raw=b"{not json")
        self.assertEqual(reply.status, 400)
        self.assertEqual(self.json_body(reply)["error"]["code"], -32700)

    def test_unknown_notification_is_still_acknowledged(self) -> None:
        self.assertEqual(self.post({"jsonrpc": "2.0", "method": "notifications/unknown"}).status, 202)

    def test_tool_definitions_are_serialized_through_the_sdk_model(self) -> None:
        definition = mcp_server.tool_definition(mcp_server.TOOLS[0])
        self.assertEqual(set(definition), {"name", "title", "description", "inputSchema", "annotations"})
        self.assertEqual(definition["annotations"]["openWorldHint"], False)


if __name__ == "__main__":
    unittest.main()
