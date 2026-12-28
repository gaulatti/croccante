#!/usr/bin/env python3
"""Route tests for /mcp and the OAuth sign-in routes inside control-server.py.

control-server.py is loaded with its state, capture, relay and filler modules
replaced by stubs, and the MCP SDK replaced through sys.modules. Requests are
driven through a Handler built without a socket, so this module opens no
socket and reads no file. Pompeii's Authorize is a fake.
"""

from __future__ import annotations

import contextlib
import email.message
import importlib.util
import io
import json
import os
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import pompeii_client
from pompeii_client import AuthorizeResult, PompeiiUnavailable
from test_mcp_server import PERMISSION, sdk_stubs

SERVER_PATH = Path(__file__).resolve().parents[1] / "control-server.py"
TOKEN = "eyJhbGciOiJSUzI1NiJ9.fictional-id-token.signature"
BASE = "https://croccante.test"
COGNITO_AUTHORIZE = "https://auth.example.test/oauth2/authorize"
COGNITO_TOKEN = "https://auth.example.test/oauth2/token"
LOOPBACK = "http://127.0.0.1:53682/callback"
COGNITO_ENV = {
    "MCP_PUBLIC_BASE_URL": BASE,
    "MCP_COGNITO_AUTHORIZE_URL": COGNITO_AUTHORIZE,
    "MCP_COGNITO_TOKEN_URL": COGNITO_TOKEN,
    "MCP_COGNITO_CLIENT_ID": "cognito-client",
}


def stub_modules() -> dict[str, object]:
    def module(name: str, **attributes: object) -> types.ModuleType:
        created = types.ModuleType(name)
        created.__dict__.update(attributes)
        return created

    class DestinationError(Exception):
        reason = "invalid"

    class PreparationError(Exception):
        reason = "invalid"

    stubs: dict[str, object] = {
        "capture_runtime": module(
            "capture_runtime", CaptureRuntime=MagicMock(name="CaptureRuntime"), RETENTION_DAYS=7
        ),
        "destination_runtime": module("destination_runtime", DestinationRuntime=MagicMock(name="DestinationRuntime")),
        "destination_store": module(
            "destination_store",
            DestinationError=DestinationError,
            DestinationSelection=object,
            parse_selection=MagicMock(name="parse_selection"),
            provider_from_environment=MagicMock(name="provider_from_environment"),
            resolve_selection=MagicMock(name="resolve_selection"),
        ),
        "filler_store": module(
            "filler_store",
            FillerStore=MagicMock(name="FillerStore"),
            PreparationError=PreparationError,
            canonical_json=lambda value: json.dumps(value, sort_keys=True, separators=(",", ":")),
            IDENTIFIER=re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$"),
        ),
        "relay_metrics": MagicMock(name="relay_metrics"),
    }
    stubs.update(sdk_stubs())
    return stubs


MCP_PROGRAM = "program-mcp-test"
_STATE_ROOTS: list[tempfile.TemporaryDirectory] = []


def load_control(environment: dict[str, str]):
    # A private state root per load: the one program this harness creates keeps its files here.
    state_root = tempfile.TemporaryDirectory()
    _STATE_ROOTS.append(state_root)
    environment = {"STATE_DIR": state_root.name, "FILLER_STORE_DIR": str(Path(state_root.name) / "fillers"), **environment}
    with patch.dict(os.environ, environment, clear=False):
        with patch.dict(sys.modules, stub_modules()):
            spec = importlib.util.spec_from_file_location("control_server_mcp_under_test", SERVER_PATH)
            module = importlib.util.module_from_spec(spec)
            assert spec.loader is not None
            spec.loader.exec_module(module)
    module.REGISTRY.create(MCP_PROGRAM).capture.snapshot = MagicMock(
        return_value={"state": "recording", "segments": 1, "bytes": 5, "recorder_failures": 0}
    )
    module.relay_metrics.collect.return_value = ""
    module.relay_metrics.render_program_captures.return_value = ""
    return module


class Exchange:
    """One request/response pair against a Handler built without a socket."""

    def __init__(self, control, method: str, path: str, headers: dict[str, str] | None = None, body: bytes = b"",
                 peer: str = "203.0.113.9") -> None:
        self.control = control
        handler = control.Handler.__new__(control.Handler)
        handler.command = method
        handler.path = path
        handler.headers = email.message.Message()
        supplied = {"Content-Length": str(len(body)), **(headers or {})}
        for name, value in supplied.items():
            handler.headers[name] = value
        handler.rfile = io.BytesIO(body)
        handler.wfile = io.BytesIO()
        handler.client_address = (peer, 40000)
        self.status: int | None = None
        self.sent: list[tuple[str, str]] = []

        def send_response(code, message=None):
            self.status = code

        def send_header(name, value):
            self.sent.append((name, value))

        handler.send_response = send_response
        handler.send_header = send_header
        handler.end_headers = lambda: None
        self.handler = handler

    def run(self, authorizer=None) -> "Exchange":
        method = self.handler.command
        with patch.dict(sys.modules, sdk_stubs()):
            if authorizer is None:
                getattr(self.handler, f"do_{method}")()
            else:
                with patch.object(pompeii_client, "authorizer_from_environment", return_value=authorizer):
                    getattr(self.handler, f"do_{method}")()
        return self

    @property
    def header(self) -> dict[str, str]:
        return dict(self.sent)

    @property
    def body(self) -> bytes:
        return self.handler.wfile.getvalue()

    @property
    def json(self):
        return json.loads(self.body)


def fake_authorizer(result: AuthorizeResult | Exception):
    authorize = MagicMock(name="authorize")
    if isinstance(result, Exception):
        authorize.side_effect = result
    else:
        authorize.return_value = result
    return types.SimpleNamespace(authorize=authorize)


ALLOWED = AuthorizeResult(True, True, "", "sub-1", "", (), (PERMISSION,))
MCP_HEADERS = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}


def rpc(method: str, params=None, request_id: int = 1) -> bytes:
    message = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if params is not None:
        message["params"] = params
    return json.dumps(message).encode()


class McpRouteTest(unittest.TestCase):
    def setUp(self) -> None:
        self.control = load_control(COGNITO_ENV)

    def test_missing_credential_is_401_with_the_discovery_challenge(self) -> None:
        authorizer = fake_authorizer(ALLOWED)
        exchange = Exchange(self.control, "POST", "/mcp", {}, rpc("tools/list")).run(authorizer)
        self.assertEqual(exchange.status, 401)
        self.assertIn(f'resource_metadata="{BASE}/.well-known/oauth-protected-resource"', exchange.header["WWW-Authenticate"])
        authorizer.authorize.assert_not_called()

    def test_tools_list_through_the_real_endpoint_with_pompeii_faked(self) -> None:
        authorizer = fake_authorizer(ALLOWED)
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/list")).run(authorizer)
        self.assertEqual(exchange.status, 200)
        names = [tool["name"] for tool in exchange.json["result"]["tools"]]
        self.assertEqual(names, ["list_destinations", "get_as_aired", "get_health"])
        authorizer.authorize.assert_called_once_with(TOKEN, PERMISSION)

    def test_list_destinations_reads_live_state_and_leaks_no_stream_key(self) -> None:
        self.control.destination_state = lambda program: [
            {"index": 1, "id": "primary", "mode": "relaying", "supervisorHealthy": True,
             "publisherProcessHealthy": True, "streamKey": "fictional-key-QQ", "url": "rtmps://x.example/app/fictional-key-QQ"},
        ]
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/call", {"name": "list_destinations"}))
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(exchange.status, 200)
        text = exchange.body.decode()
        self.assertNotIn("fictional-key-QQ", text)
        self.assertNotIn("rtmps://", text)
        self.assertEqual(exchange.json["result"]["structuredContent"]["untrusted"], {"destinationIds": ["primary"]})

    def test_get_as_aired_uses_the_capture_snapshot(self) -> None:
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/call", {"name": "get_as_aired"}))
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(
            exchange.json["result"]["structuredContent"]["captures"],
            [{"programId": MCP_PROGRAM, "capture": {"state": "recording", "segments": 1, "bytes": 5, "recorderFailures": 0}}],
        )

    def test_get_health_reads_current_state(self) -> None:
        self.control.current_state = lambda program: {
            "programId": MCP_PROGRAM, "requestedState": "stopped", "actualState": "stopped", "mode": "idle",
            "publisherConnected": False, "destinations": [], "lastCommand": {"id": "cmd"},
        }
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/call", {"name": "get_health"}))
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(exchange.json["result"]["structuredContent"]["programs"][0]["health"]["mode"], "idle")
        self.assertNotIn("cmd", exchange.body.decode())

    def test_pompeii_silence_is_503_with_retry_after_five(self) -> None:
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/list")).run(
            fake_authorizer(PompeiiUnavailable("timeout"))
        )
        self.assertEqual(exchange.status, 503)
        self.assertEqual(exchange.header["Retry-After"], "5")

    def test_deny_is_403_naming_the_read_permission(self) -> None:
        denied = AuthorizeResult(True, False, "", "sub-1", "", (), ())
        exchange = Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/list")).run(fake_authorizer(denied))
        self.assertEqual(exchange.status, 403)
        self.assertEqual(exchange.json["required_permission"], PERMISSION)

    def test_malformed_pat_never_reaches_pompeii(self) -> None:
        authorizer = fake_authorizer(ALLOWED)
        exchange = Exchange(self.control, "POST", "/mcp", {"Authorization": "Bearer pmp_pat_x"}, rpc("tools/list"))
        exchange.run(authorizer)
        self.assertEqual(exchange.status, 401)
        authorizer.authorize.assert_not_called()

    def test_oversized_body_is_413_and_is_not_read(self) -> None:
        exchange = Exchange(self.control, "POST", "/mcp", {**MCP_HEADERS, "Content-Length": "65537"}, b"x" * 10)
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(exchange.status, 413)
        self.assertEqual(exchange.handler.rfile.tell(), 0)

    def test_non_numeric_content_length_reads_an_empty_body(self) -> None:
        exchange = Exchange(self.control, "POST", "/mcp", {**MCP_HEADERS, "Content-Length": "many"}, rpc("ping"))
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(exchange.status, 400)
        self.assertEqual(exchange.json["error"]["code"], -32700)

    def test_notification_is_202_with_no_body(self) -> None:
        body = json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}).encode()
        exchange = Exchange(self.control, "POST", "/mcp", {**MCP_HEADERS, "Content-Length": str(len(body))}, body)
        exchange.run(fake_authorizer(ALLOWED))
        self.assertEqual(exchange.status, 202)
        self.assertEqual(exchange.body, b"")

    def test_get_on_mcp_is_405_allowing_post(self) -> None:
        exchange = Exchange(self.control, "GET", "/mcp").run()
        self.assertEqual(exchange.status, 405)
        self.assertEqual(exchange.header["Allow"], "POST")

    def test_endpoint_is_built_once_and_reused(self) -> None:
        with patch.dict(sys.modules, sdk_stubs()):
            first = self.control.mcp_endpoint()
            self.assertIs(first, self.control.mcp_endpoint())

    def test_credential_is_not_printed(self) -> None:
        captured = io.StringIO()
        with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
            Exchange(self.control, "POST", "/mcp", MCP_HEADERS, rpc("tools/list")).run(fake_authorizer(ALLOWED))
            Exchange(self.control, "POST", "/mcp", {}, rpc("tools/list")).run(fake_authorizer(ALLOWED))
        self.assertNotIn(TOKEN, captured.getvalue())


class OAuthRouteTest(unittest.TestCase):
    def test_discovery_is_served_without_a_credential(self) -> None:
        control = load_control(COGNITO_ENV)
        exchange = Exchange(control, "GET", "/.well-known/oauth-protected-resource").run()
        self.assertEqual(exchange.status, 200)
        self.assertEqual(exchange.json["resource"], f"{BASE}/mcp")

    def test_register_then_authorize_gives_a_303_to_cognito(self) -> None:
        control = load_control(COGNITO_ENV)
        body = json.dumps({"redirect_uris": [LOOPBACK]}).encode()
        registered = Exchange(control, "POST", "/oauth/register", {"Content-Length": str(len(body))}, body).run()
        self.assertEqual(registered.status, 201)
        client_id = registered.json["client_id"]
        query = f"/oauth/authorize?client_id={client_id}&redirect_uri={LOOPBACK}&response_type=code" \
            "&code_challenge=" + "B" * 43 + "&code_challenge_method=S256&state=s1"
        authorized = Exchange(control, "GET", query).run()
        self.assertEqual(authorized.status, 303)
        self.assertTrue(authorized.header["Location"].startswith(COGNITO_AUTHORIZE + "?"))
        self.assertIn("HttpOnly", authorized.header["Set-Cookie"])

    def test_authorize_without_cognito_configuration_is_503(self) -> None:
        control = load_control({"MCP_PUBLIC_BASE_URL": BASE})
        exchange = Exchange(control, "GET", "/oauth/authorize?client_id=x").run()
        self.assertEqual(exchange.status, 503)

    def test_callback_without_the_binding_cookie_is_400(self) -> None:
        control = load_control(COGNITO_ENV)
        exchange = Exchange(control, "GET", "/oauth/callback?state=none&code=c").run()
        self.assertEqual(exchange.status, 400)

    def test_token_on_get_is_405(self) -> None:
        control = load_control(COGNITO_ENV)
        exchange = Exchange(control, "GET", "/oauth/token").run()
        self.assertEqual(exchange.status, 405)
        self.assertEqual(exchange.header["Allow"], "POST")

    def test_oversized_oauth_body_is_413(self) -> None:
        control = load_control(COGNITO_ENV)
        exchange = Exchange(control, "POST", "/oauth/token", {"Content-Length": "70000"}, b"").run()
        self.assertEqual(exchange.status, 413)

    def test_other_get_paths_still_reach_the_control_routes(self) -> None:
        control = load_control(COGNITO_ENV)
        with patch.object(control, "read_text", return_value=""):
            exchange = Exchange(control, "GET", "/v1/programs/program-mcp-test/on-air").run()
        self.assertEqual(exchange.status, 401)

    def test_other_post_paths_still_reach_the_control_routes(self) -> None:
        control = load_control(COGNITO_ENV)
        with patch.object(control, "read_text", return_value=""):
            exchange = Exchange(control, "POST", "/v1/programs/program-mcp-test/start", {}, b"{}").run()
        self.assertEqual(exchange.status, 401)


class MetricsRouteTest(unittest.TestCase):
    def test_metrics_include_the_closed_mcp_series(self) -> None:
        control = load_control(COGNITO_ENV)
        with patch.object(control, "read_text", return_value="private-token"):
            exchange = Exchange(control, "GET", "/metrics", {"Authorization": "Bearer private-token"}).run()
        self.assertEqual(exchange.status, 200)
        self.assertIn("croccante_mcp_requests_total", exchange.body.decode())


if __name__ == "__main__":
    unittest.main()
