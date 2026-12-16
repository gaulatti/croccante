#!/usr/bin/env python3
"""Unit tests for the OAuth sign-in proxy.

Cognito is a fake exchange; the urllib opener is a fake too, so no request
leaves the process. The clock is injected so expiry is exercised exactly.
"""

from __future__ import annotations

import io
import json
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlencode, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import mcp_oauth
from mcp_oauth import (
    BINDING_COOKIE,
    CODE_TTL_SECONDS,
    PENDING_TTL_SECONDS,
    STORE_CAPACITY,
    BoundedStore,
    CognitoConfig,
    CognitoRejected,
    CognitoUnavailable,
    OAuthProxy,
    handles,
    make_cognito_exchange,
    parse_cookies,
    redirect_allowed,
    s256,
)

BASE = "https://croccante.test"
COGNITO = CognitoConfig(
    authorize_url="https://auth.example.test/oauth2/authorize",
    token_url="https://auth.example.test/oauth2/token",
    client_id="cognito-client",
)
LOOPBACK = "http://127.0.0.1:53682/callback"
CLIENT_VERIFIER = "c" * 43  # a client-held PKCE verifier, 43 characters
CLIENT_CHALLENGE = s256(CLIENT_VERIFIER)


class FakeClock:
    def __init__(self) -> None:
        self.now = 5000.0

    def __call__(self) -> float:
        return self.now


class Sequence:
    """Deterministic stand-in for secrets.token_urlsafe: unique, stable, readable."""

    def __init__(self) -> None:
        self.count = 0

    def __call__(self, nbytes: int) -> str:
        self.count += 1
        return f"tok{self.count:04d}".ljust(nbytes, "x")


class FakeExchange:
    def __init__(self, token: str = "id-token-1", error: Exception | None = None) -> None:
        self.token = token
        self.error = error
        self.calls: list[tuple[str, str, str]] = []

    def __call__(self, code: str, verifier: str, redirect_uri: str) -> str:
        self.calls.append((code, verifier, redirect_uri))
        if self.error is not None:
            raise self.error
        return self.token


class OAuthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.exchange = FakeExchange()
        self.proxy = OAuthProxy(
            public_base_url=BASE + "/",
            cognito=COGNITO,
            exchange=self.exchange,
            clock=self.clock,
            random_token=Sequence(),
        )

    def call(self, method, path, query=None, headers=None, body=b""):
        return self.proxy.handle(method, path, query or {}, headers or {}, body)

    def register(self, uris=(LOOPBACK,)) -> str:
        reply = self.call("POST", "/oauth/register", body=json.dumps({"redirect_uris": list(uris)}).encode())
        self.assertEqual(reply.status, 201)
        return json.loads(reply.body)["client_id"]

    def authorize_query(self, client_id: str, **overrides) -> dict[str, str]:
        query = {
            "client_id": client_id,
            "redirect_uri": LOOPBACK,
            "response_type": "code",
            "code_challenge": CLIENT_CHALLENGE,
            "code_challenge_method": "S256",
            "state": "client-state-1",
        }
        query.update(overrides)
        return query

    def start_sign_in(self, client_id: str | None = None):
        client_id = client_id or self.register()
        reply = self.call("GET", "/oauth/authorize", self.authorize_query(client_id))
        self.assertEqual(reply.status, 303)
        location = dict(reply.headers)["Location"]
        cookie = dict(reply.headers)["Set-Cookie"]
        sign_in_state = parse_qs(urlsplit(location).query)["state"][0]
        binding = cookie.split(";", 1)[0].split("=", 1)[1]
        return reply, location, sign_in_state, binding

    def callback(self, sign_in_state: str, binding: str | None, code: str = "cognito-code-1"):
        headers = {"Cookie": f"{BINDING_COOKIE}={binding}"} if binding is not None else {}
        return self.call("GET", "/oauth/callback", {"state": sign_in_state, "code": code}, headers)

    def token(self, code: str, **overrides):
        form = {
            "grant_type": "authorization_code",
            "code": code,
            "code_verifier": CLIENT_VERIFIER,
            "client_id": overrides.pop("client_id", self.client_id),
            "redirect_uri": LOOPBACK,
        }
        form.update(overrides)
        return self.call("POST", "/oauth/token", body=urlencode(form).encode())

    def complete_sign_in(self) -> str:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        reply = self.callback(sign_in_state, binding)
        self.assertEqual(reply.status, 303)
        return parse_qs(urlsplit(dict(reply.headers)["Location"]).query)["code"][0]


class DiscoveryTest(OAuthTest):
    def test_protected_resource_points_at_mcp_and_the_authorization_server(self) -> None:
        reply = self.call("GET", "/.well-known/oauth-protected-resource")
        self.assertEqual(reply.status, 200)
        document = json.loads(reply.body)
        self.assertEqual(document["resource"], f"{BASE}/mcp")
        self.assertEqual(document["authorization_servers"], [BASE])

    def test_authorization_server_metadata_advertises_s256_and_no_client_secret(self) -> None:
        document = json.loads(self.call("GET", "/.well-known/oauth-authorization-server").body)
        self.assertEqual(document["code_challenge_methods_supported"], ["S256"])
        self.assertEqual(document["token_endpoint_auth_methods_supported"], ["none"])
        self.assertEqual(document["registration_endpoint"], f"{BASE}/oauth/register")

    def test_wrong_method_on_a_route_is_405_with_allow(self) -> None:
        reply = self.call("POST", "/.well-known/oauth-protected-resource")
        self.assertEqual(reply.status, 405)
        self.assertEqual(dict(reply.headers)["Allow"], "GET")


class RegisterTest(OAuthTest):
    def test_registers_loopback_and_hosted_callbacks(self) -> None:
        reply = self.call(
            "POST",
            "/oauth/register",
            body=json.dumps({"redirect_uris": [LOOPBACK, "https://claude.ai/api/mcp/auth_callback"]}).encode(),
        )
        self.assertEqual(reply.status, 201)
        document = json.loads(reply.body)
        self.assertEqual(document["token_endpoint_auth_method"], "none")
        self.assertEqual(len(document["client_id"]), 24)

    def test_unlisted_host_is_refused_with_400(self) -> None:
        reply = self.call(
            "POST", "/oauth/register", body=json.dumps({"redirect_uris": ["https://evil.example/cb"]}).encode()
        )
        self.assertEqual(reply.status, 400)
        self.assertEqual(json.loads(reply.body)["error"], "invalid_redirect_uri")

    def test_malformed_metadata_is_refused_with_400(self) -> None:
        bodies = [
            b"not json",
            b"[]",
            b"{}",
            json.dumps({"redirect_uris": []}).encode(),
            json.dumps({"redirect_uris": "http://127.0.0.1/cb"}).encode(),
            json.dumps({"redirect_uris": [LOOPBACK] * 6}).encode(),
            json.dumps({"redirect_uris": [5]}).encode(),
        ]
        for body in bodies:
            with self.subTest(body=body[:30]):
                self.assertEqual(self.call("POST", "/oauth/register", body=body).status, 400)


class AuthorizeTest(OAuthTest):
    def test_loopback_client_gets_303_to_cognito_with_binding_cookie(self) -> None:
        reply, location, sign_in_state, binding = self.start_sign_in()
        self.assertTrue(location.startswith(COGNITO.authorize_url + "?"))
        query = parse_qs(urlsplit(location).query)
        self.assertEqual(query["client_id"], ["cognito-client"])
        self.assertEqual(query["redirect_uri"], [f"{BASE}/oauth/callback"])
        self.assertEqual(query["code_challenge_method"], ["S256"])
        self.assertTrue(sign_in_state)
        cookie = dict(reply.headers)["Set-Cookie"]
        self.assertIn("HttpOnly", cookie)
        self.assertIn("Secure", cookie)
        self.assertIn("SameSite=Lax", cookie)
        self.assertIn("Path=/oauth", cookie)
        self.assertTrue(binding)

    def test_unlisted_host_is_refused_with_400(self) -> None:
        client_id = self.register()
        reply = self.call(
            "GET", "/oauth/authorize", self.authorize_query(client_id, redirect_uri="https://evil.example/cb")
        )
        self.assertEqual(reply.status, 400)

    def test_unknown_client_and_unregistered_redirect_are_refused(self) -> None:
        self.assertEqual(self.call("GET", "/oauth/authorize", self.authorize_query("nobody")).status, 400)
        client_id = self.register()
        other = "http://localhost:9999/cb"
        self.assertEqual(self.call("GET", "/oauth/authorize", self.authorize_query(client_id, redirect_uri=other)).status, 400)

    def test_pkce_and_response_type_are_required(self) -> None:
        client_id = self.register()
        bad = [
            {"response_type": "token"},
            {"code_challenge_method": "plain"},
            {"code_challenge": "short"},
        ]
        for overrides in bad:
            with self.subTest(overrides=overrides):
                reply = self.call("GET", "/oauth/authorize", self.authorize_query(client_id, **overrides))
                self.assertEqual(reply.status, 400)

    def test_sign_in_is_503_when_cognito_is_not_configured(self) -> None:
        proxy = OAuthProxy(public_base_url=BASE, cognito=None, exchange=None, random_token=Sequence())
        client_id = proxy.handle(
            "POST", "/oauth/register", {}, {}, json.dumps({"redirect_uris": [LOOPBACK]}).encode()
        ).body
        client_id = json.loads(client_id)["client_id"]
        reply = proxy.handle("GET", "/oauth/authorize", self.authorize_query(client_id), {}, b"")
        self.assertEqual(reply.status, 503)


class CallbackTest(OAuthTest):
    def test_bound_callback_returns_the_client_a_single_use_code(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        reply = self.callback(sign_in_state, binding, code="cognito-code-1")
        self.assertEqual(reply.status, 303)
        location = urlsplit(dict(reply.headers)["Location"])
        self.assertTrue(location.geturl().startswith(LOOPBACK))
        params = parse_qs(location.query)
        self.assertEqual(params["state"], ["client-state-1"])
        self.assertTrue(params["code"][0])
        self.assertEqual(self.exchange.calls[0][0], "cognito-code-1")
        self.assertEqual(self.exchange.calls[0][2], f"{BASE}/oauth/callback")
        self.assertIn("Max-Age=0", dict(reply.headers)["Set-Cookie"])

    def test_replayed_callback_is_refused(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.assertEqual(self.callback(sign_in_state, binding).status, 303)
        self.assertEqual(self.callback(sign_in_state, binding).status, 400)

    def test_unbound_callback_is_refused_and_does_not_consume_the_sign_in(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.assertEqual(self.callback(sign_in_state, None).status, 400)
        self.assertEqual(self.callback(sign_in_state, "not-the-binding").status, 400)
        self.assertEqual(self.callback(sign_in_state, binding).status, 303)

    def test_unknown_state_and_missing_code_are_refused(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.assertEqual(self.callback("never-issued", binding).status, 400)
        self.assertEqual(self.callback(sign_in_state, binding, code="").status, 400)

    def test_expired_sign_in_is_refused(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.clock.now += PENDING_TTL_SECONDS
        self.assertEqual(self.callback(sign_in_state, binding).status, 400)

    def test_cognito_rejection_is_400_and_unavailability_is_503(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.exchange.error = CognitoRejected("bad code")
        self.assertEqual(self.callback(sign_in_state, binding).status, 400)

        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        self.exchange.error = CognitoUnavailable("timeout")
        self.assertEqual(self.callback(sign_in_state, binding).status, 503)

    def test_redirect_with_an_existing_query_keeps_it(self) -> None:
        uri = "http://localhost:9000/cb?session=abc"
        client_id = self.register([uri])
        reply = self.call("GET", "/oauth/authorize", self.authorize_query(client_id, redirect_uri=uri))
        binding = dict(reply.headers)["Set-Cookie"].split(";", 1)[0].split("=", 1)[1]
        sign_in_state = parse_qs(urlsplit(dict(reply.headers)["Location"]).query)["state"][0]
        reply = self.callback(sign_in_state, binding)
        location = dict(reply.headers)["Location"]
        self.assertTrue(location.startswith("http://localhost:9000/cb?session=abc&code="))

    def test_redirect_without_a_query_uses_a_question_mark(self) -> None:
        self.client_id = self.register()
        _, _, sign_in_state, binding = self.start_sign_in(self.client_id)
        location = dict(self.callback(sign_in_state, binding).headers)["Location"]
        self.assertTrue(location.startswith(LOOPBACK + "?code="))


class TokenTest(OAuthTest):
    def test_single_use_pkce_code_exchanges_for_the_id_token(self) -> None:
        code = self.complete_sign_in()
        reply = self.token(code)
        self.assertEqual(reply.status, 200)
        document = json.loads(reply.body)
        self.assertEqual(document["access_token"], "id-token-1")
        self.assertEqual(document["token_type"], "Bearer")
        self.assertEqual(document["expires_in"], 3600)
        self.assertEqual(self.token(code).status, 400)

    def test_replayed_code_is_refused(self) -> None:
        code = self.complete_sign_in()
        self.assertEqual(self.token(code).status, 200)
        self.assertEqual(json.loads(self.token(code).body)["error"], "invalid_grant")

    def test_expired_code_is_refused(self) -> None:
        code = self.complete_sign_in()
        self.clock.now += CODE_TTL_SECONDS
        self.assertEqual(self.token(code).status, 400)

    def test_wrong_verifier_client_or_redirect_is_refused(self) -> None:
        # Each refusal consumes its code, so every case gets a fresh sign-in.
        cases = [
            {"code_verifier": "d" * 43},
            {"client_id": "someone-else"},
            {"redirect_uri": "http://127.0.0.1:1/cb"},
        ]
        for overrides in cases:
            with self.subTest(overrides=overrides):
                code = self.complete_sign_in()
                self.assertEqual(self.token(code, **overrides).status, 400)

    def test_wrong_grant_type_and_short_verifier_are_refused(self) -> None:
        for overrides in ({"grant_type": "refresh_token"}, {"code_verifier": "short"}):
            with self.subTest(overrides=overrides):
                code = self.complete_sign_in()
                self.assertEqual(self.token(code, **overrides).status, 400)

    def test_undecodable_body_is_refused(self) -> None:
        self.assertEqual(self.call("POST", "/oauth/token", body=b"\xff\xfe").status, 400)


class StoreCapTest(OAuthTest):
    def test_registered_clients_are_capped_at_one_thousand(self) -> None:
        for _ in range(STORE_CAPACITY + 1):
            self.register()
        self.assertEqual(len(self.proxy.clients), STORE_CAPACITY)

    def test_pending_sign_ins_are_capped_at_one_thousand(self) -> None:
        client_id = self.register()
        for _ in range(STORE_CAPACITY + 1):
            self.call("GET", "/oauth/authorize", self.authorize_query(client_id))
        self.assertEqual(len(self.proxy.pending), STORE_CAPACITY)

    def test_issued_codes_are_capped_at_one_thousand(self) -> None:
        for index in range(STORE_CAPACITY + 1):
            self.proxy.codes.put(f"code-{index}", {"client_id": "c", "redirect_uri": LOOPBACK, "challenge": "x", "id_token": "t"})
        self.assertEqual(len(self.proxy.codes), STORE_CAPACITY)
        self.assertIsNone(self.proxy.codes.get("code-0"))


class RouteTest(OAuthTest):
    def test_only_oauth_paths_are_claimed(self) -> None:
        self.assertTrue(handles("/oauth/token"))
        self.assertFalse(handles("/mcp"))
        self.assertFalse(handles("/v1/programs/p/session"))

    def test_callback_url_and_base_are_normalized(self) -> None:
        self.assertEqual(self.proxy.base_url, BASE)
        self.assertEqual(self.proxy.callback_url, f"{BASE}/oauth/callback")


class RedirectAndCookieTest(unittest.TestCase):
    def test_loopback_over_http_and_listed_hosts_over_https_only(self) -> None:
        self.assertTrue(redirect_allowed("http://127.0.0.1:1/cb"))
        self.assertTrue(redirect_allowed("http://localhost/cb"))
        self.assertTrue(redirect_allowed("http://[::1]:8080/cb"))
        self.assertTrue(redirect_allowed("https://claude.ai/api/mcp/auth_callback"))
        self.assertFalse(redirect_allowed("https://localhost/cb"))
        self.assertFalse(redirect_allowed("http://claude.ai/cb"))
        self.assertFalse(redirect_allowed("https://evil.example/cb"))
        self.assertFalse(redirect_allowed("http://127.0.0.1/cb#fragment"))
        self.assertFalse(redirect_allowed("http://[::1/cb"))

    def test_parse_cookies_keeps_the_first_value_and_ignores_bare_names(self) -> None:
        self.assertEqual(parse_cookies(None), {})
        self.assertEqual(parse_cookies("a=1; a=2; bare; b=3"), {"a": "1", "b": "3"})

    def test_pkce_s256_matches_the_rfc_7636_example(self) -> None:
        self.assertEqual(
            s256("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
        )


class BoundedStoreTest(unittest.TestCase):
    def test_entries_expire_and_take_is_single_use(self) -> None:
        clock = FakeClock()
        store = BoundedStore(ttl=10, clock=clock)
        store.put("k", {"v": 1})
        self.assertEqual(store.get("k"), {"v": 1})
        self.assertEqual(store.take("k"), {"v": 1})
        self.assertIsNone(store.take("k"))
        store.put("j", {"v": 2})
        clock.now += 10
        self.assertIsNone(store.get("j"))
        self.assertIsNone(store.take("j"))

    def test_expired_entries_are_pruned_on_insert(self) -> None:
        clock = FakeClock()
        store = BoundedStore(ttl=10, clock=clock)
        store.put("old", {})
        clock.now += 11
        store.put("new", {})
        self.assertEqual(len(store), 1)

    def test_capacity_evicts_the_oldest(self) -> None:
        store = BoundedStore(capacity=2)
        for key in ("a", "b", "c"):
            store.put(key, {})
        self.assertIsNone(store.get("a"))
        self.assertIsNotNone(store.get("c"))
        self.assertEqual(len(store), 2)

    def test_reinserting_a_key_replaces_it_in_place(self) -> None:
        store = BoundedStore(capacity=2)
        store.put("a", {"v": 1})
        store.put("a", {"v": 2})
        self.assertEqual(store.get("a"), {"v": 2})
        self.assertEqual(len(store), 1)

    def test_missing_key_take_returns_none(self) -> None:
        self.assertIsNone(BoundedStore().take("absent"))


class CognitoExchangeTest(unittest.TestCase):
    def opener_returning(self, payload: bytes, requests: list):
        class Response(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *_exc):
                return False

        def opener(request, timeout):
            requests.append((request, timeout))
            return Response(payload)

        return opener

    def test_posts_the_code_and_verifier_and_returns_the_id_token(self) -> None:
        requests: list = []
        exchange = make_cognito_exchange(COGNITO, self.opener_returning(json.dumps({"id_token": "idt"}).encode(), requests))
        self.assertEqual(exchange("cog-code", "ver-" * 10, f"{BASE}/oauth/callback"), "idt")
        request, timeout = requests[0]
        self.assertEqual(request.full_url, COGNITO.token_url)
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(timeout, 5.0)
        body = parse_qs(request.data.decode("ascii"))
        self.assertEqual(body["grant_type"], ["authorization_code"])
        self.assertEqual(body["client_id"], ["cognito-client"])
        self.assertEqual(body["code_verifier"], ["ver-" * 10])

    def test_cognito_refusals_and_faults_map_to_the_two_error_kinds(self) -> None:
        def http_error(code):
            def opener(request, timeout):
                raise urllib.error.HTTPError(request.full_url, code, "msg", {}, None)

            return opener

        def url_error(request, timeout):
            raise urllib.error.URLError("no route")

        cases = [
            (http_error(400), CognitoRejected),
            (http_error(500), CognitoUnavailable),
            (url_error, CognitoUnavailable),
            (self.opener_returning(b"not json", []), CognitoUnavailable),
            (self.opener_returning(b"[]", []), CognitoRejected),
            (self.opener_returning(json.dumps({}).encode(), []), CognitoRejected),
            (self.opener_returning(json.dumps({"id_token": ""}).encode(), []), CognitoRejected),
        ]
        for opener, expected in cases:
            with self.subTest(expected=expected.__name__):
                exchange = make_cognito_exchange(COGNITO, opener)
                with self.assertRaises(expected):
                    exchange("c", "v" * 43, f"{BASE}/oauth/callback")

    def test_default_opener_is_urllib_and_its_transport_faults_are_unavailable(self) -> None:
        # urlopen is patched, so no connection is attempted; the default path must look it up at call time.
        with patch.object(mcp_oauth.urllib.request, "urlopen", side_effect=OSError("refused")) as opener:
            with self.assertRaises(CognitoUnavailable):
                make_cognito_exchange(COGNITO)("c", "v" * 43, f"{BASE}/oauth/callback")
        opener.assert_called_once()


if __name__ == "__main__":
    unittest.main()
