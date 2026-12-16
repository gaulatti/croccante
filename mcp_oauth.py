"""OAuth sign-in proxy for the MCP endpoint.

Croccante is the authorization server clients talk to. It signs the person in
through Cognito (its own PKCE toward Cognito) and then issues its own
single-use, PKCE-bound code to the client. The access token handed back is the
Cognito ID token, which POST /mcp then checks with Pompeii's Authorize.

Routes (mounted by control-server.py, all unauthenticated by design):
- GET  /.well-known/oauth-protected-resource
- GET  /.well-known/oauth-authorization-server
- POST /oauth/register     dynamic client registration; redirect hosts checked
- GET  /oauth/authorize    303 to Cognito; sets the binding cookie
- GET  /oauth/callback     needs the binding cookie; 303 back to the client
- POST /oauth/token        single-use code, S256 PKCE verified

Consent is the Cognito sign-in itself: there is no separate consent screen.
Every store is capped at STORE_CAPACITY entries; the oldest entry is evicted
first, so an insert never fails.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
import urllib.error
import urllib.request
from collections import OrderedDict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from urllib.parse import parse_qs, urlencode, urlsplit

from mcp_auth import Reply
from mcp_metrics import record_oauth

STORE_CAPACITY = 1000
PENDING_TTL_SECONDS = 600
CODE_TTL_SECONDS = 60
ACCESS_TOKEN_LIFETIME_SECONDS = 3600
BINDING_COOKIE = "croccante_mcp_bind"
CALLBACK_PATH = "/oauth/callback"
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
# Hosted clients that complete sign-in over https. Owner-confirmed list: change with the callback.
HOSTED_CLIENT_HOSTS = frozenset({"claude.ai", "claude.com"})
MAX_REDIRECT_URIS = 5

ROUTES: dict[str, tuple[str, str]] = {
    "/.well-known/oauth-protected-resource": ("GET", "discovery"),
    "/.well-known/oauth-authorization-server": ("GET", "discovery"),
    "/oauth/register": ("POST", "register"),
    "/oauth/authorize": ("GET", "authorize"),
    "/oauth/callback": ("GET", "callback"),
    "/oauth/token": ("POST", "token"),
}


class CognitoRejected(Exception):
    """Cognito refused the authorization code or returned no ID token."""


class CognitoUnavailable(Exception):
    """Cognito could not be reached or answered with a server error."""


@dataclass(frozen=True)
class CognitoConfig:
    authorize_url: str
    token_url: str
    client_id: str
    timeout_seconds: float = 5.0


class BoundedStore:
    """Insertion-ordered map with an optional lifetime and a hard capacity."""

    def __init__(self, capacity: int = STORE_CAPACITY, ttl: float | None = None, clock: Callable[[], float] = time.monotonic) -> None:
        self._capacity = capacity
        self._ttl = ttl
        self._clock = clock
        self._items: OrderedDict[str, tuple[float | None, dict[str, object]]] = OrderedDict()

    def _expired(self, expires: float | None, now: float) -> bool:
        return expires is not None and now >= expires

    def put(self, key: str, value: dict[str, object]) -> None:
        now = self._clock()
        expires = now + self._ttl if self._ttl is not None else None
        self._items.pop(key, None)
        while self._items and self._expired(next(iter(self._items.values()))[0], now):
            self._items.popitem(last=False)
        while len(self._items) >= self._capacity:
            self._items.popitem(last=False)
        self._items[key] = (expires, value)

    def get(self, key: str) -> dict[str, object] | None:
        entry = self._items.get(key)
        if entry is None or self._expired(entry[0], self._clock()):
            return None
        return entry[1]

    def take(self, key: str) -> dict[str, object] | None:
        """Remove and return the entry. Single use: a second take finds nothing."""
        entry = self._items.pop(key, None)
        if entry is None or self._expired(entry[0], self._clock()):
            return None
        return entry[1]

    def __len__(self) -> int:
        return len(self._items)


def handles(path: str) -> bool:
    return path in ROUTES


def redirect_allowed(uri: str) -> bool:
    """Loopback over http, or a listed hosted client over https. Fragments are refused."""
    try:
        parts = urlsplit(uri)
        host = (parts.hostname or "").lower()
    except ValueError:
        return False
    if parts.fragment:
        return False
    if parts.scheme == "http" and host in LOOPBACK_HOSTS:
        return True
    return parts.scheme == "https" and host in HOSTED_CLIENT_HOSTS


def s256(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _json(status: int, payload: dict[str, object]) -> Reply:
    return Reply(
        status,
        (("Content-Type", "application/json"), ("Cache-Control", "no-store")),
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"),
    )


def _error(status: int, code: str) -> Reply:
    return _json(status, {"error": code})


def _redirect(location: str, cookie: str) -> Reply:
    return Reply(303, (("Location", location), ("Cache-Control", "no-store"), ("Set-Cookie", cookie)), b"")


def parse_cookies(header: str | None) -> dict[str, str]:
    cookies: dict[str, str] = {}
    for part in (header or "").split(";"):
        name, sep, value = part.strip().partition("=")
        if sep and name and name not in cookies:
            cookies[name] = value
    return cookies


def make_cognito_exchange(config: CognitoConfig, opener: Callable[..., object] | None = None) -> Callable[[str, str, str], str]:
    """Build the code-for-ID-token exchange against Cognito's token endpoint."""

    def exchange(code: str, verifier: str, redirect_uri: str) -> str:
        send = opener if opener is not None else urllib.request.urlopen
        body = urlencode(
            {
                "grant_type": "authorization_code",
                "client_id": config.client_id,
                "code": code,
                "code_verifier": verifier,
                "redirect_uri": redirect_uri,
            }
        ).encode("ascii")
        request = urllib.request.Request(
            config.token_url,
            data=body,
            method="POST",
            headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
        )
        try:
            with send(request, timeout=config.timeout_seconds) as response:  # type: ignore[operator]
                payload = json.loads(response.read(65536))
        except urllib.error.HTTPError as exc:
            if 400 <= exc.code < 500:
                raise CognitoRejected("cognito rejected the code") from exc
            raise CognitoUnavailable("cognito server error") from exc
        except (OSError, ValueError) as exc:
            raise CognitoUnavailable("cognito unreachable") from exc
        token = payload.get("id_token") if isinstance(payload, dict) else None
        if not isinstance(token, str) or not token:
            raise CognitoRejected("cognito returned no ID token")
        return token

    return exchange


class OAuthProxy:
    def __init__(
        self,
        *,
        public_base_url: str,
        cognito: CognitoConfig | None,
        exchange: Callable[[str, str, str], str] | None,
        clock: Callable[[], float] = time.monotonic,
        random_token: Callable[[int], str] = secrets.token_urlsafe,
    ) -> None:
        self.base_url = public_base_url.rstrip("/")
        self.cognito = cognito
        self.exchange = exchange
        self._random = random_token
        self.clients = BoundedStore(clock=clock)
        self.pending = BoundedStore(ttl=PENDING_TTL_SECONDS, clock=clock)
        self.codes = BoundedStore(ttl=CODE_TTL_SECONDS, clock=clock)

    @property
    def callback_url(self) -> str:
        return f"{self.base_url}{CALLBACK_PATH}"

    def handle(self, method: str, path: str, query: Mapping[str, str], headers: Mapping[str, str], body: bytes) -> Reply:
        """Answer one of the OAuth routes; callers check handles(path) first."""
        expected, step = ROUTES[path]
        if method != expected:
            return Reply(405, (("Allow", expected),), b"")
        if step == "discovery":
            reply, outcome = self._discovery(path), "success"
        elif step == "register":
            reply, outcome = self._register(body)
        elif step == "authorize":
            reply, outcome = self._authorize(query)
        elif step == "callback":
            reply, outcome = self._callback(query, headers)
        else:
            reply, outcome = self._token(body)
        record_oauth(step, outcome)
        return reply

    def _discovery(self, path: str) -> Reply:
        base = self.base_url
        if path == "/.well-known/oauth-protected-resource":
            return _json(200, {"resource": f"{base}/mcp", "authorization_servers": [base], "bearer_methods_supported": ["header"]})
        return _json(
            200,
            {
                "issuer": base,
                "authorization_endpoint": f"{base}/oauth/authorize",
                "token_endpoint": f"{base}/oauth/token",
                "registration_endpoint": f"{base}/oauth/register",
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code"],
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": ["none"],
            },
        )

    def _register(self, body: bytes) -> tuple[Reply, str]:
        try:
            request = json.loads(body)
        except ValueError:
            return _error(400, "invalid_client_metadata"), "rejected"
        uris = request.get("redirect_uris") if isinstance(request, dict) else None
        if not isinstance(uris, list) or not 1 <= len(uris) <= MAX_REDIRECT_URIS:
            return _error(400, "invalid_client_metadata"), "rejected"
        if not all(isinstance(uri, str) and redirect_allowed(uri) for uri in uris):
            return _error(400, "invalid_redirect_uri"), "rejected"
        client_id = self._random(24)
        self.clients.put(client_id, {"redirect_uris": tuple(uris)})
        return (
            _json(
                201,
                {
                    "client_id": client_id,
                    "redirect_uris": uris,
                    "token_endpoint_auth_method": "none",
                    "grant_types": ["authorization_code"],
                    "response_types": ["code"],
                },
            ),
            "success",
        )

    def _authorize(self, query: Mapping[str, str]) -> tuple[Reply, str]:
        if self.cognito is None:
            return _error(503, "temporarily_unavailable"), "unavailable"
        client_id = query.get("client_id", "")
        client = self.clients.get(client_id)
        redirect_uri = query.get("redirect_uri", "")
        if client is None or redirect_uri not in client["redirect_uris"] or not redirect_allowed(redirect_uri):  # type: ignore[operator]
            return _error(400, "invalid_request"), "rejected"
        challenge = query.get("code_challenge", "")
        if query.get("response_type") != "code" or query.get("code_challenge_method") != "S256" or not 43 <= len(challenge) <= 128:
            return _error(400, "invalid_request"), "rejected"
        verifier = self._random(48)
        sign_in_state = self._random(32)
        binding = self._random(32)
        self.pending.put(
            sign_in_state,
            {
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "client_state": query.get("state", ""),
                "challenge": challenge,
                "verifier": verifier,
                "binding": binding,
            },
        )
        location = f"{self.cognito.authorize_url}?" + urlencode(
            {
                "response_type": "code",
                "client_id": self.cognito.client_id,
                "redirect_uri": self.callback_url,
                "scope": "openid",
                "state": sign_in_state,
                "code_challenge": s256(verifier),
                "code_challenge_method": "S256",
            }
        )
        cookie = f"{BINDING_COOKIE}={binding}; Path=/oauth; Max-Age={PENDING_TTL_SECONDS}; HttpOnly; Secure; SameSite=Lax"
        return _redirect(location, cookie), "success"

    def _callback(self, query: Mapping[str, str], headers: Mapping[str, str]) -> tuple[Reply, str]:
        sign_in_state = query.get("state", "")
        pending = self.pending.get(sign_in_state)
        bound = parse_cookies(headers.get("Cookie")).get(BINDING_COOKIE, "")
        if pending is None or not hmac.compare_digest(bound, str(pending["binding"])):
            return _error(400, "invalid_request"), "rejected"
        code = query.get("code", "")
        if not code:
            return _error(400, "invalid_request"), "rejected"
        self.pending.take(sign_in_state)
        try:
            id_token = self.exchange(code, str(pending["verifier"]), self.callback_url)  # type: ignore[misc]
        except CognitoRejected:
            return _error(400, "invalid_grant"), "rejected"
        except CognitoUnavailable:
            return _error(503, "temporarily_unavailable"), "unavailable"
        client_code = self._random(32)
        self.codes.put(
            client_code,
            {
                "client_id": pending["client_id"],
                "redirect_uri": pending["redirect_uri"],
                "challenge": pending["challenge"],
                "id_token": id_token,
            },
        )
        redirect_uri = str(pending["redirect_uri"])
        separator = "&" if urlsplit(redirect_uri).query else "?"
        location = redirect_uri + separator + urlencode({"code": client_code, "state": str(pending["client_state"])})
        expired = f"{BINDING_COOKIE}=; Path=/oauth; Max-Age=0; HttpOnly; Secure; SameSite=Lax"
        return _redirect(location, expired), "success"

    def _token(self, body: bytes) -> tuple[Reply, str]:
        form = {key: values[0] for key, values in _parse_form(body).items()}
        entry = self.codes.take(form.get("code", ""))
        verifier = form.get("code_verifier", "")
        if (
            form.get("grant_type") != "authorization_code"
            or entry is None
            or entry["client_id"] != form.get("client_id")
            or entry["redirect_uri"] != form.get("redirect_uri")
            or not 43 <= len(verifier) <= 128
            or not hmac.compare_digest(s256(verifier), str(entry["challenge"]))
        ):
            return _error(400, "invalid_grant"), "rejected"
        return (
            _json(
                200,
                {
                    "access_token": entry["id_token"],
                    "token_type": "Bearer",
                    "expires_in": ACCESS_TOKEN_LIFETIME_SECONDS,
                },
            ),
            "success",
        )


def _parse_form(body: bytes) -> dict[str, list[str]]:
    try:
        return parse_qs(body.decode("utf-8"), keep_blank_values=True, strict_parsing=False)
    except UnicodeDecodeError:
        return {}
