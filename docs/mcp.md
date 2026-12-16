# MCP server

Croccante serves a read-only Model Context Protocol endpoint so an assistant
can answer "what is the program doing right now?" without a shell or a stream
key. It runs inside the control API, on the same private surface as the
lifecycle API, and every request is authorized by Pompeii.

- Endpoint: `POST /mcp`, Streamable HTTP in stateless JSON mode. Each request
  carries one JSON-RPC message and receives one JSON reply. There is no session
  and no event stream, so `GET /mcp` answers `405` with `Allow: POST`.
- Protocol: `initialize`, `ping`, `tools/list` and `tools/call`. The reply
  echoes a supported protocol version and otherwise uses the server's latest.
- Authorization: Pompeii's `Authorize` for `croccante:destinations:read`, on
  every request. Croccante grants no permission of its own; its only state is
  the short-lived sign-in and code stores described under Connecting.

## Connecting

1. Point the client at the public MCP URL, `https://croccante.gaulatti.com/mcp`.
   The first request without a credential answers `401` with a
   `WWW-Authenticate: Bearer resource_metadata="…"` challenge that names the
   protected-resource document.
2. The client reads `/.well-known/oauth-protected-resource` and
   `/.well-known/oauth-authorization-server`, registers itself at
   `/oauth/register` (dynamic client registration, PKCE with `S256`, no client
   secret), and opens `/oauth/authorize` in the browser.
3. Croccante answers `303` to the Cognito hosted sign-in. Signing in is the
   consent step: there is no separate consent screen. The binding cookie
   `croccante_mcp_bind` is set on `/oauth`, `HttpOnly`, `Secure`, `SameSite=Lax`,
   for ten minutes.
4. Cognito returns to `/oauth/callback`. Croccante answers `303` to the
   client's registered redirect with its own single-use code, valid for 60
   seconds.
5. The client exchanges that code at `/oauth/token`, which checks the S256
   verifier, the client and the redirect. The access token it receives is the
   Cognito ID token, and every later `POST /mcp` is checked by Pompeii.

Allowed redirect hosts, checked at registration and again at authorization:

- `http` on `127.0.0.1`, `localhost` or `[::1]`, any port (native clients);
- `https` on the hosts listed in `HOSTED_CLIENT_HOSTS` in `mcp_oauth.py`.

Any other host gets `400`. A callback without the binding cookie, an unknown or
expired sign-in, a replayed code, or an expired code is refused with `400`.
Every store holds at most 1000 entries and evicts the oldest first.

## Tools and permissions

| Tool | Reads | Permission |
| --- | --- | --- |
| `list_destinations` | Each destination's index, mode and two health flags. Destination identifiers are returned under `untrusted.destinationIds`. | `croccante:destinations:read` |
| `get_as_aired` | As-aired capture state, segment and byte counts, recorder faults. | `croccante:destinations:read` |
| `get_health` | Requested and actual state, mode, publisher connection, destination modes. | `croccante:destinations:read` |

Every tool is read-only and declares `readOnlyHint`. The permission is checked
once per request, before any message is read: a missing credential is `401`, a
deny from Pompeii is `403` with `required_permission` naming the key, and a
Pompeii that does not answer is `503` with `Retry-After: 5`. Repeated failures
from one peer address (more than five in a minute) answer `429` with
`Retry-After`. Croccante does not trust `X-Forwarded-For` for this count.

Stream keys, destination URLs and secrets, source URLs, the command record and
the destination configuration are never copied into a reply. Each tool copies
an allowlist of fields. Free text that Croccante did not write (destination
identifiers) is placed under the `untrusted` key.

A credential that starts with `pmp_pat_` but does not match the personal access
token shape is refused with `401` before Pompeii is called.

## Write rules

No write tool exists. The MCP endpoint cannot start, stop, reconfigure or
prepare a program, and no tool accepts a destination or a stream key. Lifecycle
changes stay on the authenticated control API, which Alana drives. A future
write tool would need its own permission, a dry run and an explicit confirmation
step, and a new section in this document. Until then, a request for a write
tool returns `-32602` ("Unknown tool").

Clients must not put a credential in a URL, a query string or a log line. The
server never logs one: its access log records the method, the path and the
status only.

## Metrics

Counters are on the control API's `/metrics` (private scrape, bearer token).
Every label comes from a fixed set, so the series count is constant.

| Metric | Labels |
| --- | --- |
| `croccante_mcp_requests_total` | `outcome`: `success`, `unauthorized`, `denied`, `rate_limited`, `unavailable`, `invalid` |
| `croccante_mcp_tool_calls_total` | `tool`: `list_destinations`, `get_as_aired`, `get_health`, `other`; `outcome`: `success`, `error` |
| `croccante_mcp_oauth_total` | `step`: `discovery`, `register`, `authorize`, `callback`, `token`; `outcome`: `success`, `rejected`, `unavailable` |

No peer address, token, client identifier or tool argument appears as a label.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `MCP_PUBLIC_BASE_URL` | `https://croccante.gaulatti.com` | Public origin used in discovery documents and the callback URL |
| `MCP_COGNITO_AUTHORIZE_URL` | unset | Cognito hosted-UI `/oauth2/authorize` URL |
| `MCP_COGNITO_TOKEN_URL` | unset | Cognito `/oauth2/token` URL |
| `MCP_COGNITO_CLIENT_ID` | unset | Cognito app client, public with PKCE, that the callback is registered on |
| `POMPEII_AUTHORIZATION_GRPC_URL` | `api.pompeii.gaulatti.com:443` | Pompeii's authorization gRPC endpoint (TLS on port 443) |
| `POMPEII_AUTHORIZATION_TIMEOUT_MS` | `2000` | Per-call deadline for `Authorize` |

Until the three Cognito variables are set, `/oauth/authorize` answers `503` and
no sign-in starts.
