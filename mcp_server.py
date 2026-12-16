"""MCP endpoint: Streamable HTTP in stateless JSON mode.

Each POST /mcp carries one JSON-RPC message and receives one JSON reply, with
no session and no event stream. Every request is gated first: rate limit,
credential, then Pompeii's Authorize for croccante:destinations:read. Only then
is the message dispatched.

This module is a thin adapter over the official ``mcp`` SDK. The SDK's
``mcp.types`` supplies the protocol version and the tool definitions. The SDK
is imported here, and control-server.py imports this module only when the
/mcp route is first used, so the rest of the control server does not need it.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import mcp.types as mcp_types

from mcp_auth import REQUIRED_PERMISSION, FailureLimiter, Reply, bearer_token, decide
from mcp_metrics import record_request, record_tool
from mcp_tools import INPUT_SCHEMA, TOOL_NAMES, TOOLS, Readers, ToolSpec, call_tool
from pompeii_client import AuthorizeResult

SERVER_NAME = "croccante"
SUPPORTED_VERSIONS = frozenset({"2025-11-25", "2025-06-18", "2025-03-26"})
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602

Authorize = Callable[[str, str], AuthorizeResult]


def _json_reply(status: int, payload: object, extra: tuple[tuple[str, str], ...] = ()) -> Reply:
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    headers = (("Content-Type", "application/json"), ("Cache-Control", "no-store")) + extra
    return Reply(status, headers, body)


def _rpc_error(request_id: object, code: int, message: str) -> dict[str, object]:
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def tool_definition(spec: ToolSpec) -> dict[str, object]:
    """One tool as the SDK's Tool model serializes it."""
    tool = mcp_types.Tool(
        name=spec.name,
        title=spec.title,
        description=spec.description,
        inputSchema=INPUT_SCHEMA,
        annotations=mcp_types.ToolAnnotations(
            title=spec.title,
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=True,
            openWorldHint=False,
        ),
    )
    return tool.model_dump(mode="json", by_alias=True, exclude_none=True)


class McpEndpoint:
    def __init__(
        self,
        *,
        authorize: Authorize,
        readers: Readers,
        server_version: str,
        resource_metadata_url: str,
        limiter: FailureLimiter | None = None,
    ) -> None:
        self.authorize = authorize
        self.readers = readers
        self.server_version = server_version
        self.resource_metadata_url = resource_metadata_url
        self.limiter = limiter if limiter is not None else FailureLimiter()

    def handle_post(self, peer: str, authorization: str | None, body: bytes) -> Reply:
        retry_after = self.limiter.retry_after(peer)
        if retry_after is not None:
            record_request("rate_limited")
            return _json_reply(429, {"error": "rate_limited"}, (("Retry-After", str(retry_after)),))

        decision = decide(bearer_token(authorization), self.authorize)
        if decision.status != 200:
            if decision.counts_as_failure:
                self.limiter.record_failure(peer)
            return self._refusal(decision.status)

        record_request("success")
        return self._rpc(body)

    def _refusal(self, status: int) -> Reply:
        if status == 401:
            record_request("unauthorized")
            challenge = f'Bearer resource_metadata="{self.resource_metadata_url}"'
            return _json_reply(401, {"error": "unauthorized"}, (("WWW-Authenticate", challenge),))
        if status == 403:
            record_request("denied")
            return _json_reply(403, {"error": "forbidden", "required_permission": REQUIRED_PERMISSION})
        record_request("unavailable")
        return _json_reply(503, {"error": "authorization unavailable"}, (("Retry-After", "5"),))

    def _rpc(self, body: bytes) -> Reply:
        try:
            message = json.loads(body)
        except ValueError:
            record_request("invalid")
            return _json_reply(400, _rpc_error(None, PARSE_ERROR, "Parse error"))
        if isinstance(message, dict) and "id" not in message and isinstance(message.get("method"), str):
            # A notification has no reply; the transport answers 202 with no body.
            return Reply(202, (), b"")
        return _json_reply(200, self._dispatch(message))

    def _dispatch(self, message: object) -> dict[str, object]:
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str):
            return _rpc_error(None, INVALID_REQUEST, "Invalid Request")
        request_id = message.get("id")
        if isinstance(request_id, bool) or not (request_id is None or isinstance(request_id, (str, int))):
            return _rpc_error(None, INVALID_REQUEST, "Invalid Request")
        params = message.get("params") or {}
        if not isinstance(params, dict):
            return _rpc_error(request_id, INVALID_PARAMS, "Invalid params")
        method = str(message["method"])

        if method == "initialize":
            requested = params.get("protocolVersion")
            version = requested if isinstance(requested, str) and requested in SUPPORTED_VERSIONS else mcp_types.LATEST_PROTOCOL_VERSION
            result: dict[str, object] = {
                "protocolVersion": version,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": SERVER_NAME, "version": self.server_version},
            }
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": [tool_definition(spec) for spec in TOOLS]}
        elif method == "tools/call":
            return self._call(request_id, params)
        else:
            return _rpc_error(request_id, METHOD_NOT_FOUND, "Method not found")
        return {"jsonrpc": "2.0", "id": request_id, "result": result}

    def _call(self, request_id: object, params: dict[str, object]) -> dict[str, object]:
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if not isinstance(name, str) or name not in TOOL_NAMES:
            return _rpc_error(request_id, INVALID_PARAMS, "Unknown tool")
        if not isinstance(arguments, dict) or arguments:
            return _rpc_error(request_id, INVALID_PARAMS, "This tool takes no arguments")
        outcome = call_tool(name, self.readers)
        record_tool(name, "success" if outcome.ok else "error")
        text = json.dumps(outcome.payload, separators=(",", ":"), sort_keys=True)
        result = {
            "content": [{"type": "text", "text": text}],
            "structuredContent": outcome.payload,
            "isError": not outcome.ok,
        }
        return {"jsonrpc": "2.0", "id": request_id, "result": result}
