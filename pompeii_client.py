"""Pompeii Authorize client, hand-written from pompeii's authorization.proto.

Only the unary ``Authorize`` call is used. The protobuf wire format for the
two messages is encoded and decoded here so no code generation step is needed.
``grpc`` is imported only when a channel is first opened, so importing this
module never needs it; tests replace it through ``sys.modules``.

A token is sent to Pompeii and never logged, returned or stored here.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

SERVICE_METHOD = "/pompeii.authorization.v1.AuthorizationService/Authorize"
DEFAULT_ENDPOINT = "api.pompeii.gaulatti.com:443"
DEFAULT_TIMEOUT_MS = 2000

_WIRE_VARINT = 0
_WIRE_FIXED64 = 1
_WIRE_LENGTH_DELIMITED = 2
_WIRE_FIXED32 = 5


class PompeiiUnavailable(Exception):
    """Pompeii did not return a decision: transport failure, timeout or an undecodable reply."""


@dataclass(frozen=True)
class AuthorizeResult:
    authenticated: bool
    allowed: bool
    reason: str
    subject: str
    principal_id: str
    roles: tuple[str, ...]
    effective_permissions: tuple[str, ...]


# --- protobuf wire format -------------------------------------------------

def _encode_varint(value: int) -> bytes:
    if value < 0:
        raise ValueError("negative varints are not used by this contract")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _decode_varint(data: bytes, offset: int) -> tuple[int, int]:
    value = 0
    shift = 0
    while True:
        if offset >= len(data) or shift > 63:
            raise ValueError("truncated or oversized varint")
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, offset
        shift += 7


def _string_field(number: int, value: str) -> bytes:
    if not value:
        return b""
    raw = value.encode("utf-8")
    return _encode_varint((number << 3) | _WIRE_LENGTH_DELIMITED) + _encode_varint(len(raw)) + raw


def encode_authorize_request(bearer_token: str, permission: str, team_id: int = 0) -> bytes:
    """AuthorizeRequest: bearer_token=1, permission=2, team_id=3 (int64, zero is omitted)."""
    body = _string_field(1, bearer_token) + _string_field(2, permission)
    if team_id:
        body += _encode_varint((3 << 3) | _WIRE_VARINT) + _encode_varint(team_id)
    return body


def decode_authorize_response(data: bytes) -> AuthorizeResult:
    """AuthorizeResponse: authenticated=1, allowed=2, reason=3, subject=4,
    effective_permissions=5, roles=6, principal_id=7. Unknown fields are skipped."""
    fields: dict[int, list[object]] = {}
    offset = 0
    try:
        while offset < len(data):
            key, offset = _decode_varint(data, offset)
            number, wire_type = key >> 3, key & 0x7
            if number == 0:
                raise ValueError("field number zero")
            if wire_type == _WIRE_VARINT:
                value, offset = _decode_varint(data, offset)
            elif wire_type == _WIRE_LENGTH_DELIMITED:
                length, offset = _decode_varint(data, offset)
                if offset + length > len(data):
                    raise ValueError("truncated length-delimited field")
                value = data[offset:offset + length]
                offset += length
            elif wire_type == _WIRE_FIXED64:
                offset += 8
                value = None
            elif wire_type == _WIRE_FIXED32:
                offset += 4
                value = None
            else:
                raise ValueError("unsupported wire type")
            if offset > len(data):
                raise ValueError("truncated fixed field")
            fields.setdefault(number, []).append(value)
    except ValueError as exc:
        raise PompeiiUnavailable(f"undecodable authorization response: {exc}") from exc

    def text(number: int) -> str:
        values = fields.get(number, [])
        if not values:
            return ""
        raw = values[-1]
        if not isinstance(raw, bytes):
            raise PompeiiUnavailable("authorization response field has the wrong type")
        return raw.decode("utf-8", errors="replace")

    def flag(number: int) -> bool:
        values = fields.get(number, [])
        if not values:
            return False
        if not isinstance(values[-1], int):
            raise PompeiiUnavailable("authorization response field has the wrong type")
        return bool(values[-1])

    def texts(number: int) -> tuple[str, ...]:
        result = []
        for raw in fields.get(number, []):
            if not isinstance(raw, bytes):
                raise PompeiiUnavailable("authorization response field has the wrong type")
            result.append(raw.decode("utf-8", errors="replace"))
        return tuple(result)

    return AuthorizeResult(
        authenticated=flag(1),
        allowed=flag(2),
        reason=text(3),
        subject=text(4),
        principal_id=text(7),
        roles=texts(6),
        effective_permissions=texts(5),
    )


# --- client ---------------------------------------------------------------

class PompeiiAuthorizer:
    """Unary Authorize over gRPC with a per-call deadline. The channel opens on first use."""

    def __init__(self, endpoint: str, timeout_seconds: float, *, grpc_module: object | None = None) -> None:
        if timeout_seconds <= 0:
            raise ValueError("the Pompeii authorization timeout must be positive")
        self.endpoint = endpoint
        self.timeout_seconds = timeout_seconds
        self._grpc = grpc_module
        self._call = None

    def _unary(self):
        if self._call is None:
            if self._grpc is None:
                import grpc

                self._grpc = grpc
            grpc = self._grpc
            secure = self.endpoint.endswith(":443")
            channel = (
                grpc.secure_channel(self.endpoint, grpc.ssl_channel_credentials())
                if secure
                else grpc.insecure_channel(self.endpoint)
            )
            self._call = channel.unary_unary(
                SERVICE_METHOD,
                request_serializer=lambda request: request,
                response_deserializer=lambda response: response,
            )
        return self._call

    def authorize(self, bearer_token: str, permission: str) -> AuthorizeResult:
        """Ask Pompeii for a decision. Any failure to get one raises PompeiiUnavailable."""
        request = encode_authorize_request(bearer_token, permission)
        try:
            raw = self._unary()(request, timeout=self.timeout_seconds)
        except Exception as exc:  # grpc.RpcError, timeouts and channel faults all mean "no decision"
            raise PompeiiUnavailable(f"authorize call failed: {type(exc).__name__}") from exc
        if not isinstance(raw, (bytes, bytearray)):
            raise PompeiiUnavailable("authorize returned no payload")
        return decode_authorize_response(bytes(raw))


def authorizer_from_environment(environ: dict[str, str] | None = None) -> PompeiiAuthorizer:
    source = os.environ if environ is None else environ
    endpoint = source.get("POMPEII_AUTHORIZATION_GRPC_URL", DEFAULT_ENDPOINT).strip() or DEFAULT_ENDPOINT
    timeout_ms = float(source.get("POMPEII_AUTHORIZATION_TIMEOUT_MS", str(DEFAULT_TIMEOUT_MS)))
    return PompeiiAuthorizer(endpoint, timeout_ms / 1000.0)
