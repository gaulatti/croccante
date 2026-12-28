"""condell.v1 StreamControl messages, encoded and decoded by hand.

Field numbers come from the pinned contract, gaulatti/condell#1
(``proto/condell/v1/control.proto``). Only the messages Croccante serves or
calls are here. Like ``pompeii_client.py``, this needs no code generation step
and no protobuf runtime: the protobuf wire format is small and stable.

A ``Target.key`` is kept out of every ``repr`` so it cannot reach a log line by
accident. No function here logs anything.
"""

from __future__ import annotations

from dataclasses import dataclass, field

SERVICE = "condell.v1.StreamControl"
CONTRACT = "condell/v1"

# enum Role
ROLE_UNSPECIFIED, DELIVER, DISTRIBUTE, RENDER = 0, 1, 2, 3
# enum State
(
    STATE_UNSPECIFIED,
    ACCEPTED,
    WAITING_FOR_SIGNAL,
    LIVE,
    STANDBY,
    FAILED,
    EXPIRED,
) = range(7)
STATE_NAMES = {
    STATE_UNSPECIFIED: "unspecified",
    ACCEPTED: "accepted",
    WAITING_FOR_SIGNAL: "waiting-for-signal",
    LIVE: "live",
    STANDBY: "standby",
    FAILED: "failed",
    EXPIRED: "expired",
}

_VARINT = 0
_FIXED64 = 1
_LENGTH = 2
_FIXED32 = 5
_INT64_RANGE = 1 << 64


class WireError(ValueError):
    """A message that does not decode as the contract's shape."""


@dataclass(frozen=True)
class SecretRef:
    provider: str
    secret_id: str
    field: str = ""


@dataclass(frozen=True)
class Target:
    id: str
    url: str
    key: str | None = field(default=None, repr=False)
    key_ref: SecretRef | None = None


@dataclass(frozen=True)
class Fallback:
    url: str
    sha256: str


@dataclass(frozen=True)
class Order:
    stream_id: str
    role: int
    generation: int
    lease_seconds: int
    spec: str  # "deliver", "distribute", "render" or "" (oneof spec)
    outputs: tuple[Target, ...] = ()
    fallback: Fallback | None = None
    labels: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class TargetStatus:
    id: str
    state: int
    last_error: str = ""


@dataclass(frozen=True)
class StreamStatus:
    stream_id: str
    generation: int = 0
    state: int = STATE_UNSPECIFIED
    holder_principal_id: str = ""
    lease_expires_at: str = ""
    publish_url: str = ""
    input_connected: bool = False
    input_since: str = ""
    outputs: tuple[TargetStatus, ...] = ()


@dataclass(frozen=True)
class Recording:
    """One recorded part of a stream (croccante#68). ``id`` is the part's own id; ``label`` is the order's
    ``recording.id``. Times are RFC 3339, empty when unknown."""

    id: str
    state: str
    started_at: str = ""
    ended_at: str = ""
    byte_length: int = 0
    duration_ms: int = 0
    sha256: str = ""
    label: str = ""


@dataclass(frozen=True)
class Capabilities:
    contract: str
    roles: tuple[int, ...]
    service_name: str
    service_version: str
    max_streams: int
    ingest_rtmp_url: str
    output_schemes: tuple[str, ...]


# --- primitives -------------------------------------------------------------

def encode_varint(value: int) -> bytes:
    if value < 0:
        value += _INT64_RANGE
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
            raise WireError("truncated or oversized varint")
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, offset
        shift += 7


def _tag(number: int, wire_type: int) -> bytes:
    return encode_varint((number << 3) | wire_type)


def _bytes_field(number: int, raw: bytes) -> bytes:
    return _tag(number, _LENGTH) + encode_varint(len(raw)) + raw


def _string(number: int, value: str) -> bytes:
    return _bytes_field(number, value.encode("utf-8")) if value else b""


def _integer(number: int, value: int) -> bytes:
    return _tag(number, _VARINT) + encode_varint(value) if value else b""


def _message(number: int, raw: bytes) -> bytes:
    """An embedded message. It is always written, even empty, so presence survives."""
    return _bytes_field(number, raw)


def parse(data: bytes) -> dict[int, list[object]]:
    """Field number to the list of its raw values. Unknown fields are kept and ignored by callers."""
    fields: dict[int, list[object]] = {}
    offset = 0
    while offset < len(data):
        key, offset = _decode_varint(data, offset)
        number, wire_type = key >> 3, key & 0x7
        if number == 0:
            raise WireError("field number zero")
        if wire_type == _VARINT:
            value, offset = _decode_varint(data, offset)
        elif wire_type == _LENGTH:
            length, offset = _decode_varint(data, offset)
            if offset + length > len(data):
                raise WireError("truncated length-delimited field")
            value = data[offset:offset + length]
            offset += length
        elif wire_type in (_FIXED64, _FIXED32):
            offset += 8 if wire_type == _FIXED64 else 4
            if offset > len(data):
                raise WireError("truncated fixed field")
            value = None
        else:
            raise WireError("unsupported wire type")
        fields.setdefault(number, []).append(value)
    return fields


def _last(fields: dict[int, list[object]], number: int, kind: type) -> object | None:
    values = fields.get(number)
    if not values:
        return None
    value = values[-1]
    if not isinstance(value, kind):
        raise WireError(f"field {number} has the wrong wire type")
    return value


def _text(fields: dict[int, list[object]], number: int) -> str:
    raw = _last(fields, number, bytes)
    if raw is None:
        return ""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise WireError(f"field {number} is not UTF-8") from exc


def _int(fields: dict[int, list[object]], number: int, *, signed: bool = True) -> int:
    value = _last(fields, number, int)
    if value is None:
        return 0
    if signed and value >= _INT64_RANGE // 2:
        value -= _INT64_RANGE
    return value


def _messages(fields: dict[int, list[object]], number: int) -> list[dict[int, list[object]]]:
    result = []
    for raw in fields.get(number, []):
        if not isinstance(raw, bytes):
            raise WireError(f"field {number} has the wrong wire type")
        result.append(parse(raw))
    return result


def _texts(fields: dict[int, list[object]], number: int) -> tuple[str, ...]:
    return tuple(_text({number: [raw]}, number) for raw in fields.get(number, []))


def _ints(fields: dict[int, list[object]], number: int) -> tuple[int, ...]:
    values: list[int] = []
    for raw in fields.get(number, []):
        if isinstance(raw, bytes):  # packed repeated enum
            offset = 0
            while offset < len(raw):
                value, offset = _decode_varint(raw, offset)
                values.append(value)
        else:
            values.append(_int({number: [raw]}, number))
    return tuple(values)


# --- Order and its parts ------------------------------------------------------

def encode_order(order: Order) -> bytes:
    """Order: stream_id=1 role=2 generation=3 lease_seconds=4 outputs=5 fallback=6 labels=7,
    oneof spec { deliver=10 distribute=11 render=12 }."""
    body = (
        _string(1, order.stream_id)
        + _integer(2, order.role)
        + _integer(3, order.generation)
        + _integer(4, order.lease_seconds)
    )
    for target in order.outputs:
        body += _message(5, encode_target(target))
    if order.fallback is not None:
        body += _message(6, _string(1, order.fallback.url) + _string(2, order.fallback.sha256))
    for name, value in order.labels:
        body += _message(7, _string(1, name) + _string(2, value))
    spec_number = {"deliver": 10, "distribute": 11, "render": 12}.get(order.spec)
    if spec_number is not None:
        body += _message(spec_number, b"")
    return body


def encode_target(target: Target) -> bytes:
    """Target: id=1 url=2, oneof credential { key=3 key_ref=4 }; SecretRef: provider=1 secret_id=2 field=3."""
    body = _string(1, target.id) + _string(2, target.url)
    if target.key is not None:
        body += _bytes_field(3, target.key.encode("utf-8"))
    elif target.key_ref is not None:
        ref = target.key_ref
        body += _message(4, _string(1, ref.provider) + _string(2, ref.secret_id) + _string(3, ref.field))
    return body


def _decode_target(fields: dict[int, list[object]]) -> Target:
    if 3 in fields and 4 in fields:
        raise WireError("a target carries both key and key_ref")
    key = _text(fields, 3) if 3 in fields else None
    key_ref = None
    if 4 in fields:
        ref = _messages(fields, 4)[-1]
        key_ref = SecretRef(_text(ref, 1), _text(ref, 2), _text(ref, 3))
    return Target(_text(fields, 1), _text(fields, 2), key, key_ref)


def decode_order(data: bytes) -> Order:
    fields = parse(data)
    spec = ""
    for number, name in ((10, "deliver"), (11, "distribute"), (12, "render")):
        if number in fields:
            _messages(fields, number)
            spec = name
    fallback_fields = _messages(fields, 6)
    fallback = None
    if fallback_fields:
        fallback = Fallback(_text(fallback_fields[-1], 1), _text(fallback_fields[-1], 2))
    labels = {}
    for entry in _messages(fields, 7):
        labels[_text(entry, 1)] = _text(entry, 2)
    return Order(
        stream_id=_text(fields, 1),
        role=_int(fields, 2),
        generation=_int(fields, 3),
        lease_seconds=_int(fields, 4),
        spec=spec,
        outputs=tuple(_decode_target(item) for item in _messages(fields, 5)),
        fallback=fallback,
        labels=tuple(sorted(labels.items())),
    )


# --- requests -------------------------------------------------------------

def encode_apply_request(order: Order) -> bytes:
    return _message(1, encode_order(order))


def decode_apply_request(data: bytes) -> Order:
    raw = _last(parse(data), 1, bytes)
    if raw is None:
        raise WireError("ApplyRequest has no order")
    return decode_order(raw)


def encode_get_request(stream_id: str) -> bytes:
    return _string(1, stream_id)


def decode_get_request(data: bytes) -> str:
    return _text(parse(data), 1)


def encode_list_request(all_holders: bool) -> bytes:
    return _integer(1, int(all_holders))


def decode_list_request(data: bytes) -> bool:
    return bool(_int(parse(data), 1, signed=False))


def encode_stop_request(stream_id: str, generation: int) -> bytes:
    return _string(1, stream_id) + _integer(2, generation)


def decode_stop_request(data: bytes) -> tuple[str, int]:
    fields = parse(data)
    return _text(fields, 1), _int(fields, 2)


def encode_list_recordings_request(stream_id: str) -> bytes:
    """ListRecordingsRequest: stream_id=1."""
    return _string(1, stream_id)


def decode_list_recordings_request(data: bytes) -> str:
    return _text(parse(data), 1)


def encode_read_recording_request(stream_id: str, recording_id: str, offset: int = 0) -> bytes:
    """ReadRecordingRequest: stream_id=1 recording_id=2 offset=3."""
    return _string(1, stream_id) + _string(2, recording_id) + _integer(3, offset)


def decode_read_recording_request(data: bytes) -> tuple[str, str, int]:
    fields = parse(data)
    return _text(fields, 1), _text(fields, 2), _int(fields, 3)


# --- responses ------------------------------------------------------------

def encode_capabilities(value: Capabilities) -> bytes:
    """Capabilities: contract=1 roles=2 service_name=3 service_version=4 max_streams=5
    ingest_rtmp_url=6 output_schemes=7."""
    body = _string(1, value.contract)
    for role in value.roles:
        body += _tag(2, _VARINT) + encode_varint(role)
    body += _string(3, value.service_name) + _string(4, value.service_version)
    body += _integer(5, value.max_streams) + _string(6, value.ingest_rtmp_url)
    for scheme in value.output_schemes:
        body += _string(7, scheme)
    return body


def decode_capabilities(data: bytes) -> Capabilities:
    fields = parse(data)
    return Capabilities(
        contract=_text(fields, 1),
        roles=_ints(fields, 2),
        service_name=_text(fields, 3),
        service_version=_text(fields, 4),
        max_streams=_int(fields, 5),
        ingest_rtmp_url=_text(fields, 6),
        output_schemes=_texts(fields, 7),
    )


def encode_stream_status(status: StreamStatus) -> bytes:
    """StreamStatus: stream_id=1 generation=2 state=3 holder_principal_id=4 lease_expires_at=5
    publish_url=6 input_connected=7 input_since=8 outputs=9; TargetStatus: id=1 state=2 last_error=3."""
    body = (
        _string(1, status.stream_id)
        + _integer(2, status.generation)
        + _integer(3, status.state)
        + _string(4, status.holder_principal_id)
        + _string(5, status.lease_expires_at)
        + _string(6, status.publish_url)
        + _integer(7, int(status.input_connected))
        + _string(8, status.input_since)
    )
    for output in status.outputs:
        body += _message(9, _string(1, output.id) + _integer(2, output.state) + _string(3, output.last_error))
    return body


def _decode_stream_status(fields: dict[int, list[object]]) -> StreamStatus:
    return StreamStatus(
        stream_id=_text(fields, 1),
        generation=_int(fields, 2),
        state=_int(fields, 3),
        holder_principal_id=_text(fields, 4),
        lease_expires_at=_text(fields, 5),
        publish_url=_text(fields, 6),
        input_connected=bool(_int(fields, 7)),
        input_since=_text(fields, 8),
        outputs=tuple(
            TargetStatus(_text(item, 1), _int(item, 2), _text(item, 3)) for item in _messages(fields, 9)
        ),
    )


def decode_stream_status(data: bytes) -> StreamStatus:
    return _decode_stream_status(parse(data))


def encode_list_response(streams: list[StreamStatus] | tuple[StreamStatus, ...]) -> bytes:
    return b"".join(_message(1, encode_stream_status(status)) for status in streams)


def decode_list_response(data: bytes) -> tuple[StreamStatus, ...]:
    return tuple(_decode_stream_status(item) for item in _messages(parse(data), 1))


def encode_recording(value: Recording) -> bytes:
    """Recording: id=1 state=2 started_at=3 ended_at=4 byte_length=5 duration_ms=6 sha256=7 label=8."""
    return (
        _string(1, value.id)
        + _string(2, value.state)
        + _string(3, value.started_at)
        + _string(4, value.ended_at)
        + _integer(5, value.byte_length)
        + _integer(6, value.duration_ms)
        + _string(7, value.sha256)
        + _string(8, value.label)
    )


def encode_list_recordings_response(recordings: list[Recording] | tuple[Recording, ...]) -> bytes:
    """ListRecordingsResponse: recordings=1."""
    return b"".join(_message(1, encode_recording(item)) for item in recordings)


def decode_list_recordings_response(data: bytes) -> tuple[Recording, ...]:
    return tuple(
        Recording(
            id=_text(item, 1), state=_text(item, 2), started_at=_text(item, 3), ended_at=_text(item, 4),
            byte_length=_int(item, 5), duration_ms=_int(item, 6), sha256=_text(item, 7), label=_text(item, 8),
        )
        for item in _messages(parse(data), 1)
    )


def encode_read_recording_chunk(data: bytes, offset: int) -> bytes:
    """ReadRecordingChunk: data=1 offset=2. ``offset`` is where ``data`` starts in the artifact."""
    return (_bytes_field(1, data) if data else b"") + _integer(2, offset)


def decode_read_recording_chunk(data: bytes) -> tuple[bytes, int]:
    fields = parse(data)
    return _last(fields, 1, bytes) or b"", _int(fields, 2)


# --- google.rpc.Status with google.rpc.ErrorInfo --------------------------------

ERROR_INFO_TYPE_URL = "type.googleapis.com/google.rpc.ErrorInfo"
ERROR_DOMAIN = "condell.v1"


def encode_status_details(code: int, message: str, reason: str) -> bytes:
    """google.rpc.Status{code=1 message=2 details=3 (Any{type_url=1 value=2})},
    ErrorInfo{reason=1 domain=2}. Sent as the grpc-status-details-bin trailer."""
    details = b""
    if reason:
        info = _string(1, reason) + _string(2, ERROR_DOMAIN)
        details = _message(3, _string(1, ERROR_INFO_TYPE_URL) + _bytes_field(2, info))
    return _integer(1, code) + _string(2, message) + details


def decode_status_reason(data: bytes) -> str:
    """The ErrorInfo reason of a google.rpc.Status, or "" when it carries none."""
    for detail in _messages(parse(data), 3):
        if _text(detail, 1) == ERROR_INFO_TYPE_URL:
            return _text(parse(_last(detail, 2, bytes) or b""), 1)
    return ""
