"""The condell v1 distribute role: live orders held in memory, nothing durable.

Pinned contract: gaulatti/condell#1 (``spec/condell-v1.md``, ``control.proto``).

- A stream exists only while its order's lease is live, or while a publisher
  is connected without an order (tier 1). After a restart nothing is held and
  the clients re-apply.
- Every action is authorized by the Authorizer (Pompeii's ``Authorize``) for
  one ``condell:stream:*`` permission. Decisions are cached for at most 30 s,
  keyed by the token's SHA-256 and the permission (rule 1).
- Holder, fencing, one-publisher, publish-matches-holder and the outputs guard
  (rules 2 to 6) are enforced here; every decision is audited without a token
  or key (rule 7).

Side effects on the media runtime go through an injected ``host`` (start and
stop the supervisors of one stream, read their states, drop a publisher), and
time comes from an injected clock, so the engine itself touches no process,
file or network.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Iterable, Iterator, Mapping, Protocol
from urllib.parse import quote, urlsplit

import condell_wire as wire
from condell_wire import Order, SecretRef, StreamStatus, TargetStatus
from destination_store import DestinationError
from pompeii_client import AuthorizeResult, PompeiiAuthorizer, PompeiiUnavailable

APPLY = "condell:stream:apply"
STOP = "condell:stream:stop"
READ = "condell:stream:read"
ADMIN = "condell:stream:admin"
PUBLISH = "condell:stream:publish"
TAKEOVER = "condell:stream:takeover"

STREAM_CLAIMED = "stream-claimed"
STALE_GENERATION = "stale-generation"
GENERATION_CONFLICT = "generation-conflict"
CAPACITY = "capacity"
AUTHORIZER_UNAVAILABLE = "authorizer-unavailable"

# gRPC status code numbers, for google.rpc.Status in the error trailer.
STATUS_CODES = {
    "INVALID_ARGUMENT": 3,
    "NOT_FOUND": 5,
    "PERMISSION_DENIED": 7,
    "RESOURCE_EXHAUSTED": 8,
    "FAILED_PRECONDITION": 9,
    "UNIMPLEMENTED": 12,
    "UNAVAILABLE": 14,
    "UNAUTHENTICATED": 16,
}

# The one-release /v1/programs adapter binds its streams to this principal (croccante#50-5).
LEGACY_PRINCIPAL = "legacy-alana"
LEGACY_LEASE_SECONDS = 120
DECISION_CACHE_SECONDS = 30.0
DECISION_CACHE_LIMIT = 1024
STREAM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
LEASE_MIN_SECONDS, LEASE_MAX_SECONDS = 30, 3600
MAX_OUTPUTS = 20
OUTPUT_SCHEMES = ("rtmp", "rtmps", "srt")
KEY_PROVIDER = "aws-secretsmanager"
DEFAULT_KEY_FIELD = "streamKey"
PUBLISH_APPLICATIONS = frozenset({"ingest", "live"})
DEFAULT_GRPC_BIND = "127.0.0.1:50051"
DEFAULT_AUTHORIZER = "api.pompeii.gaulatti.com:443"
_REASON = re.compile(r"^[a-z0-9_-]{1,64}$")

# Recording on request (croccante#68): the order label that asks for it, the id of the recorder's entry in
# StreamStatus.outputs (no real output may use it), and what a download is cut into.
RECORDING_LABEL = "recording.id"
RECORDING_TARGET = "recording"
RECORDER_UNAVAILABLE = "recorder_unavailable"
RECORDING_CHUNK_BYTES = 1024 * 1024
# Downloads served at once. Each holds one of the gRPC server's workers for as long as it lasts, and the
# orders that keep the channels on air are renewed through the same workers.
MAX_CONCURRENT_READS = 2
_RECORDING_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

# Supervisor mode (relay-dest.sh) to TargetStatus state.
OUTPUT_MODE_STATES = {
    "relaying": wire.LIVE,
    "filler": wire.STANDBY,
    # The test pattern: the output is up, carrying no source (owner, 2026-12-24).
    "pattern": wire.WAITING_FOR_SIGNAL,
    "waiting": wire.WAITING_FOR_SIGNAL,
    "idle": wire.WAITING_FOR_SIGNAL,
    "backoff": wire.FAILED,
}


class ControlError(Exception):
    """A refused request: a gRPC status code name, the contract's ErrorInfo reason, and a key-free message."""

    def __init__(self, code: str, reason: str = "", message: str = "") -> None:
        super().__init__(reason or code)
        self.code = code
        self.reason = reason
        self.message = message or reason or code.lower().replace("_", " ")


class Authorizer(Protocol):
    def authorize(self, bearer_token: str, permission: str) -> AuthorizeResult:
        """A decision, or PompeiiUnavailable when none could be obtained."""


@dataclass(frozen=True)
class ResolvedOutput:
    """One target with its key applied. The URL may hold a key, so it is never shown."""

    id: str
    url: str = field(repr=False)


class Host(Protocol):
    def start(self, stream_id: str, outputs: tuple[ResolvedOutput, ...], publisher_application: str | None) -> None:
        """Replace whatever runs for the stream with one supervisor per output, keyed (streamId, targetId)."""

    def update(self, stream_id: str, outputs: tuple[ResolvedOutput, ...]) -> None:
        """Change the outputs of a running stream. An output whose id and URL are unchanged is not interrupted."""

    def stop(self, stream_id: str) -> None:
        """Stop every supervisor of the stream. A connected publisher is left alone."""

    def output_states(self, stream_id: str) -> Mapping[str, tuple[int, str]]:
        """Target id to (State, key-free last error)."""

    def drop_publisher(self, stream_id: str, application: str) -> None:
        """Disconnect the stream's current publisher (a takeover)."""

    def legacy_state(self, stream_id: str) -> tuple[int, bool]:
        """(State, session started) of a stream created by the /v1/programs adapter."""


class Recorder(Protocol):
    """Records a stream's bus on request (condell_recorder.StreamRecorder). The engine guards every call."""

    def arm(self, stream_id: str, label: str, principal: str) -> None:
        """Record the stream under the label for the principal. The same label and principal change nothing."""

    def disarm(self, stream_id: str) -> None:
        """Close the stream's recording, if any."""

    def state(self, stream_id: str) -> tuple[int, str] | None:
        """(State, closed error code) of the stream's recorder, or None when it is not armed."""

    def parts(self, stream_id: str) -> list:
        """Every recorded part of the stream, newest first: (recording, principal, final path or None)."""


def recording_label(order: Order | None) -> str | None:
    return None if order is None else dict(order.labels).get(RECORDING_LABEL)


def output_state(mode: str) -> int:
    return OUTPUT_MODE_STATES.get(mode, wire.ACCEPTED)


def iso(epoch_seconds: float) -> str:
    return datetime.fromtimestamp(epoch_seconds, timezone.utc).isoformat().replace("+00:00", "Z")


def safe_reason(error: BaseException, default: str) -> str:
    """A bounded, key-free reason for an output failure."""
    reason = getattr(error, "reason", None)
    return reason if isinstance(reason, str) and _REASON.fullmatch(reason) else default


# A Pompeii personal access token: the key of a condell service's ingest (condell#1 spec: a condell stream key is
# `<streamId>?key=<PAT>`), not a platform stream key.
CONDELL_PAT_PREFIX = "pmp_pat_"


def compose_url(url: str, key: str | None, stream_id: str = "") -> str:
    """The target URL with its key applied: a path segment for RTMP(S), the passphrase for SRT.

    A condell PAT on RTMP(S) becomes the condell stream key `<streamId>?key=<PAT>` (the next hop admits the
    publisher by stream name and PAT). Any other key is a path segment, percent-encoded the way
    destination_store.build_url encodes a stream key.
    """
    if key is None:
        return url
    if not 1 <= len(key) <= 512 or any(char.isspace() or ord(char) < 32 for char in key):
        raise DestinationError("invalid_stream_key")
    if urlsplit(url).scheme == "srt":
        separator = "&" if "?" in url else "?"
        return f"{url}{separator}passphrase={quote(key, safe='')}"
    if key.startswith(CONDELL_PAT_PREFIX) and stream_id:
        return f"{url.rstrip('/')}/{quote(stream_id, safe='-._~')}?key={quote(key, safe='')}"
    return f"{url.rstrip('/')}/{quote(key, safe='-._~')}"


def key_ref_resolver(provider: Callable[[], object]) -> Callable[[SecretRef], str]:
    """Resolve a key_ref through the Secrets Manager provider (destination_store), AWSCURRENT version.

    The field defaults to the destination payload's ``streamKey``.
    """

    def resolve(ref: SecretRef) -> str:
        secret = provider().current(ref.secret_id)
        value = secret.get(ref.field or DEFAULT_KEY_FIELD)
        if not isinstance(value, str) or not value:
            raise DestinationError("invalid_secret_payload")
        return value

    return resolve


def print_audit(event: Mapping[str, object]) -> None:
    print("[condell] " + json.dumps(dict(event), separators=(",", ":"), sort_keys=True), flush=True)


class CachedAuthorizer:
    """Caches each decision for at most 30 s, keyed by token SHA-256 and permission.

    Revocation in the Authorizer therefore takes effect within the TTL. A failure to get
    a decision is never cached, so an unreachable Authorizer keeps failing closed.
    """

    def __init__(
        self,
        authorizer: Authorizer,
        *,
        clock: Callable[[], float] = time.monotonic,
        ttl_seconds: float = DECISION_CACHE_SECONDS,
    ) -> None:
        if not 0 < ttl_seconds <= DECISION_CACHE_SECONDS:
            raise ValueError("the decision cache TTL must be within (0, 30] seconds")
        self._authorizer = authorizer
        self._clock = clock
        self._ttl = ttl_seconds
        self._cache: dict[tuple[str, str], tuple[float, AuthorizeResult]] = {}
        self._lock = threading.Lock()

    def authorize(self, bearer_token: str, permission: str) -> AuthorizeResult:
        key = (hashlib.sha256(bearer_token.encode("utf-8")).hexdigest(), permission)
        now = self._clock()
        with self._lock:
            cached = self._cache.get(key)
            if cached is not None and now < cached[0]:
                return cached[1]
        result = self._authorizer.authorize(bearer_token, permission)
        with self._lock:
            if len(self._cache) >= DECISION_CACHE_LIMIT:
                self._cache = {name: entry for name, entry in self._cache.items() if now < entry[0]}
            self._cache[key] = (now + self._ttl, result)
        return result


def authorizer_from_environment(environ: Mapping[str, str] | None = None) -> PompeiiAuthorizer:
    """The Authorizer at CONDELL_AUTHORIZER_URL; Pompeii's Authorize endpoint when unset."""
    source = os.environ if environ is None else environ
    endpoint = (
        source.get("CONDELL_AUTHORIZER_URL", "").strip()
        or source.get("POMPEII_AUTHORIZATION_GRPC_URL", "").strip()
        or DEFAULT_AUTHORIZER
    )
    timeout_ms = float(source.get("POMPEII_AUTHORIZATION_TIMEOUT_MS", "2000"))
    return PompeiiAuthorizer(endpoint, timeout_ms / 1000.0)


@dataclass
class _Publisher:
    principal: str
    application: str
    client_id: str
    generation: int
    since: str


@dataclass
class _Stream:
    stream_id: str
    holder: str = ""
    order: Order | None = None
    lease_expires: float = 0.0
    expired: bool = False
    legacy: bool = False
    publisher: _Publisher | None = None
    failed_outputs: dict[str, str] = field(default_factory=dict)
    running: tuple[ResolvedOutput, ...] = ()


class StreamEngine:
    """Stream claims, leases and fencing for the distribute role. Thread-safe."""

    def __init__(
        self,
        *,
        authorizer: Authorizer,
        host: Host,
        resolve_key: Callable[[SecretRef], str],
        clock: Callable[[], float] = time.time,
        max_streams: int = 16,
        allowed_output_hosts: Iterable[str] | None = None,
        ingest_rtmp_url: str = "",
        service_version: str = "development",
        audit: Callable[[Mapping[str, object]], None] = print_audit,
        recorder: Recorder | None = None,
    ) -> None:
        self._authorizer = authorizer
        self._host = host
        self._recorder = recorder
        self._resolve_key = resolve_key
        self._clock = clock
        self.max_streams = max_streams
        self._allowed_hosts = (
            None if allowed_output_hosts is None else frozenset(item.lower() for item in allowed_output_hosts)
        )
        self._ingest = ingest_rtmp_url.rstrip("/")
        self._version = service_version
        self._audit_sink = audit
        self._streams: dict[str, _Stream] = {}
        self._lock = threading.RLock()

    # --- audit and authorization (rules 1 and 7) ---------------------------------

    def _audit(self, action: str, accepted: bool, *, principal: str = "", permission: str = "",
               stream_id: str = "", generation: int = 0, reason: str = "") -> None:
        self._audit_sink({
            "action": action,
            "decision": "accepted" if accepted else "refused",
            "principal_id": principal,
            "permission": permission,
            "stream_id": stream_id,
            "generation": generation,
            "reason": reason,
        })

    def _refuse(self, error: ControlError, action: str, **context: object) -> ControlError:
        self._audit(action, False, reason=error.reason or error.code.lower(), **context)
        return error

    def _decide(self, token: str, permission: str, action: str, stream_id: str = "", generation: int = 0) -> str:
        context = {"permission": permission, "stream_id": stream_id, "generation": generation}
        if not token:
            raise self._refuse(ControlError("UNAUTHENTICATED"), action, **context)
        try:
            result = self._authorizer.authorize(token, permission)
        except PompeiiUnavailable:
            raise self._refuse(ControlError("UNAVAILABLE", AUTHORIZER_UNAVAILABLE), action, **context) from None
        if not result.authenticated or not result.principal_id:
            raise self._refuse(ControlError("UNAUTHENTICATED"), action, **context)
        if not result.allowed:
            raise self._refuse(ControlError("PERMISSION_DENIED"), action, principal=result.principal_id, **context)
        return result.principal_id

    def _may_take_over(self, token: str) -> bool:
        try:
            result = self._authorizer.authorize(token, TAKEOVER)
        except PompeiiUnavailable:
            raise ControlError("UNAVAILABLE", AUTHORIZER_UNAVAILABLE) from None
        return result.authenticated and result.allowed

    # --- claims and leases -------------------------------------------------

    def _holder(self, stream: _Stream) -> str:
        """The principal that holds the stream now, or "" when nobody does (rules 2 and 5)."""
        if stream.legacy:
            if self._clock() < stream.lease_expires or self._host.legacy_state(stream.stream_id)[1]:
                return LEGACY_PRINCIPAL
        elif stream.order is not None and not stream.expired:
            return stream.holder
        return stream.publisher.principal if stream.publisher else ""

    def sweep(self) -> None:
        """Expire every lapsed lease: status expired, claim released, supervisors stopped.

        A connected publisher is cut too. A lease lapses when the orders stop coming, and after a promotion
        that is the old copy: the orders now reach the new one, while the renderer stays connected here until
        this copy is removed two minutes later. Viewers then sat on the new copy's slate for over a minute
        (2026-12-26 02:00 UTC). Cut, the renderer reconnects through the service to the copy that holds the order.
        """
        with self._lock:
            now = self._clock()
            for stream in list(self._streams.values()):
                if stream.order is None or stream.expired or now < stream.lease_expires:
                    continue
                stream.expired = True
                stream.failed_outputs = {}
                stream.running = ()
                self._stop_host(stream.stream_id)
                self._record(stream)
                self._audit("expire", True, principal=stream.holder, stream_id=stream.stream_id,
                            generation=stream.order.generation, reason="lease-expired")
                if stream.publisher is not None:
                    try:
                        self._host.drop_publisher(stream.stream_id, stream.publisher.application)
                    except Exception as exc:  # noqa: BLE001 - the publisher may already be gone
                        self._audit("drop-publisher", False, stream_id=stream.stream_id,
                                    reason=safe_reason(exc, "drop_failed"))

    def _stop_host(self, stream_id: str) -> None:
        try:
            self._host.stop(stream_id)
        except Exception as exc:  # noqa: BLE001 - a failed stop is reported, never raised into a caller
            self._audit("stop-outputs", False, stream_id=stream_id, reason=safe_reason(exc, "stop_failed"))

    def _make_room(self, stream_id: str) -> _Stream:
        if len(self._streams) >= self.max_streams:
            for name, stream in list(self._streams.items()):
                if not stream.legacy and not self._holder(stream):
                    del self._streams[name]
        if len(self._streams) >= self.max_streams:
            raise ControlError("RESOURCE_EXHAUSTED", CAPACITY)
        stream = _Stream(stream_id)
        self._streams[stream_id] = stream
        return stream

    # --- orders ----------------------------------------------------------

    def _validate(self, order: Order) -> None:
        def invalid(message: str) -> ControlError:
            return ControlError("INVALID_ARGUMENT", "", message)

        if not STREAM_ID.fullmatch(order.stream_id):
            raise invalid("stream_id does not match the contract pattern")
        if order.role != wire.DISTRIBUTE or order.spec != "distribute":
            raise invalid("this service serves the distribute role only")
        if order.generation < 0:
            raise invalid("generation must not be negative")
        if not LEASE_MIN_SECONDS <= order.lease_seconds <= LEASE_MAX_SECONDS:
            raise invalid("lease_seconds must be within 30..3600")
        if not 1 <= len(order.outputs) <= MAX_OUTPUTS:
            raise invalid("a distribute order has 1..20 outputs")
        label = recording_label(order)
        if label is not None and not STREAM_ID.fullmatch(label):
            raise invalid(f"label {RECORDING_LABEL} does not match the contract pattern")
        seen: set[str] = set()
        for target in order.outputs:
            if not STREAM_ID.fullmatch(target.id) or target.id in seen:
                raise invalid("each output needs a unique, valid id")
            if target.id == RECORDING_TARGET:
                raise invalid(f"output id {RECORDING_TARGET} is reserved for the recorder")
            seen.add(target.id)
            parts = urlsplit(target.url)
            if parts.scheme not in OUTPUT_SCHEMES or not parts.hostname or parts.username or parts.password:
                raise invalid(f"output {target.id} needs an rtmp, rtmps or srt URL with a host and no credentials")
            if target.key_ref is not None and (target.key_ref.provider != KEY_PROVIDER or not target.key_ref.secret_id):
                raise invalid(f"output {target.id} key_ref needs provider {KEY_PROVIDER} and a secret_id")
            try:
                compose_url(target.url, target.key)
            except DestinationError:
                raise invalid(f"output {target.id} has an invalid key") from None

    def _guard_outputs(self, order: Order, principal: str) -> None:
        """Rule 6: an output host outside the configured set is refused."""
        if self._allowed_hosts is None:
            return
        for target in order.outputs:
            if str(urlsplit(target.url).hostname).lower() not in self._allowed_hosts:
                raise self._refuse(
                    ControlError("PERMISSION_DENIED", "", f"output {target.id} host is not allowed"),
                    "apply", principal=principal, permission=APPLY,
                    stream_id=order.stream_id, generation=order.generation,
                )

    def _resolve(self, order: Order) -> tuple[tuple[ResolvedOutput, ...], dict[str, str]]:
        """Every output that resolves. A failing output is recorded and never stops the others."""
        resolved: list[ResolvedOutput] = []
        failures: dict[str, str] = {}
        urls: set[str] = set()
        for target in order.outputs:
            try:
                key = target.key if target.key_ref is None else self._resolve_key(target.key_ref)
                url = compose_url(target.url, key, order.stream_id)
            except Exception as exc:  # noqa: BLE001 - only the reason, never the value, is kept
                failures[target.id] = safe_reason(exc, "key_unavailable")
                continue
            if url in urls:
                failures[target.id] = "duplicate_destination"
                continue
            urls.add(url)
            resolved.append(ResolvedOutput(target.id, url))
        return tuple(resolved), failures

    def apply(self, token: str, order: Order) -> tuple[StreamStatus, bool]:
        """Create, update or renew an order. Returns the status and whether the stream was created."""
        principal = self._decide(token, APPLY, "apply", order.stream_id, order.generation)
        context = {"principal": principal, "permission": APPLY, "stream_id": order.stream_id, "generation": order.generation}
        try:
            self._validate(order)
        except ControlError as error:
            raise self._refuse(error, "apply", **context) from None
        self._guard_outputs(order, principal)
        with self._lock:
            self.sweep()
            stream = self._streams.get(order.stream_id)
            holder = self._holder(stream) if stream else ""
            takeover = bool(holder) and holder != principal
            if takeover and not self._may_take_over(token):
                raise self._refuse(ControlError("FAILED_PRECONDITION", STREAM_CLAIMED), "apply", **context)
            current = (
                stream.order if stream and holder == principal and not stream.legacy and not stream.expired else None
            )
            if current is not None:
                if order.generation < current.generation:
                    raise self._refuse(ControlError("FAILED_PRECONDITION", STALE_GENERATION), "apply", **context)
                if order.generation == current.generation:
                    if order != current:
                        raise self._refuse(ControlError("FAILED_PRECONDITION", GENERATION_CONFLICT), "apply", **context)
                    stream.lease_expires = self._clock() + order.lease_seconds
                    self._audit("apply", True, reason="renewed", **context)
                    return self._status(stream), False
            if stream is None:
                try:
                    stream = self._make_room(order.stream_id)
                except ControlError as error:
                    raise self._refuse(error, "apply", **context) from None
            created = current is None
            outputs, failures = self._resolve(order)
            if created or not stream.running or not outputs:
                failures.update(self._start(stream, outputs))
            elif outputs != stream.running:
                # A destination was added, removed or re-keyed on a running stream: the others keep running.
                failures.update(self._change(stream, outputs))
            stream.order, stream.holder, stream.legacy, stream.expired = order, principal, False, False
            stream.lease_expires = self._clock() + order.lease_seconds
            stream.failed_outputs = failures
            # The label decides the recording, after the outputs: it never starts, stops or changes one.
            self._record(stream)
            reason = "takeover" if takeover else "created" if created else "updated"
            self._audit("apply", True, reason=reason, **context)
            return self._status(stream), created

    def _change(self, stream: _Stream, outputs: tuple[ResolvedOutput, ...]) -> dict[str, str]:
        try:
            self._host.update(stream.stream_id, outputs)
        except Exception as exc:  # noqa: BLE001 - reported key-free; the stream is restarted whole instead
            self._audit_sink({"action": "update", "decision": "refused",
                              "reason": safe_reason(exc, "supervisor_start_failed"),
                              "stream_id": stream.stream_id, "error": type(exc).__name__})
            return self._start(stream, outputs)
        stream.running = outputs
        return {}

    def _start(self, stream: _Stream, outputs: tuple[ResolvedOutput, ...]) -> dict[str, str]:
        stream.running = ()
        if not outputs:
            self._stop_host(stream.stream_id)
            return {}
        application = stream.publisher.application if stream.publisher else None
        try:
            self._host.start(stream.stream_id, outputs, application)
        except Exception as exc:  # noqa: BLE001 - reported per output, key-free
            reason = safe_reason(exc, "supervisor_start_failed")
            # The exception type and the frame that raised it, never its message (which may carry a URL and key).
            frame = exc.__traceback__
            while frame is not None and frame.tb_next is not None:
                frame = frame.tb_next
            where = f"{frame.tb_frame.f_code.co_filename.rsplit('/', 1)[-1]}:{frame.tb_lineno}" if frame else ""
            self._audit_sink({"action": "start", "decision": "refused", "reason": reason,
                              "stream_id": stream.stream_id, "error": type(exc).__name__, "where": where})
            return {output.id: reason for output in outputs}
        stream.running = outputs
        return {}

    def get(self, token: str, stream_id: str) -> StreamStatus:
        principal = self._decide(token, READ, "get", stream_id)
        with self._lock:
            self.sweep()
            stream = self._streams.get(stream_id)
            if stream is None:
                raise ControlError("NOT_FOUND", "", "stream not found")
            if stream.holder != principal:
                raise self._refuse(ControlError("PERMISSION_DENIED"), "get", principal=principal,
                                   permission=READ, stream_id=stream_id)
            return self._status(stream)

    def list(self, token: str, all_holders: bool) -> list[StreamStatus]:
        principal = self._decide(token, ADMIN if all_holders else READ, "list")
        with self._lock:
            self.sweep()
            return [
                self._status(stream)
                for _name, stream in sorted(self._streams.items())
                if all_holders or stream.holder == principal
            ]

    def stop(self, token: str, stream_id: str, generation: int) -> StreamStatus:
        principal = self._decide(token, STOP, "stop", stream_id, generation)
        context = {"principal": principal, "permission": STOP, "stream_id": stream_id, "generation": generation}
        with self._lock:
            self.sweep()
            stream = self._streams.get(stream_id)
            holder = self._holder(stream) if stream else ""
            if not holder:
                # No claim: Stop is an idempotent no-op.
                self._audit("stop", True, reason="no-claim", **context)
                return self._status(stream) if stream else StreamStatus(stream_id, generation)
            if holder != principal and not self._may_take_over(token):
                raise self._refuse(ControlError("FAILED_PRECONDITION", STREAM_CLAIMED), "stop", **context)
            order = stream.order if not stream.legacy else None
            if holder == principal and order is not None and 0 < generation < order.generation:
                raise self._refuse(ControlError("FAILED_PRECONDITION", STALE_GENERATION), "stop", **context)
            if order is not None or stream.legacy:
                self._stop_host(stream_id)
            stream.order, stream.legacy, stream.running, stream.failed_outputs = None, False, (), {}
            stream.lease_expires = 0.0
            self._record(stream)
            self._audit("stop", True, reason="takeover" if holder != principal else "stopped", **context)
            if stream.publisher is None:
                del self._streams[stream_id]
                return StreamStatus(stream_id, generation)
            stream.holder = stream.publisher.principal
            return self._status(stream)

    # --- recording on request (croccante#68) ---------------------------------------

    def _record(self, stream: _Stream) -> None:
        """Tell the recorder what the stream's order asks for now. A recorder fault is audited, never raised."""
        if self._recorder is None:
            return
        label = None if stream.expired else recording_label(stream.order)
        try:
            if label is None:
                self._recorder.disarm(stream.stream_id)
            else:
                self._recorder.arm(stream.stream_id, label, stream.holder)
        except Exception as exc:  # noqa: BLE001 - delivery must not notice a recorder fault
            self._audit_sink({"action": "recording", "decision": "refused", "reason": RECORDER_UNAVAILABLE,
                              "stream_id": stream.stream_id, "error": type(exc).__name__})

    def _recording_status(self, stream: _Stream) -> TargetStatus:
        if stream.expired:
            return TargetStatus(RECORDING_TARGET, wire.EXPIRED)
        try:
            state = self._recorder.state(stream.stream_id) if self._recorder is not None else None
        except Exception:  # noqa: BLE001 - a status read must not notice a recorder fault
            state = None
        if state is None:
            return TargetStatus(RECORDING_TARGET, wire.FAILED, RECORDER_UNAVAILABLE)
        return TargetStatus(RECORDING_TARGET, *state)

    def _recorded_parts(self, token: str, stream_id: str, action: str) -> tuple[str, list]:
        """The caller's principal and every part of the stream, after the checks List and Read share."""
        principal = self._decide(token, APPLY, action, stream_id)
        context = {"principal": principal, "permission": APPLY, "stream_id": stream_id}
        if not STREAM_ID.fullmatch(stream_id):
            raise self._refuse(ControlError("INVALID_ARGUMENT", "", "stream_id does not match the contract pattern"),
                               action, **context)
        if self._recorder is None:
            raise self._refuse(ControlError("UNIMPLEMENTED", "", "this service has no recorder"), action, **context)
        with self._lock:
            self.sweep()
            stream = self._streams.get(stream_id)
            held_by_another = (
                stream is not None and stream.order is not None and not stream.expired and stream.holder != principal
            )
        if held_by_another:
            raise self._refuse(ControlError("PERMISSION_DENIED"), action, **context)
        try:
            parts = list(self._recorder.parts(stream_id))
        except Exception as exc:  # noqa: BLE001 - reported key-free
            self._audit_sink({"action": action, "decision": "refused", "reason": RECORDER_UNAVAILABLE,
                              "stream_id": stream_id, "error": type(exc).__name__})
            raise ControlError("UNAVAILABLE", RECORDER_UNAVAILABLE) from None
        return principal, parts

    def list_recordings(self, token: str, stream_id: str) -> list[wire.Recording]:
        """The caller's recorded parts of the stream, newest first.

        The caller needs condell:stream:apply, and sees the parts recorded while its own principal held the
        stream. A stream held by another principal, or whose parts are all another principal's, is refused.
        """
        principal, parts = self._recorded_parts(token, stream_id, "list-recordings")
        mine = [part.recording for part in parts if part.principal == principal]
        if parts and not mine:
            raise self._refuse(ControlError("PERMISSION_DENIED"), "list-recordings", principal=principal,
                               permission=APPLY, stream_id=stream_id)
        return mine

    def read_recording(self, token: str, stream_id: str, recording_id: str, offset: int) -> Iterator[tuple[bytes, int]]:
        """Chunks (data, offset) of one part's final MPEG-TS from ``offset``, each at most 1 MiB.

        NOT_FOUND until the part has a final artifact. Every check is made before the first chunk; the file
        is opened when the first chunk is asked for.
        """
        principal, parts = self._recorded_parts(token, stream_id, "read-recording")
        context = {"principal": principal, "permission": APPLY, "stream_id": stream_id}
        part = next((item for item in parts if item.recording.id == recording_id), None) \
            if _RECORDING_ID.fullmatch(recording_id) else None
        if part is None:
            raise ControlError("NOT_FOUND", "", "recording not found")
        if part.principal != principal:
            raise self._refuse(ControlError("PERMISSION_DENIED"), "read-recording", **context)
        if part.final is None:
            raise ControlError("NOT_FOUND", "", "recording has no final artifact yet")
        if not 0 <= offset <= part.recording.byte_length:
            raise ControlError("INVALID_ARGUMENT", "", "offset is outside the recording")
        self._audit("read-recording", True, reason="started", **context)
        final = part.final

        def chunks() -> Iterator[tuple[bytes, int]]:
            position = offset
            try:
                source = final.open("rb")
            except OSError:  # retention removed the part since it was listed
                raise ControlError("NOT_FOUND", "", "recording not found") from None
            with source:
                source.seek(position)
                while True:
                    data = source.read(RECORDING_CHUNK_BYTES)
                    if not data:
                        return
                    yield data, position
                    position += len(data)

        return chunks()

    # --- publishers (rules 4 and 5) ------------------------------------------

    def publish(self, stream_id: str, key: str, application: str, client_id: str = "") -> bool:
        """nginx on_publish: admit the publisher only when every rule allows it. Fails closed."""
        context = {"permission": PUBLISH, "stream_id": stream_id}
        if application not in PUBLISH_APPLICATIONS or not STREAM_ID.fullmatch(stream_id):
            self._audit("publish", False, reason="invalid-stream", **context)
            return False
        try:
            principal = self._decide(key, PUBLISH, "publish", stream_id)
        except ControlError:
            return False
        context["principal"] = principal
        takeover: list[bool] = []

        def may_take_over() -> bool:
            if not takeover:
                try:
                    takeover.append(self._may_take_over(key))
                except ControlError:
                    takeover.append(False)
            return takeover[0]

        with self._lock:
            self.sweep()
            stream = self._streams.get(stream_id)
            holder = self._holder(stream) if stream else ""
            if holder and holder != principal and not may_take_over():
                self._audit("publish", False, reason=STREAM_CLAIMED, **context)
                return False
            if stream is not None and stream.publisher is not None:
                raised = (
                    stream.order is not None and not stream.expired and stream.holder == principal
                    and stream.order.generation > stream.publisher.generation
                )
                if not raised and not may_take_over():
                    self._audit("publish", False, reason=STREAM_CLAIMED, **context)
                    return False
                try:
                    self._host.drop_publisher(stream_id, stream.publisher.application)
                except Exception as exc:  # noqa: BLE001 - the old publisher may already be gone
                    self._audit("drop-publisher", False, reason=safe_reason(exc, "drop_failed"), **context)
                self._audit("publish", True, reason="takeover", **context)
            if stream is None:
                try:
                    stream = self._make_room(stream_id)
                except ControlError:
                    self._audit("publish", False, reason=CAPACITY, **context)
                    return False
            if not holder:
                stream.holder = principal
            generation = stream.order.generation if stream.order is not None else 0
            stream.publisher = _Publisher(principal, application, client_id, generation, iso(self._clock()))
            self._audit("publish", True, reason="admitted", generation=generation, **context)
            return True

    def publish_done(self, stream_id: str, application: str, client_id: str = "") -> bool:
        """nginx on_publish_done: forget the publisher it names. A displaced publisher's report changes nothing."""
        with self._lock:
            stream = self._streams.get(stream_id)
            publisher = stream.publisher if stream else None
            if publisher is None or publisher.application != application:
                return False
            if client_id and publisher.client_id and client_id != publisher.client_id:
                return False
            stream.publisher = None
            if stream.order is None and not stream.legacy:
                del self._streams[stream_id]
            self._audit("publish-done", True, principal=publisher.principal, stream_id=stream_id, reason="ended")
            return True

    # --- the /v1/programs adapter (croccante#50-5) --------------------------------

    def legacy_claim(self, stream_id: str) -> None:
        """Bind a /v1/programs call to principal legacy-alana and renew its lease.

        The claim is held while the lease is live or the legacy session is started, so a
        legacy broadcast is never cut by a lapsed lease. Another holder refuses it.
        """
        context = {"principal": LEGACY_PRINCIPAL, "permission": APPLY, "stream_id": stream_id}
        with self._lock:
            self.sweep()
            stream = self._streams.get(stream_id)
            holder = self._holder(stream) if stream else ""
            if holder and holder != LEGACY_PRINCIPAL:
                raise self._refuse(ControlError("FAILED_PRECONDITION", STREAM_CLAIMED), "legacy", **context)
            if stream is None:
                try:
                    stream = self._make_room(stream_id)
                except ControlError as error:
                    raise self._refuse(error, "legacy", **context) from None
            stream.legacy, stream.holder, stream.order, stream.expired = True, LEGACY_PRINCIPAL, None, False
            stream.lease_expires = self._clock() + LEGACY_LEASE_SECONDS

    def slate_labels(self) -> dict[str, dict[str, str]]:
        """The order labels of every stream held by a live order: what each channel's no-source slate says."""
        with self._lock:
            self.sweep()
            return {
                name: dict(stream.order.labels)
                for name, stream in sorted(self._streams.items())
                if stream.order is not None and not stream.expired
            }

    def held_streams(self) -> list[str]:
        """The streams held by a live order or a live /v1/programs claim, sorted: the program monitor's set.

        A stopped or expired stream is not held, even while a publisher still flows into its ingest.
        """
        with self._lock:
            self.sweep()
            return sorted(
                name for name, stream in self._streams.items()
                if (stream.order is not None and not stream.expired)
                or (stream.legacy and self._holder(stream) == LEGACY_PRINCIPAL)
            )

    # --- status ----------------------------------------------------------

    def capabilities(self) -> wire.Capabilities:
        return wire.Capabilities(
            contract=wire.CONTRACT,
            roles=(wire.DISTRIBUTE,),
            service_name="croccante",
            service_version=self._version,
            max_streams=self.max_streams,
            ingest_rtmp_url=self._ingest,
            output_schemes=OUTPUT_SCHEMES,
        )

    def _status(self, stream: _Stream) -> StreamStatus:
        publisher = stream.publisher
        common = {
            "stream_id": stream.stream_id,
            "holder_principal_id": stream.holder,
            "lease_expires_at": iso(stream.lease_expires) if stream.lease_expires else "",
            "publish_url": f"{self._ingest}/{stream.stream_id}" if self._ingest else "",
            "input_connected": publisher is not None,
            "input_since": publisher.since if publisher else "",
        }
        states = self._host.output_states(stream.stream_id)
        if stream.legacy:
            outputs = tuple(TargetStatus(name, state, error) for name, (state, error) in sorted(states.items()))
            return StreamStatus(state=self._host.legacy_state(stream.stream_id)[0], outputs=outputs, **common)
        order = stream.order
        state = wire.EXPIRED if stream.expired else wire.LIVE if publisher else wire.WAITING_FOR_SIGNAL
        outputs = ()
        if order is not None:
            outputs = tuple(
                TargetStatus(target.id, wire.EXPIRED)
                if stream.expired
                else TargetStatus(target.id, wire.FAILED, stream.failed_outputs[target.id])
                if target.id in stream.failed_outputs
                else TargetStatus(target.id, *states.get(target.id, (wire.ACCEPTED, "")))
                for target in order.outputs
            )
            if recording_label(order) is not None:
                outputs += (self._recording_status(stream),)
        return StreamStatus(generation=order.generation if order else 0, state=state, outputs=outputs, **common)


# --- gRPC surface ----------------------------------------------------------------

def bearer_token(metadata: Iterable[tuple[str, object]]) -> str:
    for name, value in metadata:
        if name.lower() == "authorization" and isinstance(value, str) and value.startswith("Bearer "):
            return value[len("Bearer "):].strip()
    return ""


class StreamControlService:
    """condell.v1.StreamControl over raw bytes. Errors carry google.rpc.ErrorInfo with the contract reason."""

    def __init__(self, engine: StreamEngine, status_code: Callable[[str], object] = str) -> None:
        self.engine = engine
        self.status_code = status_code
        self._reads = threading.BoundedSemaphore(MAX_CONCURRENT_READS)

    def method_handlers(self) -> dict[str, Callable[[bytes, object], bytes]]:
        return {
            "Capabilities": self.capabilities,
            "Apply": self.apply,
            "Get": self.get,
            "List": self.list,
            "Stop": self.stop,
            "ListRecordings": self.list_recordings,
        }

    def stream_handlers(self) -> dict[str, Callable[[bytes, object], Iterator[bytes]]]:
        """The server-streaming methods."""
        return {"ReadRecording": self.read_recording}

    def capabilities(self, request: bytes, context: object) -> bytes:
        return wire.encode_capabilities(self.engine.capabilities())

    def apply(self, request: bytes, context: object) -> bytes:
        return self._run(context, lambda token: wire.encode_stream_status(
            self.engine.apply(token, wire.decode_apply_request(request))[0]
        ))

    def get(self, request: bytes, context: object) -> bytes:
        return self._run(context, lambda token: wire.encode_stream_status(
            self.engine.get(token, wire.decode_get_request(request))
        ))

    def list(self, request: bytes, context: object) -> bytes:
        return self._run(context, lambda token: wire.encode_list_response(
            self.engine.list(token, wire.decode_list_request(request))
        ))

    def stop(self, request: bytes, context: object) -> bytes:
        return self._run(context, lambda token: wire.encode_stream_status(
            self.engine.stop(token, *wire.decode_stop_request(request))
        ))

    def list_recordings(self, request: bytes, context: object) -> bytes:
        return self._run(context, lambda token: wire.encode_list_recordings_response(
            self.engine.list_recordings(token, wire.decode_list_recordings_request(request))
        ))

    def read_recording(self, request: bytes, context) -> Iterator[bytes]:
        """Server streaming: the final MPEG-TS of one part from the requested offset, in chunks of at most 1 MiB."""
        token = bearer_token(context.invocation_metadata())
        if not self._reads.acquire(blocking=False):
            self._abort(context, ControlError("RESOURCE_EXHAUSTED", "", "too many downloads at once"))
        try:
            for data, offset in self.engine.read_recording(token, *wire.decode_read_recording_request(request)):
                yield wire.encode_read_recording_chunk(data, offset)
        except wire.WireError:
            self._abort(context, ControlError("INVALID_ARGUMENT", "", "malformed request"))
        except ControlError as error:
            self._abort(context, error)
        finally:
            self._reads.release()

    def _run(self, context, action: Callable[[str], bytes]) -> bytes:
        token = bearer_token(context.invocation_metadata())
        try:
            return action(token)
        except wire.WireError:
            error = ControlError("INVALID_ARGUMENT", "", "malformed request")
        except ControlError as exc:
            error = exc
        self._abort(context, error)

    def _abort(self, context, error: ControlError) -> None:
        details = wire.encode_status_details(STATUS_CODES[error.code], error.message, error.reason)
        context.set_trailing_metadata((("grpc-status-details-bin", details),))
        context.abort(self.status_code(error.code), error.message)
        raise AssertionError("context.abort returned")  # grpc's abort always raises


def serve(service: StreamControlService, bind: str, *, grpc_module: object | None = None, max_workers: int = 8):
    """Serve StreamControl on ``bind``. grpc is imported only here."""
    if grpc_module is None:
        import grpc as grpc_module
    from concurrent import futures

    grpc = grpc_module
    service.status_code = lambda name: getattr(grpc.StatusCode, name)
    handlers = {
        name: grpc.unary_unary_rpc_method_handler(method) for name, method in service.method_handlers().items()
    }
    handlers.update(
        (name, grpc.unary_stream_rpc_method_handler(method)) for name, method in service.stream_handlers().items()
    )
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(wire.SERVICE, handlers),))
    if not server.add_insecure_port(bind):
        raise OSError(f"cannot bind condell StreamControl on {bind}")
    server.start()
    return server
