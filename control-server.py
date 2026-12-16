#!/usr/bin/env python3
"""Private, authenticated lifecycle API for one Croccante program."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import signal
import time
import threading
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, quote, unquote, urlsplit

from capture_runtime import CaptureRuntime
from destination_runtime import DestinationRuntime
from destination_store import (
    DestinationError,
    DestinationSelection,
    parse_selection,
    provider_from_environment,
    resolve_selection,
)
import handover as handover_api
import mcp_metrics
import mcp_oauth
import pompeii_client
import relay_metrics
from filler_store import FillerStore, PreparationError, canonical_json
from handover import HandoverError, ProgramBinding
from mcp_auth import Reply
from mcp_tools import Readers


STATE_DIR = Path(os.environ.get("STATE_DIR", "/run/croccante"))
CONTROL_DIR = STATE_DIR / "control"
HOOK_DIR = STATE_DIR / "hooks"
PROGRAM_ID = os.environ["PROGRAM_ID"]
TOKEN_FILE = Path(os.environ.get("CONTROL_TOKEN_FILE", "/run/secrets/croccante-control-token"))
# Internal handover surface. Unset means disabled: every internal request is refused.
HANDOVER_TOKEN_FILE = os.environ.get("HANDOVER_TOKEN_FILE", "").strip()
CONTROL_BIND = os.environ.get("CONTROL_BIND", "0.0.0.0")
CONTROL_PORT = int(os.environ.get("CONTROL_PORT", "8081"))
PROGRAM_PATH = f"/v1/programs/{quote(PROGRAM_ID, safe='')}/session"
FILLER_PATH = f"/v1/programs/{quote(PROGRAM_ID, safe='')}/fillers/"
ON_AIR_PATH = f"/v1/programs/{quote(PROGRAM_ID, safe='')}/on-air"
DESTINATION_PATH = f"/v1/programs/{quote(PROGRAM_ID, safe='')}/destinations/"
FILLER_STORE = FillerStore(
    Path(os.environ.get("FILLER_STORE_DIR", "/var/lib/croccante/fillers")), PROGRAM_ID,
    exact_profiles=os.environ.get("CROCCANTE_EXACT_FILLER_PROFILE", "0") == "1",
)
METRICS = {"success": 0, "failure": 0, "conflict": 0}
DESTINATION_METRICS = {"success": 0, "invalid": 0, "unavailable": 0, "conflict": 0}
# Keys Croccante does not know in a destination request, ignored rather than
# refused (gaulatti/ariston#217), by bounded level.
DESTINATION_UNKNOWN_KEYS = {"request": 0, "selection": 0, "destination": 0}
DESTINATION_REQUEST_KEYS = frozenset({"commandId", "version", "destinations"})


def count_unknown_destination_key(level: str) -> None:
    DESTINATION_UNKNOWN_KEYS[level] += 1
# As-aired capture: always on, bounded by capture_runtime's storage limits, and failure-isolated.
CAPTURE_ROOT = Path("/var/lib/croccante/as-aired")
CAPTURE_INTERVAL_SECONDS = 1.0
RTMP_APP = os.environ.get("RTMP_APP", "live")
# Durable lifecycle record for restart recovery (croccante#48-2). It lives on a volume, so it outlives
# the container. It holds the requested state, identities, the filler version and the destination
# references (id, secret, pinned version). It never holds a resolved URL.
PERSISTENT_STATE_DIR = Path(os.environ.get("CROCCANTE_STATE_DIR", "/var/lib/croccante/state"))
SESSION_RECORD = PERSISTENT_STATE_DIR / "session.json"
SESSION_RECORD_SCHEMA = 1
CAPTURE = CaptureRuntime(CAPTURE_ROOT)
COMMAND_LOCK = threading.RLock()
PREPARATION_LOCK = threading.Lock()
DESTINATION_RUNTIME = DestinationRuntime(STATE_DIR, os.environ.get("RELAY_SUPERVISOR", "/usr/local/bin/relay-dest.sh"))
DESTINATION_PROVIDER = None
# MCP endpoint and OAuth sign-in proxy. Cognito is optional: without it, /oauth/authorize answers 503.
MCP_PATH = "/mcp"
MCP_BODY_LIMIT = 65536
MCP_PUBLIC_BASE_URL = os.environ.get("MCP_PUBLIC_BASE_URL", "https://croccante.gaulatti.com").strip()
_COGNITO_AUTHORIZE_URL = os.environ.get("MCP_COGNITO_AUTHORIZE_URL", "").strip()
_COGNITO_TOKEN_URL = os.environ.get("MCP_COGNITO_TOKEN_URL", "").strip()
_COGNITO_CLIENT_ID = os.environ.get("MCP_COGNITO_CLIENT_ID", "").strip()
MCP_COGNITO = (
    mcp_oauth.CognitoConfig(_COGNITO_AUTHORIZE_URL, _COGNITO_TOKEN_URL, _COGNITO_CLIENT_ID)
    if _COGNITO_AUTHORIZE_URL and _COGNITO_TOKEN_URL and _COGNITO_CLIENT_ID
    else None
)
MCP_OAUTH = mcp_oauth.OAuthProxy(
    public_base_url=MCP_PUBLIC_BASE_URL,
    cognito=MCP_COGNITO,
    exchange=mcp_oauth.make_cognito_exchange(MCP_COGNITO) if MCP_COGNITO else None,
)
MCP_ENDPOINT = None
MCP_LOCK = threading.Lock()


def now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def read_text(path: Path, default: str = "") -> str:
    try:
        return path.read_text(encoding="utf-8").strip()
    except (FileNotFoundError, OSError):
        return default


def atomic_write(path: Path, value: str) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(f"{value}\n", encoding="utf-8")
    os.replace(temporary, path)


def pid_alive(path: Path) -> bool:
    try:
        os.kill(int(read_text(path)), 0)
        return True
    except (ValueError, ProcessLookupError, PermissionError, OSError):
        return False


def requested_state() -> str:
    return read_text(CONTROL_DIR / "requested.state", "stopped")


def destination_state() -> list[dict[str, object]]:
    try:
        count = int(read_text(STATE_DIR / "dest.count", "0"))
    except ValueError:
        count = 0

    destinations = []
    for index in range(1, count + 1):
        mode = read_text(STATE_DIR / f"dest-{index}.state", "unknown")
        supervisor_healthy = pid_alive(STATE_DIR / f"dest-{index}.wrapper.pid")
        ffmpeg_healthy = pid_alive(STATE_DIR / f"dest-{index}.ffmpeg.pid")
        destinations.append(
            {
                "index": index,
                "id": read_text(STATE_DIR / f"dest-{index}.id") or None,
                "mode": mode,
                "supervisorHealthy": supervisor_healthy,
                "publisherProcessHealthy": ffmpeg_healthy,
            }
        )
    return destinations


# Modes in which at least one destination may be carrying picture: a deploy that
# stops the container now would cut the broadcast. "stopping" and "failed" count
# because an output may still be running; only an idle or publisher-less relay
# is safe to replace.
SAFE_TO_REPLACE_MODES = frozenset({"idle", "waiting-for-publisher"})


def on_air_state() -> dict[str, object]:
    """Read-only answer to "may a deploy replace this container now?" (croccante#39)."""
    state = current_state()
    mode = str(state["mode"])
    safe = mode in SAFE_TO_REPLACE_MODES
    return {
        "programId": PROGRAM_ID,
        "onAir": not safe,
        "safeToReplace": safe,
        "mode": mode,
        "requestedState": state["requestedState"],
        "actualState": state["actualState"],
    }


def load_last_command() -> dict[str, object] | None:
    raw = read_text(CONTROL_DIR / "last-command.json")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"result": "invalid-state"}


def current_state() -> dict[str, object]:
    requested = requested_state()
    destinations = destination_state()
    publisher_connected = (HOOK_DIR / "publisher").exists()
    publisher_seen = (HOOK_DIR / "publisher.seen").exists()
    ffmpeg_running = any(item["publisherProcessHealthy"] for item in destinations)
    wrappers_healthy = bool(destinations) and all(item["supervisorHealthy"] for item in destinations)
    modes = {str(item["mode"]) for item in destinations}

    if requested == "stopped":
        mode = "stopping" if ffmpeg_running or any(item["mode"] != "idle" for item in destinations) else "idle"
        actual = "stopping" if mode == "stopping" else "stopped"
    elif not wrappers_healthy:
        mode = "failed"
        actual = "failed"
    elif publisher_connected:
        mode = "live" if "relaying" in modes else "failed" if modes == {"backoff"} else "waiting-for-publisher"
        actual = "failed" if mode == "failed" else "started"
    elif publisher_seen:
        mode = "filler" if "filler" in modes else "failed" if modes == {"backoff"} else "waiting-for-publisher"
        actual = "failed" if mode == "failed" else "started"
    else:
        mode = "waiting-for-publisher"
        actual = "started"

    active_filler = read_text(CONTROL_DIR / "active-filler.version")
    active_destinations = DESTINATION_RUNTIME.active
    return {
        "programId": PROGRAM_ID,
        "requestedState": requested,
        "actualState": actual,
        "sessionId": read_text(CONTROL_DIR / "session.id") or None,
        "startedAt": read_text(CONTROL_DIR / "started.at") or None,
        "stoppedAt": read_text(CONTROL_DIR / "stopped.at") or None,
        "publisherConnected": publisher_connected,
        "mode": mode,
        "destinations": destinations,
        "destinationConfiguration": {
            "version": active_destinations.selection.version,
            "selectionHash": active_destinations.selection.selection_hash,
            "count": len(active_destinations.destinations),
        } if active_destinations else None,
        "lastCommand": load_last_command(),
        "filler": FILLER_STORE.public_state(active_filler) if active_filler else None,
        "lastPreparation": load_json(CONTROL_DIR / "last-preparation.json"),
        **({"fillerProfileContractVersion": 2} if FILLER_STORE.exact_profiles else {}),
    }


def load_json(path: Path) -> dict[str, object] | None:
    raw = read_text(path)
    if not raw:
        return None
    try:
        value = json.loads(raw)
        return value if isinstance(value, dict) else None
    except json.JSONDecodeError:
        return None


def command_record_path(key: str) -> Path:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return CONTROL_DIR / "commands" / f"{digest}.json"


def destination_record_path(key: str) -> Path:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return CONTROL_DIR / "destination-commands" / f"{digest}.json"


def record_command(key: str, record: dict[str, object]) -> None:
    atomic_write(command_record_path(key), json.dumps(record, separators=(",", ":"), sort_keys=True))
    atomic_write(CONTROL_DIR / "last-command.json", json.dumps(record, separators=(",", ":"), sort_keys=True))
    atomic_write(CONTROL_DIR / "last.sequence", str(record["sequence"]))


def persist_session(
    requested: str,
    *,
    session_id: str | None = None,
    started_at: str | None = None,
    stopped_at: str | None = None,
    filler_version: str | None = None,
    selection: DestinationSelection | None = None,
) -> None:
    """Write the durable lifecycle record. It holds references only, never a resolved URL (croccante#48-2)."""
    record = {
        "schema": SESSION_RECORD_SCHEMA,
        "programId": PROGRAM_ID,
        "requestedState": requested,
        "sessionId": session_id,
        "startedAt": started_at,
        "stoppedAt": stopped_at,
        "fillerVersion": filler_version,
        "destinationVersion": selection.version if selection else None,
        "destinationSelectionHash": selection.selection_hash if selection else None,
        "destinations": [
            {"id": item.destination_id, "secretId": item.secret_id, "versionId": item.version_id}
            for item in selection.references
        ] if selection else [],
    }
    PERSISTENT_STATE_DIR.mkdir(parents=True, exist_ok=True)
    temporary = SESSION_RECORD.with_name(f".{SESSION_RECORD.name}.{os.getpid()}.tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(canonical_json(record) + "\n")
    os.replace(temporary, SESSION_RECORD)


def load_session_record() -> dict[str, object] | None:
    raw = read_text(SESSION_RECORD)
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        print("[control] session record is unreadable; nothing is re-adopted", flush=True)
        return None
    return value if isinstance(value, dict) else None


def readopt_session() -> None:
    """Re-adopt a session that was started before this process ran (croccante#48-2).

    The filler and the pinned destination references come from the durable record. Each destination URL
    is resolved again from its pinned secret version and reaches only a supervisor's process environment.
    If that cannot be done, the requested state stays started and the session reports failed, so health
    shows it instead of a silent stop.
    """
    record = load_session_record()
    if record is None or record.get("requestedState") != "started":
        return
    filler_version = record.get("fillerVersion")
    reason: str | None = None
    try:
        if not isinstance(filler_version, str) or not FILLER_STORE.ready_for_start(filler_version):
            raise DestinationError("filler_not_prepared")
        references = record.get("destinations")
        selection = parse_selection({
            "version": record.get("destinationVersion"),
            "destinations": [
                {"id": item.get("id"), "secretId": item.get("secretId"), "versionId": item.get("versionId")}
                for item in references
            ] if isinstance(references, list) else None,
        })
        if selection.selection_hash != record.get("destinationSelectionHash"):
            raise DestinationError("selection_hash_mismatch")
        DESTINATION_RUNTIME.activate(resolve_destinations(selection))
    except (DestinationError, PreparationError, OSError, AttributeError, KeyError, TypeError, ValueError) as exc:
        reason = getattr(exc, "reason", type(exc).__name__)
    if isinstance(record.get("sessionId"), str):
        atomic_write(CONTROL_DIR / "session.id", record["sessionId"])
    if isinstance(record.get("startedAt"), str):
        atomic_write(CONTROL_DIR / "started.at", record["startedAt"])
    if isinstance(filler_version, str):
        atomic_write(CONTROL_DIR / "active-filler.version", filler_version)
    atomic_write(CONTROL_DIR / "requested.state", "started")
    if reason is None:
        capture_started(str(filler_version))
        print(f"[control] re-adopted the started session for program={PROGRAM_ID}", flush=True)
    else:
        print(f"[control] session re-adoption failed ({reason}); requested state stays started", flush=True)


def destination_provider():
    global DESTINATION_PROVIDER
    if DESTINATION_PROVIDER is None:
        DESTINATION_PROVIDER = provider_from_environment()
    return DESTINATION_PROVIDER


def resolve_destinations(selection: DestinationSelection):
    try:
        resolved = resolve_selection(selection, destination_provider())
    except DestinationError as exc:
        outcome = "unavailable" if exc.reason in {"secret_unavailable", "provider_unavailable"} else "invalid"
        DESTINATION_METRICS[outcome] += 1
        raise
    DESTINATION_METRICS["success"] += 1
    return resolved


def capture_started(filler_version: str) -> None:
    def action() -> None:
        manifest = FILLER_STORE.manifest(filler_version)
        active = DESTINATION_RUNTIME.active
        CAPTURE.start(
            profile=manifest["profile"],
            destination_count=len(active.destinations),
            configuration_hash=active.selection.selection_hash,
        )

    CAPTURE.guard(action)


def capture_tick() -> None:
    """Tell the capture what the relay is doing: its source and each destination's state."""

    def action() -> None:
        state = current_state()
        stream = read_text(HOOK_DIR / "publisher")
        live = f"rtmp://127.0.0.1:1935/{RTMP_APP}/{stream}" if state["mode"] == "live" and stream else None
        version = read_text(CONTROL_DIR / "active-filler.version")
        filler = str(FILLER_STORE.version_dir(version) / "filler.flv") if state["mode"] == "filler" and version else None
        CAPTURE.tick(
            live_source=live,
            filler_source=filler,
            destinations=[str(item["mode"]) for item in state["destinations"]],
        )

    CAPTURE.guard(action)


def run_capture() -> None:
    while True:
        time.sleep(CAPTURE_INTERVAL_SECONDS)
        capture_tick()


def apply_command(
    action: str,
    key: str,
    sequence: int,
    filler_version: str | None,
    destination_selection: DestinationSelection | None,
) -> tuple[int, dict[str, object]]:
    prior_path = command_record_path(key)
    if prior_path.exists():
        prior = json.loads(read_text(prior_path))
        selection_hash = destination_selection.selection_hash if destination_selection else None
        if (
            prior.get("action") != action
            or prior.get("fillerVersion") != filler_version
            or prior.get("destinationSelectionHash") != selection_hash
        ):
            state = current_state()
            state["error"] = "idempotency key was reused for another command"
            return 409, state
        state = current_state()
        state["commandResult"] = {**prior, "duplicate": True}
        return 200, state

    last_sequence = int(read_text(CONTROL_DIR / "last.sequence", "0"))
    if sequence <= last_sequence:
        state = current_state()
        state["error"] = "command sequence is not newer than the last accepted command"
        state["lastAcceptedSequence"] = last_sequence
        return 409, state

    current = requested_state()
    if action == "start":
        if destination_selection is None:
            state = current_state()
            state["error"] = "a bounded destination selection is required"
            return 400, state
        try:
            prepared = bool(filler_version and FILLER_STORE.ready_for_start(filler_version))
        except PreparationError:
            prepared = False
        if not prepared:
            state = current_state()
            state["error"] = "requested filler version is not prepared"
            return 409, state
        if current == "started":
            active_destinations = DESTINATION_RUNTIME.active
            if (
                read_text(CONTROL_DIR / "active-filler.version") != filler_version
                or active_destinations is None
                or active_destinations.selection.selection_hash != destination_selection.selection_hash
            ):
                state = current_state()
                state["error"] = "active session is bound to another immutable configuration"
                return 409, state
            result = "already-started"
        else:
            try:
                resolved = resolve_destinations(destination_selection)
                DESTINATION_RUNTIME.activate(resolved)
            except DestinationError as exc:
                state = current_state()
                state["error"] = exc.reason
                return 503 if exc.reason in {"secret_unavailable", "provider_unavailable"} else 422, state
            try:
                session_id = str(uuid.uuid4())
                started_at = now()
                atomic_write(CONTROL_DIR / "session.id", session_id)
                atomic_write(CONTROL_DIR / "started.at", started_at)
                (CONTROL_DIR / "stopped.at").unlink(missing_ok=True)
                (HOOK_DIR / "publisher.seen").unlink(missing_ok=True)
                if (HOOK_DIR / "publisher").exists():
                    atomic_write(HOOK_DIR / "publisher.seen", now())
                atomic_write(CONTROL_DIR / "active-filler.version", filler_version)
                # The durable record is written before the public transition, so a committed start is
                # re-adopted after a restart and a failed write leaves nothing to re-adopt.
                persist_session(
                    "started", session_id=session_id, started_at=started_at,
                    filler_version=filler_version, selection=destination_selection,
                )
                # Commit the public lifecycle transition last. Supervisors
                # cannot open destinations while this remains stopped.
                atomic_write(CONTROL_DIR / "requested.state", "started")
            except OSError:
                DESTINATION_RUNTIME.deactivate()
                try:
                    persist_session("stopped", stopped_at=now())
                except OSError:
                    pass
                state = current_state()
                state["error"] = "runtime_activation_failed"
                return 503, state
            result = "started"
            capture_started(filler_version)
    else:
        if current == "stopped":
            result = "already-stopped"
            DESTINATION_RUNTIME.deactivate()
        else:
            stopped_at = now()
            # Persist the stop first: a restart must never re-adopt a session the operator stopped.
            try:
                persist_session("stopped", stopped_at=stopped_at)
            except OSError:
                state = current_state()
                state["error"] = "runtime_state_unwritable"
                return 503, state
            atomic_write(CONTROL_DIR / "requested.state", "stopped")
            (HOOK_DIR / "publisher.seen").unlink(missing_ok=True)
            (CONTROL_DIR / "active-filler.version").unlink(missing_ok=True)
            atomic_write(CONTROL_DIR / "stopped.at", stopped_at)
            DESTINATION_RUNTIME.deactivate()
            result = "stopped"
            CAPTURE.stop()

    record = {
        "id": key,
        "sequence": sequence,
        "action": action,
        "result": result,
        "acceptedAt": now(),
        "fillerVersion": filler_version if action == "start" else None,
        "destinationVersion": destination_selection.version if destination_selection else None,
        "destinationSelectionHash": destination_selection.selection_hash if destination_selection else None,
        "destinationCount": len(destination_selection.references) if destination_selection else None,
    }
    record_command(key, record)

    if action == "stop" and result == "stopped":
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            state = current_state()
            if state["actualState"] == "stopped":
                break
            time.sleep(0.1)

    state = current_state()
    state["commandResult"] = record
    return 200, state


class ControlHandoverOps:
    """Binds the handover module to this program's real runtime state."""

    def binding(self) -> ProgramBinding:
        active = DESTINATION_RUNTIME.active
        return ProgramBinding(
            requested_state=requested_state(),
            session_id=read_text(CONTROL_DIR / "session.id") or None,
            filler_version=read_text(CONTROL_DIR / "active-filler.version") or None,
            destinations=active.selection if active else None,
        )

    def is_stopped(self) -> bool:
        return requested_state() == "stopped"

    def known_filler(self, version: str) -> bool:
        try:
            return FILLER_STORE.ready_for_start(version)
        except PreparationError:
            return False

    def known_secret(self, secret_id: str, version_id: str) -> bool:
        # Resolution is used only to confirm the exact version exists; the secret
        # value is discarded here and never reaches a handover document.
        try:
            destination_provider().get(secret_id, version_id)
        except DestinationError as exc:
            if exc.reason in handover_api.UNAVAILABLE_REASONS:
                raise HandoverError(exc.reason) from exc
            return False
        except Exception as exc:
            raise HandoverError("secret_unavailable") from exc
        return True

    def now(self) -> str:
        return handover_api.format_timestamp(datetime.now(timezone.utc))

    def release_outputs(self) -> None:
        # Same transition as Stop, without waiting on the publisher: outputs go first.
        if requested_state() != "stopped":
            atomic_write(CONTROL_DIR / "requested.state", "stopped")
            atomic_write(CONTROL_DIR / "stopped.at", now())
            DESTINATION_RUNTIME.deactivate()
            CAPTURE.stop()
        else:
            DESTINATION_RUNTIME.deactivate()

    def release_publisher(self) -> None:
        (HOOK_DIR / "publisher.seen").unlink(missing_ok=True)
        (CONTROL_DIR / "active-filler.version").unlink(missing_ok=True)


CONTROL_HANDOVER_OPS = ControlHandoverOps()


def mcp_endpoint():
    """The MCP endpoint, built on first use so the MCP SDK is imported only for this route."""
    global MCP_ENDPOINT
    with MCP_LOCK:
        if MCP_ENDPOINT is None:
            from mcp_server import McpEndpoint

            MCP_ENDPOINT = McpEndpoint(
                authorize=pompeii_client.authorizer_from_environment().authorize,
                readers=Readers(destinations=destination_state, as_aired=CAPTURE.snapshot, health=current_state),
                server_version=os.environ.get("CROCCANTE_BUILD_VERSION", "development"),
                resource_metadata_url=f"{MCP_PUBLIC_BASE_URL}/.well-known/oauth-protected-resource",
            )
        return MCP_ENDPOINT


class Handler(BaseHTTPRequestHandler):
    server_version = "croccante-control"
    sys_version = ""

    def begin_metric(self, route: str) -> None:
        self._metric_route = route
        self._metric_started = time.monotonic()

    def record_metric(self, status: int) -> None:
        if status < 300:
            result = "success"
        elif status == 400:
            result = "invalid"
        elif status == 401:
            result = "unauthorized"
        elif status == 404:
            result = "not_found"
        elif status == 409:
            result = "conflict"
        else:
            result = "error"
        relay_metrics.record_control_request(
            self.command,
            getattr(self, "_metric_route", "unknown"),
            result,
            time.monotonic() - getattr(self, "_metric_started", time.monotonic()),
        )

    def log_message(self, format_string: str, *args: object) -> None:
        # Do not log request headers or bodies. The entrypoint emits only the
        # bind address, program identifier, actions, and response codes.
        status = args[1] if len(args) > 1 else "-"
        print(f"[control] {self.command} {urlsplit(self.path).path} {status}", flush=True)

    def send_json(self, status: int, payload: dict[str, object]) -> None:
        body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.record_metric(status)
        self.send_response(status)
        if status == 401:
            self.send_header("WWW-Authenticate", "Bearer")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def send_metrics(self) -> None:
        try:
            body = (
                relay_metrics.collect() + self.filler_metrics() + relay_metrics.render_capture(CAPTURE.snapshot())
                + mcp_metrics.render() + handover_api.render_metrics()
            ).encode("utf-8")
        except Exception:
            self.send_json(500, {"error": "metrics unavailable"})
            return
        self.record_metric(200)
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def read_mcp_body(self) -> bytes | None:
        """The request body, or None when it exceeds the bounded size."""
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length > MCP_BODY_LIMIT:
            return None
        return self.rfile.read(length) if length > 0 else b""

    def send_reply(self, reply: Reply) -> None:
        self.send_response(reply.status)
        for name, value in reply.headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(reply.body)))
        self.end_headers()
        self.wfile.write(reply.body)

    def send_mcp(self) -> None:
        body = self.read_mcp_body()
        if body is None:
            self.send_reply(Reply(413, (("Content-Type", "application/json"),), b'{"error":"request too large"}'))
            return
        self.send_reply(mcp_endpoint().handle_post(self.client_address[0], self.headers.get("Authorization"), body))

    def send_oauth(self, method: str) -> bool:
        """Answer an OAuth sign-in route. Returns False when the path is not one of them."""
        parts = urlsplit(self.path)
        if not mcp_oauth.handles(parts.path):
            return False
        body = self.read_mcp_body() if method == "POST" else b""
        if body is None:
            self.send_reply(Reply(413, (("Content-Type", "application/json"),), b'{"error":"request too large"}'))
            return True
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        self.send_reply(MCP_OAUTH.handle(method, parts.path, query, self.headers, body))
        return True

    def send_handover(self, method: str, path: str) -> None:
        """Internal handover and release routes. The handover module decides every answer."""
        self.begin_metric(handover_api.route_label(path))
        body: bytes | None = b""
        if method == "PUT":
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            body = None if length > handover_api.MAX_BODY_BYTES else self.rfile.read(max(length, 0))
        handover_token = read_text(Path(HANDOVER_TOKEN_FILE)) if HANDOVER_TOKEN_FILE else ""
        with COMMAND_LOCK:
            status, payload = handover_api.handle(
                method, path, self.headers, body,
                program_id=PROGRAM_ID,
                control_token=read_text(TOKEN_FILE),
                handover_token=handover_token,
                ops=CONTROL_HANDOVER_OPS,
            )
        self.send_json(status, payload)

    def authenticated(self) -> bool:
        expected = read_text(TOKEN_FILE)
        supplied = self.headers.get("Authorization", "")
        return bool(expected) and hmac.compare_digest(supplied, f"Bearer {expected}")

    def authorize_and_scope(self) -> bool:
        if not self.authenticated():
            self.send_json(401, {"error": "unauthorized"})
            return False
        path = urlsplit(self.path).path
        prefix = "/v1/programs/"
        if not path.startswith(prefix):
            self.send_json(404, {"error": "not found"})
            return False
        encoded_program = path[len(prefix):].split("/", 1)[0]
        if unquote(encoded_program) != PROGRAM_ID:
            self.send_json(404, {"error": "program not found"})
            return False
        return True

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/metrics":
            self.begin_metric("metrics")
            if not self.authenticated():
                self.send_json(401, {"error": "unauthorized"})
                return
            self.send_metrics()
            return
        if path == MCP_PATH:
            self.send_reply(Reply(405, (("Allow", "POST"),), b""))
            return
        if handover_api.is_internal(path):
            self.send_handover("GET", path)
            return
        if self.send_oauth("GET"):
            return
        route = (
            "filler" if path.startswith(FILLER_PATH)
            else "session" if path == PROGRAM_PATH
            else "on-air" if path == ON_AIR_PATH
            else "unknown"
        )
        self.begin_metric(route)
        if not self.authorize_and_scope():
            return
        if path == ON_AIR_PATH:
            self.send_json(200, on_air_state())
            return
        if path.startswith(FILLER_PATH):
            version = unquote(path[len(FILLER_PATH):])
            try:
                state = FILLER_STORE.public_state(version)
            except PreparationError:
                self.send_json(404, {"error": "not found"})
                return
            self.send_json(200 if state["ready"] else 404, state)
            return
        if path != PROGRAM_PATH:
            self.send_json(404, {"error": "not found"})
            return
        self.send_json(200, current_state())

    def filler_metrics(self) -> str:
        prepared = sum(
            1 for child in FILLER_STORE.program_root.iterdir()
            if child.is_dir() and not child.name.startswith(".") and FILLER_STORE.manifest(child.name)
        )
        active = 1 if read_text(CONTROL_DIR / "active-filler.version") else 0
        lines = [
            "# HELP croccante_filler_preparation_total Filler preparation outcomes.",
            "# TYPE croccante_filler_preparation_total counter",
        ]
        for outcome in ("success", "failure", "conflict"):
            lines.append(f'croccante_filler_preparation_total{{outcome="{outcome}"}} {METRICS[outcome]}')
        lines += [
            "# HELP croccante_filler_prepared_versions Prepared version inventory.",
            "# TYPE croccante_filler_prepared_versions gauge",
            f"croccante_filler_prepared_versions {prepared}",
            "# HELP croccante_filler_active_version Whether a session has a bound filler.",
            "# TYPE croccante_filler_active_version gauge",
            f"croccante_filler_active_version {active}",
            "# HELP croccante_destination_resolution_total Destination configuration resolution outcomes.",
            "# TYPE croccante_destination_resolution_total counter",
        ]
        for outcome in ("success", "invalid", "unavailable", "conflict"):
            lines.append(f'croccante_destination_resolution_total{{outcome="{outcome}"}} {DESTINATION_METRICS[outcome]}')
        lines += [
            "# HELP croccante_destination_unknown_keys_total Destination request keys Croccante does not know, ignored.",
            "# TYPE croccante_destination_unknown_keys_total counter",
        ]
        for level in ("request", "selection", "destination"):
            lines.append(f'croccante_destination_unknown_keys_total{{level="{level}"}} {DESTINATION_UNKNOWN_KEYS[level]}')
        return "\n".join(lines) + "\n"

    def do_PUT(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if handover_api.is_internal(path):
            self.send_handover("PUT", path)
            return
        route = "destinations" if path.startswith(DESTINATION_PATH) else "filler"
        self.begin_metric(route)
        if not self.authorize_and_scope():
            return
        if path.startswith(DESTINATION_PATH):
            version = unquote(path[len(DESTINATION_PATH):])
            if not version or "/" in version:
                self.send_json(404, {"error": "not found"})
                return
            key = self.headers.get("Idempotency-Key", "").strip()
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            if not key or len(key) > 200 or length < 2 or length > 65536:
                self.send_json(400, {"error": "bounded body and Idempotency-Key are required"})
                return
            try:
                request = json.loads(self.rfile.read(length))
                if not isinstance(request, dict) or not DESTINATION_REQUEST_KEYS <= set(request) or request.get("commandId") != key:
                    raise ValueError
                selection = parse_selection(
                    {"version": request["version"], "destinations": request["destinations"]},
                    expected_version=version,
                    on_unknown=count_unknown_destination_key,
                )
                for _key in set(request) - DESTINATION_REQUEST_KEYS:
                    count_unknown_destination_key("request")
            except (json.JSONDecodeError, ValueError, DestinationError) as exc:
                if isinstance(exc, DestinationError):
                    DESTINATION_METRICS["invalid"] += 1
                self.send_json(400, {"error": "invalid destination configuration"})
                return
            with COMMAND_LOCK:
                if requested_state() != "stopped":
                    DESTINATION_METRICS["conflict"] += 1
                    self.send_json(409, {"error": "destination reconfiguration requires a stopped session"})
                    return
                record_path = destination_record_path(key)
                if record_path.exists():
                    prior = load_json(record_path)
                    if prior is None or prior.get("selectionHash") != selection.selection_hash:
                        DESTINATION_METRICS["conflict"] += 1
                        self.send_json(409, {"error": "idempotency key was reused for another configuration"})
                        return
                    self.send_json(200, {**prior, "duplicate": True})
                    return
                try:
                    resolved = resolve_destinations(selection)
                except DestinationError as exc:
                    self.send_json(503 if exc.reason in {"secret_unavailable", "provider_unavailable"} else 422, {"error": exc.reason})
                    return
                record = {
                    "id": key,
                    "version": selection.version,
                    "selectionHash": selection.selection_hash,
                    "destinationCount": len(resolved.destinations),
                    "result": "validated",
                    "acceptedAt": now(),
                }
                atomic_write(record_path, canonical_json(record))
                self.send_json(200, record)
            return
        if not path.startswith(FILLER_PATH):
            self.send_json(404, {"error": "not found"})
            return
        version = unquote(path[len(FILLER_PATH):])
        if not version or "/" in version:
            self.send_json(404, {"error": "not found"})
            return
        key = self.headers.get("Idempotency-Key", "").strip()
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if not key or len(key) > 200 or length < 2 or length > 65536:
            self.send_json(400, {"error": "bounded body and Idempotency-Key are required"})
            return
        try:
            request = json.loads(self.rfile.read(length))
            if not isinstance(request, dict) or request.get("commandId") != key:
                raise ValueError
        except (json.JSONDecodeError, ValueError):
            self.send_json(400, {"error": "invalid preparation request"})
            return
        atomic_write(CONTROL_DIR / "last-preparation.json", canonical_json({
            "version": version, "status": "preparing", "ready": False,
            "acceptedAt": now(),
        }))
        try:
            with PREPARATION_LOCK:
                result = FILLER_STORE.prepare(version, request, now())
                FILLER_STORE.cleanup(read_text(CONTROL_DIR / "active-filler.version") or None)
        except PreparationError as exc:
            outcome = "conflict" if exc.reason == "version-conflict" else "failure"
            METRICS[outcome] += 1
            failure = {"version": version, "status": "failed", "ready": False, "reason": exc.reason, "failedAt": now()}
            atomic_write(CONTROL_DIR / "last-preparation.json", canonical_json(failure))
            self.send_json(409 if outcome == "conflict" else 422, failure)
            return
        METRICS["success"] += 1
        atomic_write(CONTROL_DIR / "last-preparation.json", canonical_json(result))
        self.send_json(200, result)

    def do_POST(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == MCP_PATH:
            self.send_mcp()
            return
        if handover_api.is_internal(path):
            self.send_handover("POST", path)
            return
        if self.send_oauth("POST"):
            return
        start_path = f"{PROGRAM_PATH}/start"
        stop_path = f"{PROGRAM_PATH}/stop"
        route = "start" if path == start_path else "stop" if path == stop_path else "unknown"
        self.begin_metric(route)
        if not self.authorize_and_scope():
            return
        if path not in (start_path, stop_path):
            self.send_json(404, {"error": "not found"})
            return
        key = self.headers.get("Idempotency-Key", "").strip()
        sequence_text = self.headers.get("X-Command-Sequence", "").strip()
        if not key or len(key) > 200:
            self.send_json(400, {"error": "a bounded Idempotency-Key is required"})
            return
        try:
            sequence = int(sequence_text)
            if sequence < 1:
                raise ValueError
        except ValueError:
            self.send_json(400, {"error": "X-Command-Sequence must be a positive integer"})
            return
        action = path.rsplit("/", 1)[1]
        filler_version = self.headers.get("X-Filler-Version", "").strip() or None
        destination_selection = None
        if action == "start":
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            if length < 2 or length > 65536:
                self.send_json(400, {"error": "a bounded destination selection is required"})
                return
            try:
                destination_selection = parse_selection(
                    json.loads(self.rfile.read(length)),
                    on_unknown=count_unknown_destination_key,
                )
            except (json.JSONDecodeError, DestinationError):
                DESTINATION_METRICS["invalid"] += 1
                self.send_json(400, {"error": "invalid destination selection"})
                return
        with COMMAND_LOCK:
            status, payload = apply_command(action, key, sequence, filler_version, destination_selection)
        self.send_json(status, payload)


def main() -> None:
    CONTROL_DIR.mkdir(parents=True, exist_ok=True)
    (CONTROL_DIR / "commands").mkdir(exist_ok=True)
    (CONTROL_DIR / "destination-commands").mkdir(exist_ok=True)
    if not (CONTROL_DIR / "requested.state").exists():
        atomic_write(CONTROL_DIR / "requested.state", "stopped")
    threading.Thread(target=run_capture, name="as-aired-capture", daemon=True).start()

    def stop_runtime(*_args: object) -> None:
        CAPTURE.stop()
        CAPTURE.wait(10)
        DESTINATION_RUNTIME.deactivate()
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, stop_runtime)
    signal.signal(signal.SIGINT, stop_runtime)
    # Re-adopt before the lifecycle API accepts a request, so no command races the restart (croccante#48-2).
    readopt_session()
    server = ThreadingHTTPServer((CONTROL_BIND, CONTROL_PORT), Handler)
    print(f"[control] listening on {CONTROL_BIND}:{CONTROL_PORT} for program={PROGRAM_ID}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
