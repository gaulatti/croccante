#!/usr/bin/env python3
"""Private, authenticated lifecycle API for every Croccante program in this runtime.

Each program has its own requested state, publisher marker, destination
supervisors, filler pointer, as-aired capture and command journal, under
``$STATE_DIR/programs/<programId>/``. One program's Start, Stop, filler switch,
publisher or failure never touches another program's state.
"""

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
from urllib.parse import parse_qsl, unquote, urlsplit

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
from programs import (
    ProgramError,
    ProgramRegistry,
    PublishAuthorizer,
    maximum_from_environment,
    publish_token_secret_id,
    valid_program_id,
)


STATE_DIR = Path(os.environ.get("STATE_DIR", "/run/croccante"))
TOKEN_FILE = Path(os.environ.get("CONTROL_TOKEN_FILE", "/run/secrets/croccante-control-token"))
# Internal handover surface. Unset means disabled: every internal request is refused.
HANDOVER_TOKEN_FILE = os.environ.get("HANDOVER_TOKEN_FILE", "").strip()
CONTROL_BIND = os.environ.get("CONTROL_BIND", "0.0.0.0")
CONTROL_PORT = int(os.environ.get("CONTROL_PORT", "8081"))
PROGRAMS_PATH = "/v1/programs"
PROGRAM_PREFIX = "/v1/programs/"
# nginx-rtmp calls these over loopback only. They are not part of the bearer API.
PUBLISH_AUTH_PATH = "/internal/publish-auth"
PUBLISH_DONE_PATH = "/internal/publish-done"
PUBLISH_FORM_LIMIT = 4096
LOOPBACK_CLIENTS = frozenset({"127.0.0.1", "::1"})
FILLER_STORE_ROOT = Path(os.environ.get("FILLER_STORE_DIR", "/var/lib/croccante/fillers"))
EXACT_FILLER_PROFILES = os.environ.get("CROCCANTE_EXACT_FILLER_PROFILE", "0") == "1"
RELAY_SUPERVISOR = os.environ.get("RELAY_SUPERVISOR", "/usr/local/bin/relay-dest.sh")
# As-aired capture: always on, bounded by capture_runtime's storage limits, and failure-isolated.
CAPTURE_ROOT = Path("/var/lib/croccante/as-aired")
CAPTURE_INTERVAL_SECONDS = 1.0
METRICS = {"success": 0, "failure": 0, "conflict": 0}
DESTINATION_METRICS = {"success": 0, "invalid": 0, "unavailable": 0, "conflict": 0}
PUBLISH_METRICS = {"accepted": 0, "refused": 0, "ended": 0}
# Keys Croccante does not know in a destination request, ignored rather than
# refused (gaulatti/ariston#217), by bounded level.
DESTINATION_UNKNOWN_KEYS = {"request": 0, "selection": 0, "destination": 0}
DESTINATION_REQUEST_KEYS = frozenset({"commandId", "version", "destinations"})
# Durable lifecycle record for restart recovery (croccante#48-2). It lives on a volume, so it outlives
# the container. One record per program, under programs/<programId>/session.json. It holds the requested
# state, identities, the filler version and the destination references (id, secret, pinned version).
# It never holds a resolved URL.
PERSISTENT_STATE_DIR = Path(os.environ.get("CROCCANTE_STATE_DIR", "/var/lib/croccante/state"))
SESSION_RECORD_SCHEMA = 1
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


def increment_counter(path: Path) -> None:
    """Bump a non-negative integer counter file that relay_metrics reads."""
    path.parent.mkdir(parents=True, exist_ok=True)
    value = read_text(path, "0")
    atomic_write(path, str(int(value) + 1 if value.isdigit() else 1))


def load_json(path: Path) -> dict[str, object] | None:
    raw = read_text(path)
    if not raw:
        return None
    try:
        value = json.loads(raw)
        return value if isinstance(value, dict) else None
    except json.JSONDecodeError:
        return None


class Program:
    """Everything one program owns. Built once, on the first authenticated PUT for its identifier."""

    def __init__(self, program_id: str, directory: Path) -> None:
        self.program_id = program_id
        self.directory = directory
        self.control_dir = directory / "control"
        self.metrics_dir = directory / "metrics"
        self.publisher_file = directory / "publisher"
        self.publisher_seen_file = directory / "publisher.seen"
        for path in (self.control_dir / "commands", self.control_dir / "destination-commands", self.metrics_dir / "hooks"):
            path.mkdir(parents=True, exist_ok=True)
        if not (self.control_dir / "requested.state").exists():
            atomic_write(self.control_dir / "requested.state", "stopped")
        self.filler = FillerStore(FILLER_STORE_ROOT, program_id, exact_profiles=EXACT_FILLER_PROFILES)
        self.destinations = DestinationRuntime(program_id, directory, RELAY_SUPERVISOR)
        # Each program records under its own directory. The storage and retention
        # bounds are shared across every program's directory under CAPTURE_ROOT.
        self.capture = CaptureRuntime(CAPTURE_ROOT / program_id, shared_root=CAPTURE_ROOT)
        self.lock = threading.RLock()
        self.preparation_lock = threading.Lock()


REGISTRY: ProgramRegistry[Program] = ProgramRegistry(STATE_DIR, maximum_from_environment(os.environ), Program)


def destination_provider():
    global DESTINATION_PROVIDER
    if DESTINATION_PROVIDER is None:
        DESTINATION_PROVIDER = provider_from_environment()
    return DESTINATION_PROVIDER


def publish_token(program_id: str) -> str:
    return str(destination_provider().current(publish_token_secret_id(program_id))["token"])


PUBLISHER = PublishAuthorizer(is_known=lambda name: REGISTRY.get(name) is not None, lookup_token=publish_token)


def count_unknown_destination_key(level: str) -> None:
    DESTINATION_UNKNOWN_KEYS[level] += 1


def pid_alive(path: Path) -> bool:
    try:
        os.kill(int(read_text(path)), 0)
        return True
    except (ValueError, ProcessLookupError, PermissionError, OSError):
        return False


def requested_state(program: Program) -> str:
    return read_text(program.control_dir / "requested.state", "stopped")


def destination_state(program: Program) -> list[dict[str, object]]:
    try:
        count = int(read_text(program.directory / "dest.count", "0"))
    except ValueError:
        count = 0

    destinations = []
    for index in range(1, count + 1):
        mode = read_text(program.directory / f"dest-{index}.state", "unknown")
        supervisor_healthy = pid_alive(program.directory / f"dest-{index}.wrapper.pid")
        ffmpeg_healthy = pid_alive(program.directory / f"dest-{index}.ffmpeg.pid")
        destinations.append(
            {
                "index": index,
                "id": read_text(program.directory / f"dest-{index}.id") or None,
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


def on_air_state(program: Program) -> dict[str, object]:
    """Read-only answer to "may a deploy replace this container now?" (croccante#39), per program."""
    state = current_state(program)
    mode = str(state["mode"])
    safe = mode in SAFE_TO_REPLACE_MODES
    return {
        "programId": program.program_id,
        "onAir": not safe,
        "safeToReplace": safe,
        "mode": mode,
        "requestedState": state["requestedState"],
        "actualState": state["actualState"],
    }


def load_last_command(program: Program) -> dict[str, object] | None:
    raw = read_text(program.control_dir / "last-command.json")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"result": "invalid-state"}


def current_state(program: Program) -> dict[str, object]:
    requested = requested_state(program)
    destinations = destination_state(program)
    publisher_connected = program.publisher_file.exists()
    publisher_seen = program.publisher_seen_file.exists()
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

    active_filler = read_text(program.control_dir / "active-filler.version")
    active_destinations = program.destinations.active
    return {
        "programId": program.program_id,
        "requestedState": requested,
        "actualState": actual,
        "sessionId": read_text(program.control_dir / "session.id") or None,
        "startedAt": read_text(program.control_dir / "started.at") or None,
        "stoppedAt": read_text(program.control_dir / "stopped.at") or None,
        "publisherConnected": publisher_connected,
        "mode": mode,
        "destinations": destinations,
        "destinationConfiguration": {
            "version": active_destinations.selection.version,
            "selectionHash": active_destinations.selection.selection_hash,
            "count": len(active_destinations.destinations),
        } if active_destinations else None,
        "lastCommand": load_last_command(program),
        "filler": program.filler.public_state(active_filler) if active_filler else None,
        "lastPreparation": load_json(program.control_dir / "last-preparation.json"),
        **({"fillerProfileContractVersion": 2} if program.filler.exact_profiles else {}),
    }


def command_record_path(program: Program, key: str) -> Path:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return program.control_dir / "commands" / f"{digest}.json"


def destination_record_path(program: Program, key: str) -> Path:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return program.control_dir / "destination-commands" / f"{digest}.json"


def record_command(program: Program, key: str, record: dict[str, object]) -> None:
    atomic_write(command_record_path(program, key), json.dumps(record, separators=(",", ":"), sort_keys=True))
    atomic_write(program.control_dir / "last-command.json", json.dumps(record, separators=(",", ":"), sort_keys=True))
    atomic_write(program.control_dir / "last.sequence", str(record["sequence"]))


def session_record_path(program_id: str) -> Path:
    return PERSISTENT_STATE_DIR / "programs" / program_id / "session.json"


def persist_session(
    program: Program,
    requested: str,
    *,
    session_id: str | None = None,
    started_at: str | None = None,
    stopped_at: str | None = None,
    filler_version: str | None = None,
    selection: DestinationSelection | None = None,
) -> None:
    """Write the program's durable lifecycle record. It holds references only, never a resolved URL (croccante#48-2)."""
    record = {
        "schema": SESSION_RECORD_SCHEMA,
        "programId": program.program_id,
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
    target = session_record_path(program.program_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(canonical_json(record) + "\n")
    os.replace(temporary, target)


def load_session_record(program_id: str) -> dict[str, object] | None:
    raw = read_text(session_record_path(program_id))
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        print(f"[control] session record for program={program_id} is unreadable; nothing is re-adopted", flush=True)
        return None
    return value if isinstance(value, dict) else None


def readopt_program(program: Program) -> None:
    """Re-adopt one program's session that was started before this process ran (croccante#48-2).

    The filler and the pinned destination references come from the durable record. Each destination URL
    is resolved again from its pinned secret version and reaches only a supervisor's process environment.
    If that cannot be done, the requested state stays started and the session reports failed, so health
    shows it instead of a silent stop.
    """
    record = load_session_record(program.program_id)
    if record is None or record.get("requestedState") != "started":
        return
    filler_version = record.get("fillerVersion")
    reason: str | None = None
    try:
        if not isinstance(filler_version, str) or not program.filler.ready_for_start(filler_version):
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
        program.destinations.activate(resolve_destinations(selection))
    except (DestinationError, PreparationError, OSError, AttributeError, KeyError, TypeError, ValueError) as exc:
        reason = getattr(exc, "reason", type(exc).__name__)
    if isinstance(record.get("sessionId"), str):
        atomic_write(program.control_dir / "session.id", record["sessionId"])
    if isinstance(record.get("startedAt"), str):
        atomic_write(program.control_dir / "started.at", record["startedAt"])
    if isinstance(filler_version, str):
        atomic_write(program.control_dir / "active-filler.version", filler_version)
    atomic_write(program.control_dir / "requested.state", "started")
    if reason is None:
        capture_started(program, str(filler_version))
        print(f"[control] re-adopted the started session for program={program.program_id}", flush=True)
    else:
        print(
            f"[control] session re-adoption failed for program={program.program_id} ({reason}); "
            "requested state stays started",
            flush=True,
        )


def readopt_session() -> None:
    """Re-adopt every program that has a durable record, up to the program maximum."""
    root = PERSISTENT_STATE_DIR / "programs"
    try:
        names = sorted(entry.name for entry in root.iterdir() if entry.is_dir())
    except OSError:
        return
    for name in names:
        if not valid_program_id(name):
            continue
        try:
            program = REGISTRY.create(name)
        except ProgramError:
            print("[control] program limit reached; a recorded program is not re-adopted", flush=True)
            continue
        with program.lock:
            readopt_program(program)


def resolve_destinations(selection: DestinationSelection):
    try:
        resolved = resolve_selection(selection, destination_provider())
    except DestinationError as exc:
        outcome = "unavailable" if exc.reason in {"secret_unavailable", "provider_unavailable"} else "invalid"
        DESTINATION_METRICS[outcome] += 1
        raise
    DESTINATION_METRICS["success"] += 1
    return resolved


def capture_started(program: Program, filler_version: str) -> None:
    def action() -> None:
        manifest = program.filler.manifest(filler_version)
        active = program.destinations.active
        program.capture.start(
            profile=manifest["profile"],
            destination_count=len(active.destinations),
            configuration_hash=active.selection.selection_hash,
        )

    program.capture.guard(action)


def capture_tick(program: Program) -> None:
    """Tell the program's capture what its relay is doing: source and each destination's state."""

    def action() -> None:
        state = current_state(program)
        application = read_text(program.publisher_file)
        live = (
            f"rtmp://127.0.0.1:1935/{application}/{program.program_id}"
            if state["mode"] == "live" and application
            else None
        )
        version = read_text(program.control_dir / "active-filler.version")
        filler = str(program.filler.version_dir(version) / "filler.flv") if state["mode"] == "filler" and version else None
        program.capture.tick(
            live_source=live,
            filler_source=filler,
            destinations=[str(item["mode"]) for item in state["destinations"]],
        )

    program.capture.guard(action)


def run_capture() -> None:
    while True:
        time.sleep(CAPTURE_INTERVAL_SECONDS)
        for _program_id, program in REGISTRY.items():
            capture_tick(program)


def apply_command(
    program: Program,
    action: str,
    key: str,
    sequence: int,
    filler_version: str | None,
    destination_selection: DestinationSelection | None,
) -> tuple[int, dict[str, object]]:
    prior_path = command_record_path(program, key)
    if prior_path.exists():
        prior = json.loads(read_text(prior_path))
        selection_hash = destination_selection.selection_hash if destination_selection else None
        if (
            prior.get("action") != action
            or prior.get("fillerVersion") != filler_version
            or prior.get("destinationSelectionHash") != selection_hash
        ):
            state = current_state(program)
            state["error"] = "idempotency key was reused for another command"
            return 409, state
        state = current_state(program)
        state["commandResult"] = {**prior, "duplicate": True}
        return 200, state

    last_sequence = int(read_text(program.control_dir / "last.sequence", "0"))
    if sequence <= last_sequence:
        state = current_state(program)
        state["error"] = "command sequence is not newer than the last accepted command"
        state["lastAcceptedSequence"] = last_sequence
        return 409, state

    current = requested_state(program)
    if action == "start":
        if destination_selection is None:
            state = current_state(program)
            state["error"] = "a bounded destination selection is required"
            return 400, state
        try:
            prepared = bool(filler_version and program.filler.ready_for_start(filler_version))
        except PreparationError:
            prepared = False
        if not prepared:
            state = current_state(program)
            state["error"] = "requested filler version is not prepared"
            return 409, state
        if current == "started":
            active_destinations = program.destinations.active
            if (
                read_text(program.control_dir / "active-filler.version") != filler_version
                or active_destinations is None
                or active_destinations.selection.selection_hash != destination_selection.selection_hash
            ):
                state = current_state(program)
                state["error"] = "active session is bound to another immutable configuration"
                return 409, state
            result = "already-started"
        else:
            try:
                resolved = resolve_destinations(destination_selection)
                program.destinations.activate(resolved)
            except DestinationError as exc:
                state = current_state(program)
                state["error"] = exc.reason
                return 503 if exc.reason in {"secret_unavailable", "provider_unavailable"} else 422, state
            try:
                session_id = str(uuid.uuid4())
                started_at = now()
                atomic_write(program.control_dir / "session.id", session_id)
                atomic_write(program.control_dir / "started.at", started_at)
                (program.control_dir / "stopped.at").unlink(missing_ok=True)
                program.publisher_seen_file.unlink(missing_ok=True)
                if program.publisher_file.exists():
                    atomic_write(program.publisher_seen_file, now())
                atomic_write(program.control_dir / "active-filler.version", filler_version)
                # The durable record is written before the public transition, so a committed start is
                # re-adopted after a restart and a failed write leaves nothing to re-adopt.
                persist_session(
                    program, "started", session_id=session_id, started_at=started_at,
                    filler_version=filler_version, selection=destination_selection,
                )
                # Commit the public lifecycle transition last. Supervisors
                # cannot open destinations while this remains stopped.
                atomic_write(program.control_dir / "requested.state", "started")
            except OSError:
                program.destinations.deactivate()
                try:
                    persist_session(program, "stopped", stopped_at=now())
                except OSError:
                    pass
                state = current_state(program)
                state["error"] = "runtime_activation_failed"
                return 503, state
            result = "started"
            capture_started(program, filler_version)
    else:
        if current == "stopped":
            result = "already-stopped"
            program.destinations.deactivate()
        else:
            stopped_at = now()
            # Persist the stop first: a restart must never re-adopt a session the operator stopped.
            try:
                persist_session(program, "stopped", stopped_at=stopped_at)
            except OSError:
                state = current_state(program)
                state["error"] = "runtime_state_unwritable"
                return 503, state
            atomic_write(program.control_dir / "requested.state", "stopped")
            program.publisher_seen_file.unlink(missing_ok=True)
            (program.control_dir / "active-filler.version").unlink(missing_ok=True)
            atomic_write(program.control_dir / "stopped.at", stopped_at)
            program.destinations.deactivate()
            result = "stopped"
            program.capture.stop()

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
    record_command(program, key, record)

    if action == "stop" and result == "stopped":
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            state = current_state(program)
            if state["actualState"] == "stopped":
                break
            time.sleep(0.1)

    state = current_state(program)
    state["commandResult"] = record
    return 200, state


class ControlHandoverOps:
    """Binds the handover module to one program's real runtime state."""

    def __init__(self, program: Program) -> None:
        self.program = program

    def binding(self) -> ProgramBinding:
        program = self.program
        active = program.destinations.active
        return ProgramBinding(
            requested_state=requested_state(program),
            session_id=read_text(program.control_dir / "session.id") or None,
            filler_version=read_text(program.control_dir / "active-filler.version") or None,
            destinations=active.selection if active else None,
        )

    def is_stopped(self) -> bool:
        return requested_state(self.program) == "stopped"

    def known_filler(self, version: str) -> bool:
        try:
            return self.program.filler.ready_for_start(version)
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
        program = self.program
        if requested_state(program) != "stopped":
            atomic_write(program.control_dir / "requested.state", "stopped")
            atomic_write(program.control_dir / "stopped.at", now())
            program.destinations.deactivate()
            program.capture.stop()
        else:
            program.destinations.deactivate()

    def release_publisher(self) -> None:
        self.program.publisher_seen_file.unlink(missing_ok=True)
        (self.program.control_dir / "active-filler.version").unlink(missing_ok=True)


def admit_publisher(name: str, application: str) -> None:
    """Record an admitted publisher for its program. Only the publish-auth route calls this."""
    program = REGISTRY.get(name)
    if program is None:
        return
    with program.lock:
        atomic_write(program.publisher_file, application)
        atomic_write(program.publisher_seen_file, now())
        increment_counter(program.metrics_dir / "hooks" / "publisher-connect.total")


def release_publisher(name: str, application: str) -> None:
    """Clear a publisher that nginx reports as gone. A different application's publisher is left alone."""
    program = REGISTRY.get(name)
    if program is None:
        return
    with program.lock:
        if read_text(program.publisher_file) != application:
            return
        program.publisher_file.unlink(missing_ok=True)
        increment_counter(program.metrics_dir / "hooks" / "publisher-disconnect.total")


def mcp_endpoint():
    """The MCP endpoint, built on first use so the MCP SDK is imported only for this route."""
    global MCP_ENDPOINT
    with MCP_LOCK:
        if MCP_ENDPOINT is None:
            from mcp_server import McpEndpoint

            MCP_ENDPOINT = McpEndpoint(
                authorize=pompeii_client.authorizer_from_environment().authorize,
                readers=Readers(destinations=all_destination_state, as_aired=all_as_aired, health=all_health),
                server_version=os.environ.get("CROCCANTE_BUILD_VERSION", "development"),
                resource_metadata_url=f"{MCP_PUBLIC_BASE_URL}/.well-known/oauth-protected-resource",
            )
        return MCP_ENDPOINT


def all_destination_state() -> list[dict[str, object]]:
    return [{**row, "programId": program_id} for program_id, program in REGISTRY.items() for row in destination_state(program)]


def all_as_aired() -> dict[str, object]:
    return {program_id: program.capture.snapshot() for program_id, program in REGISTRY.items()}


def all_health() -> dict[str, object]:
    return {"programs": [current_state(program) for _program_id, program in REGISTRY.items()]}


def split_program_path(path: str) -> tuple[str, list[str]] | None:
    """(programId, rest-of-path segments) for /v1/programs/{programId}/..., or None."""
    if not path.startswith(PROGRAM_PREFIX):
        return None
    encoded, _, rest = path[len(PROGRAM_PREFIX):].partition("/")
    return unquote(encoded), rest.split("/") if rest else []


def program_summaries() -> list[dict[str, object]]:
    return [on_air_state(program) | {"requestedState": requested_state(program)} for _pid, program in REGISTRY.items()]


def publish_metric_lines() -> list[str]:
    lines = [
        "# HELP croccante_ingest_publish_auth_total Publish admissions decided by the runtime, by outcome.",
        "# TYPE croccante_ingest_publish_auth_total counter",
    ]
    for outcome in ("accepted", "refused"):
        lines.append(f'croccante_ingest_publish_auth_total{{outcome="{outcome}"}} {PUBLISH_METRICS[outcome]}')
    lines += [
        "# HELP croccante_ingest_publisher_ended_total Publisher disconnects reported by nginx.",
        "# TYPE croccante_ingest_publisher_ended_total counter",
        f"croccante_ingest_publisher_ended_total {PUBLISH_METRICS['ended']}",
    ]
    return lines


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
        # bind address, actions, and response codes.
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

    def send_empty(self, status: int) -> None:
        self.record_metric(status)
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def send_metrics(self) -> None:
        programs = [(program_id, program.directory) for program_id, program in REGISTRY.items()]
        try:
            body = (
                relay_metrics.collect(programs)
                + self.filler_metrics()
                + relay_metrics.render_program_captures(
                    [(program_id, program.capture.snapshot()) for program_id, program in REGISTRY.items()]
                )
                + "\n".join(publish_metric_lines()) + "\n"
                + mcp_metrics.render()
                + handover_api.render_metrics()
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
        """Internal handover and release routes. The handover module decides every answer.

        Release names its program in the path. Export names it with ``?program=<id>`` (or is implied
        when the runtime holds exactly one program). Import names it in the document's ``programId``.
        """
        self.begin_metric(handover_api.route_label(path))
        body: bytes | None = b""
        if method == "PUT":
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                length = 0
            body = None if length > handover_api.MAX_BODY_BYTES else self.rfile.read(max(length, 0))
        handover_token = read_text(Path(HANDOVER_TOKEN_FILE)) if HANDOVER_TOKEN_FILE else ""
        control_token = read_text(TOKEN_FILE)
        if not handover_api.authorized(self.headers, control_token, handover_token):
            # Let the handover module count and answer the refusal, for any program.
            status, payload = handover_api.handle(
                method, path, self.headers, body, program_id="",
                control_token=control_token, handover_token=handover_token, ops=None,
            )
            self.send_json(status, payload)
            return
        program_id = self.handover_program_id(method, path, body)
        program = REGISTRY.get(program_id) if program_id else None
        if program is None and program_id and method == "PUT":
            try:
                program = REGISTRY.create(program_id)
            except ProgramError as exc:
                self.send_json(409 if exc.reason == "program_limit_reached" else 400, {"error": exc.reason})
                return
        if program is None:
            self.send_json(404, {"error": "program not found"})
            return
        with program.lock:
            status, payload = handover_api.handle(
                method, path, self.headers, body,
                program_id=program.program_id,
                control_token=control_token,
                handover_token=handover_token,
                ops=ControlHandoverOps(program),
            )
        self.send_json(status, payload)

    def handover_program_id(self, method: str, path: str, body: bytes | None) -> str:
        prefix = handover_api.INTERNAL_PREFIX + "programs/"
        if path.startswith(prefix) and path.endswith(handover_api.RELEASE_SUFFIX):
            candidate = unquote(path[len(prefix):-len(handover_api.RELEASE_SUFFIX)])
        else:
            candidate = ""
            if method == "PUT":
                try:
                    document = json.loads(body or b"")
                except ValueError:
                    document = None
                if isinstance(document, dict) and isinstance(document.get("programId"), str):
                    candidate = document["programId"]
            if not candidate:
                candidate = dict(parse_qsl(urlsplit(self.path).query)).get("program", "")
            if not candidate:
                known = REGISTRY.items()
                candidate = known[0][0] if len(known) == 1 else ""
        return candidate if valid_program_id(candidate) else ""

    def authenticated(self) -> bool:
        expected = read_text(TOKEN_FILE)
        supplied = self.headers.get("Authorization", "")
        return bool(expected) and hmac.compare_digest(supplied, f"Bearer {expected}")

    def require_token(self) -> bool:
        if not self.authenticated():
            self.send_json(401, {"error": "unauthorized"})
            return False
        return True

    def known_program(self, program_id: str) -> Program | None:
        """The program for a GET or POST. An unknown program is never created by those methods."""
        program = REGISTRY.get(program_id)
        if program is None:
            self.send_json(404, {"error": "program not found"})
        return program

    def read_body(self, limit: int) -> bytes | None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = 0
        if length < 2 or length > limit:
            return None
        return self.rfile.read(length)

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
        if path == PROGRAMS_PATH:
            self.begin_metric("programs")
            if not self.require_token():
                return
            self.send_json(200, {"maximumPrograms": REGISTRY.maximum, "programs": program_summaries()})
            return
        split = split_program_path(path)
        parts = split[1] if split else []
        route = (
            "filler" if parts[:1] == ["fillers"]
            else "session" if parts == ["session"]
            else "on-air" if parts == ["on-air"]
            else "unknown"
        )
        self.begin_metric(route)
        if not self.require_token():
            return
        if split is None:
            self.send_json(404, {"error": "not found"})
            return
        program = self.known_program(split[0])
        if program is None:
            return
        if parts == ["on-air"]:
            self.send_json(200, on_air_state(program))
            return
        if parts[:1] == ["fillers"] and len(parts) == 2 and parts[1]:
            try:
                state = program.filler.public_state(unquote(parts[1]))
            except PreparationError:
                self.send_json(404, {"error": "not found"})
                return
            self.send_json(200 if state["ready"] else 404, state)
            return
        if parts != ["session"]:
            self.send_json(404, {"error": "not found"})
            return
        self.send_json(200, current_state(program))

    def filler_metrics(self) -> str:
        programs = REGISTRY.items()
        lines = [
            "# HELP croccante_filler_preparation_total Filler preparation outcomes.",
            "# TYPE croccante_filler_preparation_total counter",
        ]
        for outcome in ("success", "failure", "conflict"):
            lines.append(f'croccante_filler_preparation_total{{outcome="{outcome}"}} {METRICS[outcome]}')
        lines += [
            "# HELP croccante_filler_prepared_versions Prepared version inventory.",
            "# TYPE croccante_filler_prepared_versions gauge",
        ]
        for program_id, program in programs:
            prepared = sum(
                1 for child in program.filler.program_root.iterdir()
                if child.is_dir() and not child.name.startswith(".") and program.filler.manifest(child.name)
            )
            lines.append(f'croccante_filler_prepared_versions{{program="{program_id}"}} {prepared}')
        lines += [
            "# HELP croccante_filler_active_version Whether a session has a bound filler.",
            "# TYPE croccante_filler_active_version gauge",
        ]
        for program_id, program in programs:
            active = 1 if read_text(program.control_dir / "active-filler.version") else 0
            lines.append(f'croccante_filler_active_version{{program="{program_id}"}} {active}')
        lines += [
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
        split = split_program_path(path)
        parts = split[1] if split else []
        route = "destinations" if parts[:1] == ["destinations"] else "filler"
        self.begin_metric(route)
        if not self.require_token():
            return
        if split is None or len(parts) != 2 or not parts[1] or parts[0] not in ("destinations", "fillers"):
            self.send_json(404, {"error": "not found"})
            return
        program_id, version = split[0], unquote(parts[1])
        if not valid_program_id(program_id) or not version or "/" in version:
            self.send_json(404, {"error": "not found"})
            return
        key = self.headers.get("Idempotency-Key", "").strip()
        body = self.read_body(65536) if key and len(key) <= 200 else None
        if not key or len(key) > 200 or body is None:
            self.send_json(400, {"error": "bounded body and Idempotency-Key are required"})
            return
        if parts[0] == "destinations":
            self.put_destinations(program_id, version, key, body)
        else:
            self.put_filler(program_id, version, key, body)

    def create_program(self, program_id: str) -> Program | None:
        """The program for an authenticated PUT, created on first use. None when the runtime is full."""
        try:
            return REGISTRY.create(program_id)
        except ProgramError:
            self.send_json(409, {"error": "program limit reached"})
            return None

    def put_destinations(self, program_id: str, version: str, key: str, body: bytes) -> None:
        try:
            request = json.loads(body)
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
        program = self.create_program(program_id)
        if program is None:
            return
        with program.lock:
            if requested_state(program) != "stopped":
                DESTINATION_METRICS["conflict"] += 1
                self.send_json(409, {"error": "destination reconfiguration requires a stopped session"})
                return
            record_path = destination_record_path(program, key)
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

    def put_filler(self, program_id: str, version: str, key: str, body: bytes) -> None:
        try:
            request = json.loads(body)
            if not isinstance(request, dict) or request.get("commandId") != key:
                raise ValueError
        except (json.JSONDecodeError, ValueError):
            self.send_json(400, {"error": "invalid preparation request"})
            return
        program = self.create_program(program_id)
        if program is None:
            return
        atomic_write(program.control_dir / "last-preparation.json", canonical_json({
            "version": version, "status": "preparing", "ready": False,
            "acceptedAt": now(),
        }))
        try:
            with program.preparation_lock:
                result = program.filler.prepare(version, request, now())
                program.filler.cleanup(read_text(program.control_dir / "active-filler.version") or None)
        except PreparationError as exc:
            outcome = "conflict" if exc.reason == "version-conflict" else "failure"
            METRICS[outcome] += 1
            failure = {"version": version, "status": "failed", "ready": False, "reason": exc.reason, "failedAt": now()}
            atomic_write(program.control_dir / "last-preparation.json", canonical_json(failure))
            self.send_json(409 if outcome == "conflict" else 422, failure)
            return
        METRICS["success"] += 1
        atomic_write(program.control_dir / "last-preparation.json", canonical_json(result))
        self.send_json(200, result)

    def do_POST(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == MCP_PATH:
            self.send_mcp()
            return
        if path in (PUBLISH_AUTH_PATH, PUBLISH_DONE_PATH):
            self.handle_publish_callback(path)
            return
        if handover_api.is_internal(path):
            self.send_handover("POST", path)
            return
        if self.send_oauth("POST"):
            return
        split = split_program_path(path)
        parts = split[1] if split else []
        route = "start" if parts == ["session", "start"] else "stop" if parts == ["session", "stop"] else "unknown"
        self.begin_metric(route)
        if not self.require_token():
            return
        if split is None or route == "unknown":
            self.send_json(404, {"error": "not found"})
            return
        program = self.known_program(split[0])
        if program is None:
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
        action = parts[1]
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
        with program.lock:
            status, payload = apply_command(program, action, key, sequence, filler_version, destination_selection)
        self.send_json(status, payload)

    def handle_publish_callback(self, path: str) -> None:
        """nginx-rtmp's on_publish (publish-auth) and on_publish_done callbacks, loopback only.

        A publisher is admitted with 200 only for a known program, an allowed
        application, and that program's token. Every other answer is 403 and
        nginx drops the publisher.
        """
        self.begin_metric("publish-auth" if path == PUBLISH_AUTH_PATH else "publish-done")
        if self.client_address[0] not in LOOPBACK_CLIENTS:
            self.send_json(404, {"error": "not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            length = -1
        if not 0 < length <= PUBLISH_FORM_LIMIT:
            if path == PUBLISH_AUTH_PATH:
                PUBLISH_METRICS["refused"] += 1
                self.send_empty(403)
            else:
                self.send_empty(400)
            return
        try:
            fields = dict(parse_qsl(self.rfile.read(length).decode("utf-8"), keep_blank_values=True))
        except UnicodeDecodeError:
            fields = {}
        name = fields.get("name", "")
        application = fields.get("app", "")
        if path == PUBLISH_DONE_PATH:
            release_publisher(name, application)
            PUBLISH_METRICS["ended"] += 1
            self.send_empty(200)
            return
        if PUBLISHER.authorize(name, application, fields.get("token", "")):
            admit_publisher(name, application)
            PUBLISH_METRICS["accepted"] += 1
            self.send_empty(200)
            return
        PUBLISH_METRICS["refused"] += 1
        self.send_empty(403)


def main() -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    REGISTRY.root.mkdir(parents=True, exist_ok=True)
    threading.Thread(target=run_capture, name="as-aired-capture", daemon=True).start()

    def stop_runtime(*_args: object) -> None:
        for _program_id, program in REGISTRY.items():
            program.capture.stop()
            program.capture.wait(10)
            program.destinations.deactivate()
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, stop_runtime)
    signal.signal(signal.SIGINT, stop_runtime)
    # Re-adopt before the lifecycle API accepts a request, so no command races the restart (croccante#48-2).
    readopt_session()
    server = ThreadingHTTPServer((CONTROL_BIND, CONTROL_PORT), Handler)
    print(f"[control] listening on {CONTROL_BIND}:{CONTROL_PORT} maximum_programs={REGISTRY.maximum}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
