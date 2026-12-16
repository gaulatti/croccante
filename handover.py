#!/usr/bin/env python3
"""Program handover: a non-secret export, a validating import, and ordered release.

The wire contract is contracts/handover-v1.schema.json. A handover document
carries identifiers only: the bound filler version, the destination references
(destination id, secret id, secret version id) and the selection hash. It never
carries a secret value, a resolved output URL, a stream key or a host.

This module is pure. It owns no sockets, files or clocks: the control server
passes in a ``HandoverOperations`` implementation, so every decision here runs
under unit tests with fakes.
"""

from __future__ import annotations

import hmac
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from urllib.parse import unquote

from destination_store import DestinationError, DestinationSelection, parse_selection
from filler_store import IDENTIFIER as FILLER_VERSION

SCHEMA_VERSION = "handover-v1"
HANDOVER_PATH = "/internal/handover"
RELEASE_SUFFIX = "/release"
INTERNAL_PREFIX = "/internal/"
MAX_BODY_BYTES = 65536
# Release order is part of the contract: a destination key must be freed before
# the publisher slot that could feed it is handed over, so two colours never
# hold the same destination at once.
RELEASE_ORDER = ("outputs", "publisher")
UNAVAILABLE_REASONS = frozenset({"secret_unavailable", "provider_unavailable"})

TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$")
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
SHA256 = re.compile(r"^[0-9a-f]{64}$")

TOP_KEYS = frozenset({"schemaVersion", "programId", "exportedAt", "session", "filler", "destinations"})
SESSION_KEYS = frozenset({"requestedState", "sessionId"})
FILLER_KEYS = frozenset({"activeVersion"})
DESTINATION_KEYS = frozenset({"version", "selectionHash", "references"})
REFERENCE_KEYS = frozenset({"id", "secretId", "versionId"})


class HandoverError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class ProgramBinding:
    """What the program is bound to right now. Only a started program binds anything."""

    requested_state: str
    session_id: str | None
    filler_version: str | None
    destinations: DestinationSelection | None


def format_timestamp(moment: datetime) -> str:
    """UTC with at most millisecond precision, the precision the schema accepts."""
    utc = moment.astimezone(timezone.utc)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"


def export_document(program_id: str, binding: ProgramBinding, exported_at: str) -> dict[str, object]:
    """Serialise a binding. A stopped program exports no bindings: nothing is live to hand over."""
    if binding.requested_state not in ("started", "stopped"):
        raise HandoverError("invalid_state")
    started = binding.requested_state == "started"
    if started and (binding.filler_version is None or binding.destinations is None):
        raise HandoverError("incomplete_binding")
    selection = binding.destinations if started else None
    return {
        "schemaVersion": SCHEMA_VERSION,
        "programId": program_id,
        "exportedAt": exported_at,
        "session": {"requestedState": binding.requested_state, "sessionId": binding.session_id},
        "filler": {"activeVersion": binding.filler_version if started else None},
        "destinations": {
            "version": selection.version if selection else None,
            "selectionHash": selection.selection_hash if selection else None,
            "references": [
                {"id": item.destination_id, "secretId": item.secret_id, "versionId": item.version_id}
                for item in selection.references
            ] if selection else [],
        },
    }


def _exact(value: object, keys: frozenset[str]) -> dict:
    if not isinstance(value, dict) or set(value) != keys:
        raise HandoverError("invalid_document")
    return value


def import_document(
    document: object,
    *,
    program_id: str,
    known_filler: Callable[[str], bool],
    known_secret: Callable[[str, str], bool],
) -> dict[str, object]:
    """Validate a handover document and return its canonical form.

    Every filler and secret version it names must already be known locally, or the
    whole document is refused. ``known_secret`` may raise HandoverError with an
    unavailable reason, which propagates unchanged so the caller can answer 503.
    """
    if isinstance(document, dict) and document.get("schemaVersion") != SCHEMA_VERSION:
        raise HandoverError("unsupported_schema_version")
    top = _exact(document, TOP_KEYS)
    if top["programId"] != program_id:
        raise HandoverError("program_mismatch")
    exported_at = top["exportedAt"]
    if not isinstance(exported_at, str) or not TIMESTAMP.fullmatch(exported_at):
        raise HandoverError("invalid_document")

    session = _exact(top["session"], SESSION_KEYS)
    state = session["requestedState"]
    session_id = session["sessionId"]
    if state not in ("started", "stopped"):
        raise HandoverError("invalid_document")
    if session_id is not None and (not isinstance(session_id, str) or not UUID.fullmatch(session_id)):
        raise HandoverError("invalid_document")

    filler = _exact(top["filler"], FILLER_KEYS)
    destinations = _exact(top["destinations"], DESTINATION_KEYS)
    if state == "stopped":
        if (
            filler["activeVersion"] is not None
            or destinations["version"] is not None
            or destinations["selectionHash"] is not None
            or destinations["references"] != []
        ):
            raise HandoverError("invalid_document")
        return export_document(program_id, ProgramBinding("stopped", session_id, None, None), exported_at)

    active = filler["activeVersion"]
    if not isinstance(active, str) or not FILLER_VERSION.fullmatch(active):
        raise HandoverError("invalid_document")
    references = destinations["references"]
    if not isinstance(references, list):
        raise HandoverError("invalid_document")
    try:
        selection = parse_selection({
            "version": destinations["version"],
            "destinations": [
                {"id": item["id"], "secretId": item["secretId"], "versionId": item["versionId"]}
                for item in (_exact(reference, REFERENCE_KEYS) for reference in references)
            ],
        })
    except DestinationError as exc:
        raise HandoverError("invalid_document") from exc
    if selection.selection_hash != destinations["selectionHash"]:
        raise HandoverError("selection_hash_mismatch")

    if not known_filler(active):
        raise HandoverError("unknown_filler_version")
    for reference in selection.references:
        if not known_secret(reference.secret_id, reference.version_id):
            raise HandoverError("unknown_secret_version")
    return export_document(program_id, ProgramBinding("started", session_id, active, selection), exported_at)


def release(release_outputs: Callable[[], None], release_publisher: Callable[[], None]) -> tuple[str, ...]:
    """Release outputs first, then the publisher. A failed step stops the sequence."""
    try:
        release_outputs()
    except Exception as exc:
        raise HandoverError("outputs_release_failed") from exc
    try:
        release_publisher()
    except Exception as exc:
        raise HandoverError("publisher_release_failed") from exc
    return RELEASE_ORDER


def authorized(headers: Mapping[str, str], control_token: str, handover_token: str) -> bool:
    """Both the control bearer token and the separate handover token must match.

    An empty configured token means the surface is disabled, so nothing matches.
    """
    if not control_token or not handover_token:
        return False
    supplied_bearer = str(headers.get("Authorization", "")).encode("utf-8")
    supplied_handover = str(headers.get("X-Handover-Token", "")).encode("utf-8")
    bearer = hmac.compare_digest(supplied_bearer, f"Bearer {control_token}".encode("utf-8"))
    handover = hmac.compare_digest(supplied_handover, handover_token.encode("utf-8"))
    return bool(bearer) & bool(handover)


def is_internal(path: str) -> bool:
    return path == HANDOVER_PATH or path.startswith(INTERNAL_PREFIX)


def route_label(path: str) -> str:
    if path.startswith(INTERNAL_PREFIX) and path.endswith(RELEASE_SUFFIX):
        return "release"
    return "handover" if path == HANDOVER_PATH else "unknown"


# ``ops`` is any object providing binding(), is_stopped(), known_filler(version),
# known_secret(secret_id, version_id), release_outputs(), release_publisher() and now().
HandoverOperations = Any


OPERATIONS = ("export", "import", "release")
OUTCOMES = ("success", "invalid", "unknown_version", "unauthorized", "not_found", "conflict", "unavailable")
_COUNTS: dict[tuple[str, str], int] = {(operation, outcome): 0 for operation in OPERATIONS for outcome in OUTCOMES}


def record(operation: str, outcome: str) -> None:
    _COUNTS[(operation, outcome)] += 1


def render_metrics() -> str:
    lines = [
        "# HELP croccante_handover_total Handover export, import and release outcomes.",
        "# TYPE croccante_handover_total counter",
    ]
    for operation in OPERATIONS:
        for outcome in OUTCOMES:
            lines.append(f'croccante_handover_total{{operation="{operation}",outcome="{outcome}"}} {_COUNTS[(operation, outcome)]}')
    return "\n".join(lines) + "\n"


def _outcome_for(reason: str) -> str:
    if reason in ("unknown_filler_version", "unknown_secret_version"):
        return "unknown_version"
    if reason in UNAVAILABLE_REASONS or reason.endswith("release_failed"):
        return "unavailable"
    return "invalid"


def handle(
    method: str,
    path: str,
    headers: Mapping[str, str],
    body: bytes | None,
    *,
    program_id: str,
    control_token: str,
    handover_token: str,
    ops: HandoverOperations,
) -> tuple[int, dict[str, object]]:
    """Answer one internal request. The caller holds the command lock for the whole call.

    ``body`` is None when the request exceeded MAX_BODY_BYTES.
    """
    if path == HANDOVER_PATH and method == "GET":
        operation = "export"
    elif path == HANDOVER_PATH and method == "PUT":
        operation = "import"
    elif method == "POST" and path.startswith(INTERNAL_PREFIX) and path.endswith(RELEASE_SUFFIX):
        operation = "release"
    else:
        return 404, {"error": "not found"}

    if not authorized(headers, control_token, handover_token):
        record(operation, "unauthorized")
        return 401, {"error": "unauthorized"}

    if operation == "release":
        encoded = path[len(INTERNAL_PREFIX + "programs/"):-len(RELEASE_SUFFIX)]
        if unquote(encoded) != program_id:
            record(operation, "not_found")
            return 404, {"error": "program not found"}
        try:
            order = release(ops.release_outputs, ops.release_publisher)
        except HandoverError as exc:
            record(operation, _outcome_for(exc.reason))
            return 503, {"error": exc.reason}
        record(operation, "success")
        return 200, {"programId": program_id, "released": list(order)}

    if operation == "export":
        try:
            document = export_document(program_id, ops.binding(), ops.now())
        except HandoverError as exc:
            record(operation, "conflict")
            return 409, {"error": exc.reason}
        record(operation, "success")
        return 200, document

    if body is None:
        record(operation, "invalid")
        return 413, {"error": "request too large"}
    try:
        document = json.loads(body)
    except ValueError:
        record(operation, "invalid")
        return 400, {"error": "invalid handover document"}
    if not ops.is_stopped():
        record(operation, "conflict")
        return 409, {"error": "handover import requires a stopped session"}
    try:
        accepted = import_document(
            document, program_id=program_id, known_filler=ops.known_filler, known_secret=ops.known_secret,
        )
    except HandoverError as exc:
        record(operation, _outcome_for(exc.reason))
        status = 503 if exc.reason in UNAVAILABLE_REASONS else 422
        return status, {"error": exc.reason}
    record(operation, "success")
    return 200, {"result": "accepted", "handover": accepted}
