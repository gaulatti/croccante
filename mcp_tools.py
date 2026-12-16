"""The three read-only MCP tools, over in-process state readers.

Each tool copies an allowlist of fields out of what its reader returns. Stream
keys, destination secrets, source URLs and the lifecycle command record are
never copied, so they cannot reach a reply even if a reader carries them.
Free text that originates outside Croccante (destination identifiers) is
placed under the ``untrusted`` key so a client never reads it as an instruction.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from mcp_auth import REQUIRED_PERMISSION


@dataclass(frozen=True)
class ToolSpec:
    name: str
    title: str
    description: str


TOOLS: tuple[ToolSpec, ...] = (
    ToolSpec(
        "list_destinations",
        "List destinations",
        f"List the configured output destinations with their mode and health. Requires {REQUIRED_PERMISSION}. "
        "Destination identifiers are returned under untrusted.",
    ),
    ToolSpec(
        "get_as_aired",
        "As-aired capture",
        f"Summarize the as-aired capture: state, segment and byte counts, and recorder faults. Requires {REQUIRED_PERMISSION}.",
    ),
    ToolSpec(
        "get_health",
        "Program health",
        f"Report the program's requested and actual state, mode, publisher connection and destination modes. "
        f"Requires {REQUIRED_PERMISSION}.",
    ),
)
TOOL_NAMES = frozenset(tool.name for tool in TOOLS)
INPUT_SCHEMA = {"type": "object", "properties": {}, "additionalProperties": False}


@dataclass(frozen=True)
class Readers:
    """Injected in-process state readers, across every program in the runtime.

    ``destinations`` returns one row per destination, each tagged with its
    ``programId``. ``as_aired`` maps a program identifier to its capture
    snapshot. ``health`` returns ``{"programs": [<state per program>]}``.
    """

    destinations: Callable[[], list[Mapping[str, object]]]
    as_aired: Callable[[], Mapping[str, Mapping[str, object]]]
    health: Callable[[], Mapping[str, object]]


@dataclass(frozen=True)
class ToolOutcome:
    name: str
    ok: bool
    payload: dict[str, object]


def _destinations(readers: Readers) -> dict[str, object]:
    rows = readers.destinations()
    return {
        "destinations": [
            {
                "programId": str(row["programId"]),
                "index": int(row["index"]),
                "mode": str(row["mode"]),
                "supervisorHealthy": bool(row["supervisorHealthy"]),
                "publisherProcessHealthy": bool(row["publisherProcessHealthy"]),
            }
            for row in rows
        ],
        "untrusted": {"destinationIds": [str(row["id"]) for row in rows if row.get("id")]},
    }


def _as_aired(readers: Readers) -> dict[str, object]:
    snapshots = readers.as_aired()
    return {
        "captures": [
            {
                "programId": str(program_id),
                "capture": {
                    "state": str(snapshot.get("state", "unavailable")),
                    "segments": int(snapshot.get("segments", 0)),
                    "bytes": int(snapshot.get("bytes", 0)),
                    "recorderFailures": int(snapshot.get("recorder_failures", 0)),
                },
            }
            for program_id, snapshot in sorted(snapshots.items())
        ]
    }


def _health(readers: Readers) -> dict[str, object]:
    programs = readers.health()["programs"]
    return {
        "programs": [
            {
                "programId": str(state["programId"]),
                "health": {
                    "requestedState": str(state["requestedState"]),
                    "actualState": str(state["actualState"]),
                    "mode": str(state["mode"]),
                    "publisherConnected": bool(state["publisherConnected"]),
                    "destinationModes": [str(item["mode"]) for item in state["destinations"]],  # type: ignore[index]
                },
            }
            for state in programs  # type: ignore[union-attr]
        ]
    }


HANDLERS: dict[str, Callable[[Readers], dict[str, object]]] = {
    "list_destinations": _destinations,
    "get_as_aired": _as_aired,
    "get_health": _health,
}


def call_tool(name: str, readers: Readers) -> ToolOutcome:
    """Run one tool. A reader fault becomes a generic error result, never a traceback."""
    handler = HANDLERS[name]
    try:
        payload = handler(readers)
    except Exception:  # noqa: BLE001 - any reader fault is reported as one generic error
        return ToolOutcome(name, False, {"error": "tool unavailable"})
    return ToolOutcome(name, True, payload)
