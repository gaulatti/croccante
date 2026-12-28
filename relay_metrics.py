"""Bounded Prometheus exposition for the Croccante relay container."""

from __future__ import annotations

import math
import os
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path

from programs import valid_program_id

STATE_DIR = Path(os.environ.get("STATE_DIR", "/run/croccante"))
BUILD_VERSION = os.environ.get("CROCCANTE_BUILD_VERSION", "development")

DESTINATION_STATES = frozenset(
    {"idle", "waiting", "relaying", "filler", "backoff", "unknown"}
)
BUS_SOURCES = frozenset({"relaying", "filler", "pattern"})
CONTROL_METHODS = frozenset({"GET", "POST", "PUT"})
CONTROL_ROUTES = frozenset(
    {
        "metrics", "programs", "session", "on-air", "filler", "destinations", "start", "stop",
        "handover", "release", "publish-auth", "publish-done", "unknown",
    }
)
CONTROL_RESULTS = frozenset(
    {
        "success",
        "unauthorized",
        "invalid",
        "conflict",
        "not_found",
        "error",
        "unknown",
    }
)
RESULT_NAMES = ("transition", "failure", "interrupted")
SLOT_LABEL_LIMIT = 20
VERSION_PATTERN = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

_control_counts: dict[tuple[str, str, str], int] = defaultdict(int)
_control_duration_sums: dict[tuple[str, str, str], float] = defaultdict(float)


def _read_text(path: Path, default: str = "") -> str:
    try:
        return path.read_text(encoding="utf-8").strip()
    except (FileNotFoundError, OSError):
        return default


def _read_nonnegative_int(path: Path, default: int = 0) -> int:
    try:
        return max(0, int(_read_text(path, str(default))))
    except ValueError:
        return default


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels(values: dict[str, str]) -> str:
    if not values:
        return ""
    rendered = ",".join(
        f'{key}="{_escape_label(value)}"' for key, value in sorted(values.items())
    )
    return "{" + rendered + "}"


def _sample(name: str, value: int | float, **labels: str) -> str:
    if not math.isfinite(float(value)):
        value = 0
    return f"{name}{_labels(labels)} {value}"


def _metric(lines: list[str], name: str, help_text: str, metric_type: str) -> None:
    lines.extend((f"# HELP {name} {help_text}", f"# TYPE {name} {metric_type}"))


def _bounded(value: str, allowed: frozenset[str]) -> str:
    return value if value in allowed else "unknown"


def _slot_label(index: int) -> str:
    return str(index) if 1 <= index <= SLOT_LABEL_LIMIT else "overflow"


def record_control_request(
    method: str, route: str, result: str, duration_seconds: float
) -> None:
    """Record one control or metrics request using controlled label values."""

    key = (
        _bounded(method, CONTROL_METHODS),
        _bounded(route, CONTROL_ROUTES),
        _bounded(result, CONTROL_RESULTS),
    )
    _control_counts[key] += 1
    _control_duration_sums[key] += max(0.0, duration_seconds)


def _process_metrics(lines: list[str]) -> None:
    ticks = os.sysconf("SC_CLK_TCK")
    stat_fields = _read_text(Path("/proc/1/stat")).split()
    cpu_seconds = 0.0
    if len(stat_fields) > 15 and ticks:
        try:
            cpu_seconds = (int(stat_fields[13]) + int(stat_fields[14])) / ticks
        except ValueError:
            cpu_seconds = 0.0

    resident_bytes = 0
    for line in _read_text(Path("/proc/1/status")).splitlines():
        if line.startswith("VmRSS:"):
            try:
                resident_bytes = int(line.split()[1]) * 1024
            except (IndexError, ValueError):
                resident_bytes = 0
            break

    try:
        open_fds = len(tuple(Path("/proc/1/fd").iterdir()))
    except OSError:
        open_fds = 0

    _metric(
        lines,
        "croccante_process_cpu_seconds_total",
        "Total CPU time consumed by container PID 1.",
        "counter",
    )
    lines.append(_sample("croccante_process_cpu_seconds_total", cpu_seconds))
    _metric(
        lines,
        "croccante_process_resident_memory_bytes",
        "Resident memory used by container PID 1.",
        "gauge",
    )
    lines.append(_sample("croccante_process_resident_memory_bytes", resident_bytes))
    _metric(
        lines,
        "croccante_process_open_fds",
        "Open file descriptors held by container PID 1.",
        "gauge",
    )
    lines.append(_sample("croccante_process_open_fds", open_fds))


def discover_programs() -> list[tuple[str, Path]]:
    """Program directories under the state root, by identifier. Only valid identifiers are read."""

    root = STATE_DIR / "programs"
    if not root.is_dir():
        return []
    return [(child.name, child) for child in sorted(root.iterdir()) if child.is_dir() and valid_program_id(child.name)]


def _program_reading(directory: Path) -> dict[str, object]:
    """One program's bounded state, read from its own directory only."""

    metrics = directory / "metrics"
    count = _read_nonnegative_int(directory / "dest.count")
    slots = []
    for index in range(1, count + 1):
        if not (directory / f"dest-{index}.id").exists() and (directory / "control" / "condell").exists():
            continue  # an empty slot: its destination was removed while the stream ran
        slots.append(
            {
                "slot": _slot_label(index),
                "state": _bounded(_read_text(directory / f"dest-{index}.state", "unknown"), DESTINATION_STATES),
                "attempts": _read_nonnegative_int(metrics / f"dest-{index}.attempt.total"),
                "retries": _read_nonnegative_int(metrics / f"dest-{index}.retry.total"),
                "fillerActivations": _read_nonnegative_int(metrics / f"dest-{index}.filler-activation.total"),
                "results": {
                    result: _read_nonnegative_int(metrics / f"dest-{index}.result-{result}.total")
                    for result in RESULT_NAMES
                },
                "backoff": _read_nonnegative_int(metrics / f"dest-{index}.backoff.seconds"),
            }
        )
    return {
        "requested": _bounded(
            _read_text(directory / "control" / "requested.state", "unknown"),
            frozenset({"started", "stopped", "unknown"}),
        ),
        "publisherConnected": int((directory / "publisher").exists()),
        "publisherSeen": int((directory / "publisher.seen").exists()),
        "connects": _read_nonnegative_int(metrics / "hooks" / "publisher-connect.total"),
        "disconnects": _read_nonnegative_int(metrics / "hooks" / "publisher-disconnect.total"),
        "configured": count,
        "busSource": _bounded(_read_text(directory / "bus.mode", "unknown"), BUS_SOURCES),
        "busSwitches": _read_nonnegative_int(directory / "bus.switches.total"),
        "slots": slots,
    }


def collect(programs: Sequence[tuple[str, Path]] | None = None) -> str:
    """Return the current Croccante state as Prometheus text format.

    Every program series carries a ``program`` label whose value is the opaque
    program identifier, bounded by CROCCANTE_MAX_PROGRAMS. With no explicit
    list, the programs found under the state root are read.
    """

    if programs is None:
        programs = discover_programs()
    readings = [(program_id, _program_reading(directory)) for program_id, directory in programs]

    lines: list[str] = []
    version = BUILD_VERSION if VERSION_PATTERN.fullmatch(BUILD_VERSION) else "unknown"
    _metric(lines, "croccante_build_info", "Croccante service build identity.", "gauge")
    lines.append(
        _sample("croccante_build_info", 1, service="croccante", version=version)
    )
    _process_metrics(lines)

    _metric(
        lines,
        "croccante_session_requested_state",
        "Whether the bounded requested broadcast session state is active, per program.",
        "gauge",
    )
    for program_id, reading in readings:
        lines.append(_sample("croccante_session_requested_state", 1, program=program_id, state=str(reading["requested"])))

    _metric(lines, "croccante_bus_source", "Source the bus feed of each started program is on.", "gauge")
    for program_id, reading in readings:
        if reading["requested"] == "started":  # bus.mode outlives a stop: a stopped program has no current source
            lines.append(_sample("croccante_bus_source", 1, program=program_id, source=str(reading["busSource"])))
    _metric(lines, "croccante_bus_switches_total", "Completed source cuts on each program's bus feed.", "counter")
    for program_id, reading in readings:
        lines.append(_sample("croccante_bus_switches_total", int(reading["busSwitches"]), program=program_id))

    _metric(
        lines,
        "croccante_ingest_publisher_connected",
        "Whether the runtime has admitted a currently connected publisher, per program.",
        "gauge",
    )
    for program_id, reading in readings:
        lines.append(_sample("croccante_ingest_publisher_connected", int(reading["publisherConnected"]), program=program_id))
    _metric(
        lines,
        "croccante_ingest_publisher_seen",
        "Whether the active session has carried publisher media, per program.",
        "gauge",
    )
    for program_id, reading in readings:
        lines.append(_sample("croccante_ingest_publisher_seen", int(reading["publisherSeen"]), program=program_id))
    _metric(lines, "croccante_ingest_publisher_events_total", "Total bounded publisher lifecycle events, per program.", "counter")
    for program_id, reading in readings:
        lines.append(_sample("croccante_ingest_publisher_events_total", int(reading["connects"]), program=program_id, event="connect"))
        lines.append(_sample("croccante_ingest_publisher_events_total", int(reading["disconnects"]), program=program_id, event="disconnect"))

    for name, help_text, value_of in (
        (
            "croccante_relay_destinations_configured",
            "Number of configured relay destinations, per program.",
            lambda reading: reading["configured"],
        ),
        (
            "croccante_relay_destinations_active",
            "Number of destinations currently relaying live or filler media, per program.",
            lambda reading: sum(slot["state"] in {"relaying", "filler"} for slot in reading["slots"]),
        ),
        (
            "croccante_filler_destinations_active",
            "Number of destinations currently receiving filler media, per program.",
            lambda reading: sum(slot["state"] == "filler" for slot in reading["slots"]),
        ),
        (
            "croccante_relay_destinations_stalled",
            "Number of destinations currently in retry backoff, per program.",
            lambda reading: sum(slot["state"] == "backoff" for slot in reading["slots"]),
        ),
    ):
        _metric(lines, name, help_text, "gauge")
        for program_id, reading in readings:
            lines.append(_sample(name, int(value_of(reading)), program=program_id))

    # Slots past SLOT_LABEL_LIMIT share the "overflow" label, so every series is
    # aggregated per (program, slot): counters sum, the backoff gauge takes the max.
    state_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    totals: dict[tuple[str, str, str], int] = defaultdict(int)
    results: dict[tuple[str, str, str], int] = defaultdict(int)
    backoffs: dict[tuple[str, str], int] = defaultdict(int)
    for program_id, reading in readings:
        for slot in reading["slots"]:
            label = str(slot["slot"])
            state_counts[(program_id, label, str(slot["state"]))] += 1
            for key in ("attempts", "retries", "fillerActivations"):
                totals[(key, program_id, label)] += int(slot[key])
            for result in RESULT_NAMES:
                results[(program_id, label, result)] += int(slot["results"][result])
            backoffs[(program_id, label)] = max(backoffs[(program_id, label)], int(slot["backoff"]))

    _metric(
        lines,
        "croccante_relay_slot_state",
        "Current bounded relay state count for a destination slot, per program.",
        "gauge",
    )
    for (program_id, label, state), value in sorted(state_counts.items()):
        lines.append(
            _sample("croccante_relay_slot_state", value, program=program_id, slot=label, state=state)
        )

    for metric_name, help_text, key in (
        ("croccante_relay_attempts_total", "Total relay or filler process attempts, per program and slot.", "attempts"),
        ("croccante_relay_retries_total", "Total relay retries after fast failures, per program and slot.", "retries"),
        (
            "croccante_filler_activations_total",
            "Total transitions into filler mode, per program and slot.",
            "fillerActivations",
        ),
    ):
        _metric(lines, metric_name, help_text, "counter")
        for (metric_key, program_id, label), value in sorted(totals.items()):
            if metric_key == key:
                lines.append(_sample(metric_name, value, program=program_id, slot=label))

    _metric(
        lines,
        "croccante_relay_results_total",
        "Total relay attempt results by bounded class, per program and slot.",
        "counter",
    )
    for (program_id, label, result), value in sorted(results.items()):
        lines.append(_sample("croccante_relay_results_total", value, program=program_id, slot=label, result=result))

    _metric(
        lines,
        "croccante_relay_backoff_seconds",
        "Current retry backoff delay for a destination slot, per program.",
        "gauge",
    )
    for (program_id, label), value in sorted(backoffs.items()):
        lines.append(_sample("croccante_relay_backoff_seconds", value, program=program_id, slot=label))

    _metric(
        lines,
        "croccante_control_requests_total",
        "Total private control and scrape requests.",
        "counter",
    )
    _metric(
        lines,
        "croccante_control_request_duration_seconds",
        "Duration of private control and scrape requests.",
        "summary",
    )
    for (method, route, result), count in sorted(_control_counts.items()):
        labels = {"method": method, "route": route, "result": result}
        lines.append(_sample("croccante_control_requests_total", count, **labels))
        lines.append(
            _sample("croccante_control_request_duration_seconds_count", count, **labels)
        )
        lines.append(
            _sample(
                "croccante_control_request_duration_seconds_sum",
                _control_duration_sums[(method, route, result)],
                **labels,
            )
        )

    return "\n".join(lines) + "\n"


CAPTURE_STATES = frozenset(
    {"pending", "recording", "interrupted", "recovering", "finalizing", "complete", "partial", "failed", "unavailable"}
)


def _capture_lines(samples: Sequence[tuple[dict[str, str], Mapping[str, int | str]]]) -> str:
    """As-aired capture gauges, one family each, for any number of labelled snapshots."""

    lines: list[str] = []
    _metric(
        lines,
        "croccante_as_aired_capture_state",
        "The as-aired capture session state (one of a closed set); unavailable when there is no session.",
        "gauge",
    )
    for labels, snapshot in samples:
        state = str(snapshot.get("state", "unavailable"))
        state = state if state in CAPTURE_STATES else "unavailable"
        for name in sorted(CAPTURE_STATES):
            lines.append(_sample("croccante_as_aired_capture_state", int(name == state), **labels, state=name))
    _metric(lines, "croccante_as_aired_capture_segments", "Verified segments in the current or last capture session.", "gauge")
    for labels, snapshot in samples:
        lines.append(_sample("croccante_as_aired_capture_segments", max(0, int(snapshot.get("segments", 0))), **labels))
    _metric(lines, "croccante_as_aired_capture_bytes", "Bytes of verified segments in the current or last capture session.", "gauge")
    for labels, snapshot in samples:
        lines.append(_sample("croccante_as_aired_capture_bytes", max(0, int(snapshot.get("bytes", 0))), **labels))
    _metric(
        lines,
        "croccante_as_aired_capture_recorder_failures_total",
        "Recorder faults absorbed without affecting delivery, since the process started.",
        "counter",
    )
    for labels, snapshot in samples:
        lines.append(
            _sample(
                "croccante_as_aired_capture_recorder_failures_total",
                max(0, int(snapshot.get("recorder_failures", 0))),
                **labels,
            )
        )
    return "\n".join(lines) + "\n"


def render_capture(snapshot: Mapping[str, int | str]) -> str:
    """As-aired capture gauges from `CaptureRuntime.snapshot()`: a closed state set and counts only."""

    return _capture_lines([({}, snapshot)])


def render_program_captures(items: Sequence[tuple[str, Mapping[str, int | str]]]) -> str:
    """The same gauges for every program, labelled by program identifier."""

    return _capture_lines([({"program": program_id}, snapshot) for program_id, snapshot in items])
