"""Recording of a condell stream on request (croccante#68).

A Distribute order that carries the label ``recording.id`` is recorded for as long as the label is on the
held stream. What is recorded is the stream's bus (``source_bus.py``): the one continuous feed every
destination supervisor copies, which carries the live source or the standby card. The recorder is one more
reader of that feed, so it never touches an output or the publisher.

A recording is made of parts. A part is one as-aired session (``as_aired_capture.py``): its own directory
``<root>/<stream id>/<part id>/`` with a validated manifest, its segments and, once closed,
``artifacts/final.ts``. A new part opens when the label is set, when the stream changes holder, after the
capture process ended by itself (the bus went away), once an hour, and in the new pod after a deploy. Two pods
may share the storage: every part has its own generated id, so no two writers ever share a directory, and
retention only removes parts whose manifest says they are closed.

The principal that held the stream and the label are kept in ``recording.json`` inside the part's directory,
never in the manifest (the manifest carries no program id, principal, URL or key).

Isolation: ``arm`` and ``disarm`` only set what is wanted and return at once. Everything that touches a
process or the disk happens on ``tick`` (the control server's once-a-second thread) or on a closing thread,
and every fault there is counted, never raised. Nothing here logs.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import condell_wire as wire
from as_aired_capture import default_probe, default_start
from capture_runtime import RETENTION_DAYS, CaptureRuntime

# The bus feed of a stream, as source_bus.py publishes it and relay-lib.sh reads it.
BUS_URL = "rtmp://127.0.0.1:1935/bus/{stream_id}"
SIDECAR = "recording.json"
FINAL = Path("artifacts") / "final.ts"
# A part is closed and the next one opened after this long. The manifest is rewritten every second and its
# cost grows with the number of segments (20 ms at 600 segments, one hour), and a closed part is joined into
# one file while the pod may be shutting down: one hour keeps both small.
MAX_PART_SECONDS = 3600
# After a probe of the bus found no media, or a part ended, the bus is probed again after this long.
RETRY_SECONDS = 2
# After a part could not open or was refused (store full), the next attempt waits this long: every attempt
# runs retention over the whole store.
FAILURE_RETRY_SECONDS = 60
PROBE_TIMEOUT_SECONDS = 15
# A part that is not closed and whose manifest has not been written for this long has lost its writer.
ORPHAN_SECONDS = 1800
REAP_INTERVAL_SECONDS = 600
# The single delivery slot of a recording's manifest is the recording itself.
CONFIGURATION_HASH = hashlib.sha256(b'["recording"]').hexdigest()

# Closed error codes of the recorder's status entry.
RECORDER_UNAVAILABLE = "recorder_unavailable"
CAPTURE_INTERRUPTED = "capture_interrupted"
DISK_FULL = "disk_full"
ERROR_CODES = frozenset({RECORDER_UNAVAILABLE, CAPTURE_INTERRUPTED, DISK_FULL})

_TERMINAL = frozenset({"complete", "partial", "failed"})


@dataclass(frozen=True)
class Part:
    """One recorded part as the disk holds it. ``final`` is the artifact to read, once there is one."""

    recording: wire.Recording
    principal: str = field(repr=False)
    final: Path | None = None


def build_bus_probe_command(source: str) -> list[str]:
    return [
        "ffprobe", "-v", "error", "-rw_timeout", "5000000", "-print_format", "json",
        "-show_entries", "stream=codec_type,codec_name,width,height,avg_frame_rate,r_frame_rate,sample_rate,channels",
        source,
    ]


def _frame_rate(stream: dict[str, Any]) -> dict[str, int]:
    """The stream's frame rate within the manifest's bounds; a rate outside them is rounded to whole frames."""

    for name in ("avg_frame_rate", "r_frame_rate"):
        try:
            numerator, denominator = (int(part) for part in str(stream.get(name, "")).split("/"))
        except ValueError:
            continue
        if 1 <= numerator <= 240_000 and 1 <= denominator <= 1001:
            return {"numerator": numerator, "denominator": denominator}
        if denominator > 0 and 1 <= round(numerator / denominator) <= 240:
            return {"numerator": round(numerator / denominator), "denominator": 1}
    raise ValueError("no usable frame rate")


def parse_bus_probe(output: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """The video and audio facts of what the bus carries, in the manifest's profile shape."""

    video = audio = None
    for stream in json.loads(output)["streams"]:
        if stream["codec_type"] == "video" and video is None:
            video = {
                "codec": stream["codec_name"], "width": int(stream["width"]), "height": int(stream["height"]),
                "frameRate": _frame_rate(stream),
            }
        elif stream["codec_type"] == "audio" and audio is None:
            audio = {
                "codec": stream["codec_name"], "sampleRateHz": int(stream["sample_rate"]),
                "channels": int(stream["channels"]),
            }
    if video is None and audio is None:
        raise ValueError("no media on the bus")
    return video, audio


def default_probe_bus(source: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    result = subprocess.run(
        build_bus_probe_command(source), capture_output=True, text=True, timeout=PROBE_TIMEOUT_SECONDS, check=True
    )
    return parse_bus_probe(result.stdout)


def declared_probe(video: dict[str, Any] | None, audio: dict[str, Any] | None,
                   probe: Callable[[Path], dict[str, Any]]) -> Callable[[Path], dict[str, Any]]:
    """A segment probe that measures the duration and keeps the part's declared profile.

    The bus changes source inside the feed (live, standby card), and the two may differ in size or rate. The
    legacy capture ends a session at such a change; a recording keeps going and holds what aired. The profile
    in the manifest is therefore the one the bus carried when the part opened.
    """

    def measure(path: Path) -> dict[str, Any]:
        return {"durationMs": probe(path)["durationMs"], "video": video, "audio": audio}

    return measure


def _load(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _is_part_id(name: str) -> bool:
    try:
        return str(uuid.UUID(name, version=4)) == name
    except ValueError:
        return False


def read_part(directory: Path, *, finalizing: frozenset[str] = frozenset(), now: float | None = None) -> Part | None:
    """The part in ``directory``, or None when it is not a recording (no sidecar) or cannot be read."""

    sidecar, manifest = _load(directory / SIDECAR), _load(directory / "manifest.json")
    if sidecar is None or manifest is None or not _is_part_id(directory.name):
        return None
    try:
        capture = manifest["capture"]
        state = str(manifest["state"])
        final = capture["finalArtifact"] if state in _TERMINAL else None
        if state not in _TERMINAL:
            age = (datetime.now(timezone.utc).timestamp() if now is None else now) - (directory / "manifest.json").stat().st_mtime
            state = (
                "finalizing" if directory.name in finalizing or state == "finalizing"
                else "failed" if age > ORPHAN_SECONDS
                else "recording"
            )
        path = directory / FINAL
        recording = wire.Recording(
            id=directory.name,
            state=state,
            started_at=str(manifest["openedAt"]),
            ended_at=str(manifest["closedAt"] or ""),
            byte_length=int(final["byteLength"]) if final else sum(int(item["byteLength"]) for item in capture["segments"]),
            duration_ms=int(final["durationMs"]) if final else int(capture["capturedDurationMs"]),
            sha256=str(final["sha256"]) if final else "",
            label=str(sidecar["label"]),
        )
        return Part(recording, str(sidecar["principalId"]), path if final and path.is_file() else None)
    except (KeyError, TypeError, ValueError, OSError):
        return None


def reap_orphans(root: Path, now: float) -> int:
    """Remove sessions that were never closed and have not been written for the retention period.

    Retention (``as_aired_capture.apply_shared_retention``) only removes closed sessions. On storage that
    outlives the pod, a session whose writer died without closing it would otherwise stay for ever.
    """

    removed = 0
    limit = now - RETENTION_DAYS * 86400
    for directory in root.glob("*/*"):
        if not directory.is_dir() or not _is_part_id(directory.name):
            continue
        manifest = directory / "manifest.json"
        newest = max(directory.stat().st_mtime, manifest.stat().st_mtime if manifest.is_file() else 0)
        if newest >= limit or str((_load(manifest) or {}).get("state")) in _TERMINAL:
            continue
        shutil.rmtree(directory, ignore_errors=True)
        removed += 1
    return removed


@dataclass
class _Armed:
    label: str
    principal: str = field(repr=False)
    wanted: bool = True
    runtime: Any | None = None
    part_id: str = ""
    opened: datetime | None = None
    process: Any | None = None
    launches: int = 0
    profile: tuple[Any, Any] | None = None
    probing: bool = False
    retry_at: datetime | None = None
    live: bool = False
    error: str = ""


class StreamRecorder:
    """The recordings of every stream that asks for one. No method raises."""

    def __init__(
        self,
        root: Path,
        *,
        runtime_class: Callable[..., Any] = CaptureRuntime,
        probe_bus: Callable[[str], tuple[Any, Any]] = default_probe_bus,
        probe: Callable[[Path], dict[str, Any]] = default_probe,
        start: Callable[[list[str]], Any] = default_start,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        background: bool = True,
    ) -> None:
        self.root = root
        self._runtime_class = runtime_class
        self._probe_bus = probe_bus
        self._probe = probe
        self._start = start
        self._clock = clock
        self._background = background
        self._lock = threading.Lock()
        self._tick_lock = threading.Lock()
        self._armed: dict[str, _Armed] = {}
        self._retired: list[tuple[str, _Armed]] = []
        self._finalizing: set[str] = set()
        self._threads: list[threading.Thread] = []
        self._failures = 0
        self._reaped_at: datetime | None = None

    # -- what is wanted (the engine calls these; they return at once) ----------
    def arm(self, stream_id: str, label: str, principal: str) -> None:
        """Record the stream under ``label`` for ``principal``. The same label and principal change nothing."""

        with self._lock:
            entry = self._armed.get(stream_id)
            if entry is not None and (entry.label, entry.principal) == (label, principal):
                return
            self._retire(stream_id)
            self._armed[stream_id] = _Armed(label, principal)

    def disarm(self, stream_id: str) -> None:
        """Stop recording the stream. Its open part is closed on the next tick."""

        with self._lock:
            self._retire(stream_id)

    def _retire(self, stream_id: str) -> None:
        entry = self._armed.pop(stream_id, None)
        if entry is not None:
            entry.wanted = False
            self._retired.append((stream_id, entry))

    def state(self, stream_id: str) -> tuple[int, str] | None:
        """(State, closed error code) of the stream's recorder, or None when nothing asks for a recording."""

        with self._lock:
            entry = self._armed.get(stream_id)
            if entry is None:
                return None
            if entry.live:
                return wire.LIVE, ""
            return (wire.FAILED, entry.error) if entry.error else (wire.ACCEPTED, "")

    def snapshot(self, stream_id: str) -> dict[str, int | str] | None:
        """The open part's bounded facts for metrics, or None when the stream has no open part."""

        with self._lock:
            entry = self._armed.get(stream_id)
            runtime = entry.runtime if entry is not None else None
        try:
            return None if runtime is None else runtime.snapshot()
        except Exception:  # noqa: BLE001 - metrics must not notice a recorder fault
            return None

    @property
    def failures(self) -> int:
        return self._failures

    # -- what is on disk (any pod sees every part) ------------------------------
    def parts(self, stream_id: str) -> list[Part]:
        """Every recorded part of the stream, newest first."""

        with self._lock:
            finalizing = frozenset(self._finalizing)
        directory = self.root / stream_id
        if not directory.is_dir():
            return []
        found = [read_part(child, finalizing=finalizing, now=self._clock().timestamp()) for child in directory.iterdir()]
        return sorted((part for part in found if part is not None),
                      key=lambda part: (part.recording.started_at, part.recording.id), reverse=True)

    # -- once a second ------------------------------------------------------------
    def tick(self) -> None:
        """Close what is no longer wanted, then move every wanted recording one step."""

        with self._tick_lock:
            with self._lock:
                retired, self._retired = self._retired, []
                armed = list(self._armed.items())
                self._threads = [thread for thread in self._threads if thread.is_alive()]
            for stream_id, entry in retired:
                self._guard(entry, lambda: self._end_part(stream_id, entry))
            for stream_id, entry in armed:
                self._guard(entry, lambda: self._advance(stream_id, entry))
            self._guard(None, self._reap)

    def _guard(self, entry: _Armed | None, action: Callable[[], None]) -> None:
        try:
            action()
        except Exception:  # noqa: BLE001 - delivery must not notice a recorder fault
            self._failures += 1
            if entry is not None:
                entry.error, entry.live = RECORDER_UNAVAILABLE, False
                entry.retry_at = self._clock() + timedelta(seconds=FAILURE_RETRY_SECONDS)

    def _reap(self) -> None:
        now = self._clock()
        if self._reaped_at is None or (now - self._reaped_at).total_seconds() >= REAP_INTERVAL_SECONDS:
            self._reaped_at = now
            if self.root.is_dir():
                reap_orphans(self.root, now.timestamp())

    def _advance(self, stream_id: str, entry: _Armed) -> None:
        now = self._clock()
        if not entry.wanted:
            return  # retired after this tick began; its part is closed on the next one
        if entry.runtime is None:
            if entry.retry_at is not None and now < entry.retry_at:
                return
            if entry.profile is None:
                self._find_media(stream_id, entry)
            if entry.profile is not None:
                self._begin_part(stream_id, entry, now)
            return
        if entry.process is not None and entry.process.poll() is not None:
            # The capture process ended by itself: the bus went away. The part is closed whole, with what it
            # holds, and the next one opens when the bus carries media again.
            self._end_part(stream_id, entry)
            entry.retry_at = now + timedelta(seconds=RETRY_SECONDS)
            return
        entry.runtime.tick(live_source=BUS_URL.format(stream_id=stream_id), filler_source=None, destinations=["relaying"])
        state = str(entry.runtime.snapshot()["state"])
        if state != "recording" or entry.launches != 1:
            # Not opened, refused (store full) or interrupted: close it and say why until the next part records.
            error = (
                DISK_FULL if self._reason(stream_id, entry) == DISK_FULL
                else CAPTURE_INTERRUPTED if entry.launches
                else RECORDER_UNAVAILABLE
            )
            self._end_part(stream_id, entry)
            entry.error, entry.retry_at = error, now + timedelta(seconds=FAILURE_RETRY_SECONDS)
            return
        entry.live, entry.error = True, ""
        if (now - entry.opened).total_seconds() >= MAX_PART_SECONDS:
            # The next part opens before this one closes, so the two overlap and nothing between them is lost.
            previous = _Armed(entry.label, entry.principal, runtime=entry.runtime, part_id=entry.part_id)
            try:
                self._begin_part(stream_id, entry, now)
            finally:
                self._end_part(stream_id, previous)

    def _reason(self, stream_id: str, entry: _Armed) -> str:
        manifest = _load(self.root / stream_id / entry.part_id / "manifest.json") or {}
        transitions = manifest.get("transitions") or [{}]
        return str(transitions[-1].get("reasonCode") or "") if manifest.get("state") == "failed" else ""

    def _find_media(self, stream_id: str, entry: _Armed) -> None:
        """Learn what the bus carries. It answers only once it has media, so a part never opens on silence."""

        if entry.probing:
            return
        entry.probing = True

        def probe() -> None:
            try:
                entry.profile = self._probe_bus(BUS_URL.format(stream_id=stream_id))
            except Exception:  # noqa: BLE001 - no media yet, or no probe: tried again shortly
                entry.retry_at = self._clock() + timedelta(seconds=RETRY_SECONDS)
            finally:
                entry.probing = False

        self._run(probe, "condell-recorder-probe")

    def _run(self, action: Callable[[], None], name: str) -> None:
        if not self._background:
            action()
            return
        thread = threading.Thread(target=action, name=name, daemon=True)
        with self._lock:
            self._threads.append(thread)
        thread.start()

    def _begin_part(self, stream_id: str, entry: _Armed, now: datetime) -> None:
        video, audio = entry.profile
        part_id = str(uuid.uuid4())
        directory = self.root / stream_id / part_id

        def start(command: list[str]) -> Any:
            entry.process = self._start(command)
            entry.launches += 1
            return entry.process

        directory.mkdir(parents=True)
        temporary = directory / (SIDECAR + ".tmp")
        temporary.write_text(json.dumps({"label": entry.label, "principalId": entry.principal}, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(temporary, directory / SIDECAR)
        try:
            runtime = self._runtime_class(
                self.root / stream_id, shared_root=self.root, clock=self._clock, close_in_background=False,
                start=start, probe=declared_probe(video, audio, self._probe), session_id=part_id,
            )
            runtime.start(streams=(video, audio), destination_count=1, configuration_hash=CONFIGURATION_HASH)
        except Exception:
            shutil.rmtree(directory, ignore_errors=True)
            raise
        entry.runtime, entry.part_id, entry.opened, entry.process, entry.launches = runtime, part_id, now, None, 0
        # The first tick opens the session and starts the capture process now, not a second later.
        runtime.tick(live_source=BUS_URL.format(stream_id=stream_id), filler_source=None, destinations=["relaying"])

    def _end_part(self, stream_id: str, entry: _Armed) -> None:
        """Close the entry's part off the tick: its segments are joined into the final artifact."""

        runtime, part_id = entry.runtime, entry.part_id
        entry.runtime, entry.process, entry.profile, entry.live = None, None, None, False
        if runtime is None:
            return
        directory = self.root / stream_id / part_id
        with self._lock:
            self._finalizing.add(part_id)

        def close() -> None:
            try:
                runtime.stop()
                manifest = _load(directory / "manifest.json")
                if manifest is None or not manifest["capture"]["segments"]:
                    shutil.rmtree(directory, ignore_errors=True)  # a part that holds nothing is not kept
            except Exception:  # noqa: BLE001
                self._failures += 1
            finally:
                with self._lock:
                    self._finalizing.discard(part_id)

        self._run(close, "condell-recorder-close")

    # -- shutdown -----------------------------------------------------------------
    def shutdown(self, timeout: float = 20.0) -> None:
        """Close every open part and wait for the closing threads, at most ``timeout`` seconds each."""

        with self._lock:
            for stream_id in list(self._armed):
                self._retire(stream_id)
        self.tick()
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout)
