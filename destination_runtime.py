"""Atomic runtime ownership for resolved destination supervisors."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

from destination_store import DestinationError, ResolvedDestination, ResolvedSelection


class DestinationRuntime:
    """The supervisors of one program. Its state_dir is that program's directory only."""

    def __init__(self, program_id: str, state_dir: Path, supervisor: str = "/usr/local/bin/relay-dest.sh") -> None:
        self.program_id = program_id
        self.state_dir = state_dir
        self.supervisor = supervisor
        self.processes: list[subprocess.Popen[bytes]] = []
        self.active: ResolvedSelection | None = None
        # Supervisor slot (the N of dest-N.*) to the destination it runs and its process.
        self.slots: dict[int, tuple[ResolvedDestination, subprocess.Popen[bytes]]] = {}

    def public_ids(self) -> list[str]:
        if self.active is None:
            return []
        return [item.destination_id for item in self.active.destinations]

    def _write_private(self, path: Path, value: str) -> None:
        temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        temporary.write_text(f"{value}\n", encoding="utf-8")
        os.chmod(temporary, 0o600)
        os.replace(temporary, path)

    def _remove_runtime_files(self) -> None:
        for pattern in ("dest-*.url", "dest-*.id", "dest-*.pid", "dest-*.wrapper.pid", "dest-*.ffmpeg.pid", "dest-*.state", "dest-*.error"):
            for path in self.state_dir.glob(pattern):
                path.unlink(missing_ok=True)
        self._write_private(self.state_dir / "dest.count", "0")

    def deactivate(self) -> None:
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 5
        for process in self.processes:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                process.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=1)
        self.processes = []
        self.slots = {}
        self.active = None
        self._remove_runtime_files()

    def activate(self, plan: ResolvedSelection) -> None:
        urls = [item.url for item in plan.destinations]
        if len(set(urls)) != len(urls):
            raise DestinationError("duplicate_resolved_destination")
        self.deactivate()
        started: list[subprocess.Popen[bytes]] = []
        try:
            for index, destination in enumerate(plan.destinations, start=1):
                self._write_private(self.state_dir / f"dest-{index}.id", destination.destination_id)
                # The resolved URL reaches the supervisor only through its process environment. It is never
                # written to the state directory, so a restart re-resolves it from the pinned secret version.
                process = subprocess.Popen(
                    [self.supervisor, self.program_id, str(index)],
                    env={**os.environ, "CROCCANTE_DESTINATION_URL": destination.url},
                )
                started.append(process)
                self._write_private(self.state_dir / f"dest-{index}.wrapper.pid", str(process.pid))
            # Give every exec boundary enough time to fail fast (missing
            # binary, permissions, malformed runtime state) before committing
            # the set as active. This is one bounded wait for the whole set,
            # not one delay per destination.
            time.sleep(0.5)
            if any(process.poll() is not None for process in started):
                raise DestinationError("supervisor_start_failed")
            self.processes = started
            self.slots = {
                index: (destination, process)
                for index, (destination, process) in enumerate(zip(plan.destinations, started), start=1)
            }
            self.active = plan
            self._write_private(self.state_dir / "dest.count", str(len(started)))
        except Exception as exc:
            self.processes = started
            self.deactivate()
            if isinstance(exc, DestinationError):
                raise
            raise DestinationError("supervisor_start_failed") from exc

    def _reap(self, processes: list[subprocess.Popen[bytes]]) -> None:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 5
        for process in processes:
            try:
                process.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=1)

    def _clear_slot(self, index: int) -> None:
        for path in self.state_dir.glob(f"dest-{index}.*"):
            path.unlink(missing_ok=True)
        for path in (self.state_dir / "metrics").glob(f"dest-{index}.*"):
            path.unlink(missing_ok=True)

    def _commit(self, plan: ResolvedSelection) -> None:
        self.processes = [process for _destination, process in self.slots.values()]
        running = {destination.destination_id for destination, _process in self.slots.values()}
        self.active = ResolvedSelection(
            plan.selection, tuple(item for item in plan.destinations if item.destination_id in running)
        )
        # dest.count is the highest slot in use. A slot between 1 and it with no dest-N.id is empty.
        self._write_private(self.state_dir / "dest.count", str(max(self.slots, default=0)))

    def update(self, plan: ResolvedSelection) -> None:
        """Change the set of destinations while it runs.

        A supervisor whose destination (id and URL) is unchanged and still alive is left alone: its output is not
        interrupted. Only removed or changed destinations are stopped, and only new ones are started, in the lowest
        free slots. If a new supervisor fails to start, the ones that were running keep running.
        """
        urls = [item.url for item in plan.destinations]
        if len(set(urls)) != len(urls):
            raise DestinationError("duplicate_resolved_destination")
        if not self.slots:
            self.activate(plan)
            return
        wanted = {item.destination_id: item for item in plan.destinations}
        kept = {
            index: (destination, process)
            for index, (destination, process) in self.slots.items()
            if wanted.get(destination.destination_id) == destination and process.poll() is None
        }
        dropped = {index: process for index, (_destination, process) in self.slots.items() if index not in kept}
        self._reap(list(dropped.values()))
        for index in dropped:
            self._clear_slot(index)
        self.slots = dict(kept)
        kept_ids = {destination.destination_id for destination, _process in kept.values()}
        started: dict[int, tuple[ResolvedDestination, subprocess.Popen[bytes]]] = {}
        try:
            index = 0
            for destination in plan.destinations:
                if destination.destination_id in kept_ids:
                    continue
                index += 1
                while index in self.slots or index in started:
                    index += 1
                self._clear_slot(index)
                self._write_private(self.state_dir / f"dest-{index}.id", destination.destination_id)
                process = subprocess.Popen(
                    [self.supervisor, self.program_id, str(index)],
                    env={**os.environ, "CROCCANTE_DESTINATION_URL": destination.url},
                )
                started[index] = (destination, process)
                self._write_private(self.state_dir / f"dest-{index}.wrapper.pid", str(process.pid))
            if started:
                time.sleep(0.5)
                if any(process.poll() is not None for _destination, process in started.values()):
                    raise DestinationError("supervisor_start_failed")
        except Exception as exc:
            self._reap([process for _destination, process in started.values()])
            for index in started:
                self._clear_slot(index)
            self._commit(plan)
            if isinstance(exc, DestinationError):
                raise
            raise DestinationError("supervisor_start_failed") from exc
        self.slots.update(started)
        self._commit(plan)
