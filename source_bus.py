#!/usr/bin/env python3
"""The bus: one continuous feed per started stream, whatever its source is doing.

Carrier and modulator (owner, 2026-12-25): a destination must never see a reconnect because something changed
upstream. Until now each destination supervisor copied the source straight to its destination, so every change
of source (the publisher left, came back, the slate changed) ended that ffmpeg and opened a new connection to
Copacabana, YouTube and every other output. modoitaliano.tv's public stream dropped three times in one evening
that way, and YouTube stopped showing a feed it was still receiving.

Now the destination supervisors copy from `rtmp://127.0.0.1:1935/bus/<stream id>` and nothing else, for as long
as the stream is started. This process publishes that feed and is the only place a source is chosen:

    live     the admitted publisher
    filler   the stream's prepared filler, once a publisher has been seen and left
    pattern  the channel's slate (pattern_gen.py), when there is neither

A change of source happens inside the feed. The next source is opened beside the current one; when its first
keyframe arrives the feed cuts to it: its codec headers are sent, its timestamps continue the feed's, and the
old source is closed. While a publisher is replaced the slate therefore runs until the new picture is there.
When the current source dies there is nothing to run meanwhile: the feed pauses (connections stay open) until
the next source's first keyframe, typically one to three seconds for a slate that has to start its encoder.

Sources are read by a child ffmpeg each (`-c copy -f flv` to a pipe) and written to nginx by one more; this
process only reads FLV tags, rewrites their timestamps and decides. Nothing is decoded or encoded here.

$PROGRAM_DIR/bus.mode holds the source the feed is on (relaying, filler or pattern), which the destination
supervisors report as their state.
"""

from __future__ import annotations

import hashlib
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

STATE_DIR = Path(os.environ.get("STATE_DIR", "/run/croccante"))
PROGRAMS_DIR = STATE_DIR / "programs"
FILLER_STORE_DIR = Path(os.environ.get("FILLER_STORE_DIR", "/var/lib/croccante/fillers"))
PATTERN_URL = os.environ.get("PATTERN_URL", "rtmp://127.0.0.1:1935/pattern/main")
BUS_URL = os.environ.get("BUS_URL", "rtmp://127.0.0.1:1935/bus/{stream_id}")
RW_TIMEOUT = os.environ.get("RELAY_RW_TIMEOUT", "10000000")

TICK_SECONDS = 0.2
STALL_SECONDS = 1.5       # a source that has sent nothing for this long is gone
OPEN_SECONDS = 8.0        # a source that has no keyframe after this long is given up on
SUSPECT_SECONDS = 3.0     # after a live source failed, the fallback runs this long before live is tried again
REWIND_MS = 1000          # a source whose clock goes back this far is a new publisher on the same address
FRAME_MS = 34             # the gap left between the last frame of one source and the first of the next

FLV_HEADER = b"FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00"
AUDIO, VIDEO = 8, 9
MODE = {"live": "relaying", "filler": "filler", "pattern": "pattern"}


def log(tag: str, message: str) -> None:
    print(f"[bus:{tag}] {message}", flush=True)


def read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def atomic_write(path: Path, value: str) -> None:
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(value + "\n", encoding="utf-8")
    temporary.replace(path)


def flv_tag(kind: int, timestamp: int, data: bytes) -> bytes:
    size = len(data)
    head = bytes((kind, size >> 16 & 255, size >> 8 & 255, size & 255,
                  timestamp >> 16 & 255, timestamp >> 8 & 255, timestamp & 255, timestamp >> 24 & 255, 0, 0, 0))
    return head + data + (size + 11).to_bytes(4, "big")


def is_header(kind: int, data: bytes) -> bool:
    """An AVC or AAC sequence header: the codec configuration a decoder needs before any frame."""
    if len(data) < 2 or data[1] != 0:
        return False
    return data[0] & 15 == 7 if kind == VIDEO else data[0] >> 4 == 10


def is_keyframe(kind: int, data: bytes) -> bool:
    return kind == VIDEO and len(data) > 1 and data[0] >> 4 == 1 and not is_header(kind, data)


def parameter_sets(header: bytes) -> bytes:
    """The SPS and PPS of an AVC sequence header, each as the length-prefixed unit a frame carries.

    Empty when the header cannot be read: the keyframe then goes out as it came.
    """
    try:
        record = header[5:]
        size = (record[4] & 3) + 1
        units, at = b"", 6
        for count in (record[5] & 31, None):
            if count is None:
                count, at = record[at], at + 1
            for _ in range(count):
                length = int.from_bytes(record[at:at + 2], "big")
                unit = record[at + 2:at + 2 + length]
                if not length or len(unit) < length:
                    return b""
                units += length.to_bytes(size, "big") + unit
                at += 2 + length
        return units
    except (IndexError, OverflowError):
        return b""


def with_parameter_sets(data: bytes, sets: bytes) -> bytes:
    """A keyframe that carries its own SPS and PPS, ahead of its picture.

    A cut to another source changes the feed's codec configuration. The new sequence header is sent, but not
    every reader follows one in the middle of a stream: Copacabana's packager (ffmpeg 5.1) kept the first
    source's and wrote 40 s of video no player could decode when fifthbell fell to its standby card (2026-12-27).
    In the keyframe itself the configuration cannot be missed.
    """
    return data[:5] + sets + data[5:] if sets and len(data) > 5 and data[1] == 1 else data


class Source:
    """One source being read: a child ffmpeg writing FLV to a pipe, and the tags from its first keyframe on."""

    def __init__(self, kind: str, address: str, command: list[str]):
        self.kind, self.address = kind, address
        self.key = (kind, address)
        self.tags: queue.Queue[tuple[int, int, bytes]] = queue.Queue()
        self.video_header: bytes | None = None
        self.audio_header: bytes | None = None
        self.sets = b""             # the video header's SPS and PPS, put in every keyframe
        self.ready = False          # its first keyframe has been read
        self.ended = False
        self.newest = 0             # the highest timestamp read
        self.opened = self.heard = time.monotonic()
        self.process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                        stderr=subprocess.DEVNULL)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        stream = self.process.stdout
        try:
            if len(stream.read(13)) < 13:
                return
            while True:
                head = stream.read(11)
                if len(head) < 11:
                    return
                size = int.from_bytes(head[1:4], "big")
                timestamp = int.from_bytes(head[4:7], "big") | head[7] << 24
                body = stream.read(size + 4)
                if len(body) < size + 4:
                    return
                kind, data = head[0], body[:size]
                self.heard = time.monotonic()
                if kind not in (AUDIO, VIDEO) or not data:
                    continue
                # nginx keeps a player connected when its publisher is replaced, and the new publisher's clock
                # starts over. Read on, the feed would crawl a millisecond a frame: end here, and it is reopened.
                if self.ready and timestamp + REWIND_MS < self.newest:
                    return
                self.newest = max(self.newest, timestamp)
                if is_header(kind, data):
                    if kind == VIDEO:
                        self.video_header = data
                        self.sets = parameter_sets(data)
                    else:
                        self.audio_header = data
                    if not self.ready:
                        continue
                elif not self.ready:
                    if not (is_keyframe(kind, data) and self.video_header):
                        continue
                    self.ready = True
                if is_keyframe(kind, data):
                    data = with_parameter_sets(data, self.sets)
                self.tags.put((kind, timestamp, data))
        except (OSError, ValueError):
            pass
        finally:
            self.ended = True

    def gone(self, now: float) -> bool:
        return self.ended or now - self.heard > STALL_SECONDS

    def close(self) -> None:
        try:
            self.process.kill()
        except OSError:
            pass
        try:
            self.process.wait(timeout=2)
        except (subprocess.TimeoutExpired, OSError):
            pass


def source_command(kind: str, address: str) -> list[str]:
    base = ["ffmpeg", "-hide_banner", "-loglevel", "quiet", "-nostdin"]
    if kind == "filler":
        # -re paces the file at real time; +genpts keeps timestamps rising across the loop's wrap.
        base += ["-re", "-stream_loop", "-1", "-fflags", "+genpts", "-i", address]
    else:
        base += ["-rw_timeout", RW_TIMEOUT, "-i", address]
    return base + ["-c", "copy", "-f", "flv", "-flvflags", "no_duration_filesize", "pipe:1"]


def output_command(stream_id: str) -> list[str]:
    return ["ffmpeg", "-hide_banner", "-loglevel", "quiet", "-fflags", "nobuffer", "-analyzeduration", "500000",
            "-f", "flv", "-i", "pipe:0", "-c", "copy", "-f", "flv", "-flvflags", "no_duration_filesize",
            BUS_URL.format(stream_id=stream_id)]


class ProgramFiles:
    """What the control server and nginx's hooks say about one stream (relay-lib.sh reads the same files)."""

    def __init__(self, stream_id: str):
        self.stream_id = stream_id
        self.directory = PROGRAMS_DIR / stream_id

    def started(self) -> bool:
        control = self.directory / "control"
        return (control / "session.id").is_file() and read_text(control / "requested.state") == "started"

    def filler(self) -> str | None:
        version = read_text(self.directory / "control" / "active-filler.version")
        if not version:
            return None
        digest = hashlib.sha256(self.stream_id.encode("utf-8")).hexdigest()
        path = FILLER_STORE_DIR / digest / version / "filler.flv"
        return str(path) if path.is_file() and path.stat().st_size > 0 else None

    def fallback(self) -> tuple[str, str]:
        """What runs with no publisher: the filler once a publisher has been seen, else the channel's slate."""
        if (self.directory / "publisher.seen").is_file():
            filler = self.filler()
            if filler:
                return ("filler", filler)
        return ("pattern", read_text(STATE_DIR / "slates" / f"{self.stream_id}.ready") or PATTERN_URL)

    def wanted(self) -> tuple[str, str]:
        application = read_text(self.directory / "publisher")
        if application:
            return ("live", f"rtmp://127.0.0.1:1935/{application}/{self.stream_id}")
        return self.fallback()

    def admission(self) -> str:
        """Changes each time a publisher is admitted, also when it replaces another on the same application."""
        return read_text(self.directory / "publisher.admitted")

    def report(self, kind: str) -> None:
        try:
            atomic_write(self.directory / "bus.mode", MODE[kind])
        except OSError:
            pass

    def switched(self) -> None:
        """Persist one completed source cut for the metrics collector. A failed write never stops the feed."""
        path = self.directory / "bus.switches.total"
        value = read_text(path)
        try:
            atomic_write(path, str(int(value) + 1 if value.isdigit() else 1))
        except OSError:
            pass


class Feed:
    """One stream's bus feed. `files` says what the feed should be on; the commands are injectable for tests."""

    def __init__(self, stream_id: str, files=None, source_command=source_command, output_command=output_command,
                 clock=time.monotonic):
        self.stream_id = stream_id
        self.files = files or ProgramFiles(stream_id)
        self.source_command, self.output_command, self.clock = source_command, output_command, clock
        self.current: Source | None = None
        self.pending: Source | None = None
        self.output: subprocess.Popen | None = None
        self.offset = 0           # added to the current source's timestamps
        self.last = 0             # the last timestamp written to the feed
        self.track: dict[int, int] = {}   # the last timestamp written per track (audio, video)
        self.resync = False       # the output was reopened: wait for a keyframe, then send the headers again
        self.suspect_until = 0.0
        self.switches = 0
        self.admission = ""       # the admission the live source in use was opened for

    # -- output -----------------------------------------------------------------------------------------------

    def _open_output(self) -> None:
        self.output = subprocess.Popen(self.output_command(self.stream_id), stdin=subprocess.PIPE,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.resync = self.current is not None
        self._write(FLV_HEADER)

    def _write(self, data: bytes) -> bool:
        try:
            self.output.stdin.write(data)
            self.output.stdin.flush()
            return True
        except (OSError, ValueError, AttributeError):
            return False

    def _emit(self, kind: int, timestamp: int, data: bytes) -> bool:
        # Never backwards, and never the same timestamp twice on one track: a source's audio just before its first
        # keyframe would otherwise land on the previous frame's time.
        stamp = max(timestamp + self.offset, self.track.get(kind, -1) + 1)
        self.track[kind] = stamp
        self.last = max(self.last, stamp)
        return self._write(flv_tag(kind, stamp, data))

    def _headers(self, source: Source) -> None:
        if source.video_header:
            self._write(flv_tag(VIDEO, self.last, source.video_header))
        if source.audio_header:
            self._write(flv_tag(AUDIO, self.last, source.audio_header))

    # -- sources ----------------------------------------------------------------------------------------------

    def _open(self, key: tuple[str, str]) -> Source:
        if key[0] == "live":
            self.admission = self._admission()
        return Source(key[0], key[1], self.source_command(*key))

    def _admission(self) -> str:
        admission = getattr(self.files, "admission", None)
        return admission() if admission else ""

    def _cut(self) -> None:
        """Cut to the pending source at its first keyframe: its headers, then its frames on the feed's clock."""
        source, self.pending = self.pending, None
        kind, first, data = source.tags.get()
        if self.current is not None:
            self.current.close()
            self.last += FRAME_MS
        self.offset = self.last - first
        self.current = source
        self.resync = False
        self._headers(source)
        self._emit(kind, first, data)
        self.switches += 1
        self.files.report(source.kind)
        self.files.switched()
        log(self.stream_id, f"on {MODE[source.kind]}")

    def _choose(self, now: float) -> None:
        want = self.files.wanted()
        if want[0] == "live" and now < self.suspect_until:
            want = self.files.fallback()
        current = self.current
        if current is not None and current.kind == "live" and current.key == want \
                and self._admission() != self.admission:
            # Another publisher took the stream's place on the same address: open it anew, at its first keyframe.
            log(self.stream_id, "publisher replaced")
            current.close()
            self.current = current = None
            if self.pending is not None:
                self.pending.close()
                self.pending = None
        if current is not None and current.gone(now):
            if current.kind == "live" and current.key == want:
                # The publisher is still admitted but its stream stopped arriving: run the fallback, then retry.
                self.suspect_until = now + SUSPECT_SECONDS
                want = self.files.fallback()
            log(self.stream_id, f"{MODE[current.kind]} source ended")
            current.close()
            self.current = current = None
        if current is not None and current.key == want:
            if self.pending is not None:
                self.pending.close()
                self.pending = None
            return
        if self.pending is None or self.pending.key != want:
            if self.pending is not None:
                self.pending.close()
            self.pending = self._open(want)

    def step(self) -> None:
        """One turn: keep the output open, choose the source, cut when the next one is ready, move frames."""
        now = self.clock()
        if self.output is None or self.output.poll() is not None:
            self._open_output()
        self._choose(now)
        pending = self.pending
        if pending is not None:
            if pending.ready and not pending.tags.empty():
                self._cut()
            elif pending.ended or now - pending.opened > OPEN_SECONDS:
                if pending.kind == "live":
                    self.suspect_until = now + SUSPECT_SECONDS
                pending.close()
                self.pending = None
        current = self.current
        if current is None:
            time.sleep(0.02)
            return
        deadline = time.monotonic() + TICK_SECONDS
        while time.monotonic() < deadline:
            try:
                kind, timestamp, data = current.tags.get(timeout=0.05)
            except queue.Empty:
                continue
            if self.resync:
                if not is_keyframe(kind, data):
                    continue
                self.resync = False
                self._headers(current)
            if not self._emit(kind, timestamp, data):
                return  # the output ended; the next turn reopens it

    def close(self) -> None:
        for source in (self.current, self.pending):
            if source is not None:
                source.close()
        self.current = self.pending = None
        if self.output is not None:
            try:
                self.output.stdin.close()
            except (OSError, ValueError):
                pass
            try:
                self.output.kill()
                self.output.wait(timeout=2)
            except (subprocess.TimeoutExpired, OSError):
                pass
            self.output = None
        self.offset = self.last = 0
        self.track = {}

    def run(self, stop: threading.Event) -> None:
        running = False
        while not stop.is_set() and self.files.directory.is_dir():
            if not self.files.started():
                if running:
                    self.close()
                    running = False
                    log(self.stream_id, "stopped")
                time.sleep(TICK_SECONDS)
                continue
            if not running:
                running = True
                log(self.stream_id, "started")
            try:
                self.step()
            except Exception as error:  # noqa: BLE001 - a feed never ends because one turn failed
                log(self.stream_id, f"turn failed: {type(error).__name__}")
                time.sleep(TICK_SECONDS)
        self.close()


def main() -> None:
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    feeds: dict[str, threading.Thread] = {}
    log("all", "up")
    while not stop.is_set():
        try:
            present = {entry.name for entry in PROGRAMS_DIR.iterdir() if entry.is_dir()}
        except OSError:
            present = set()
        for stream_id in present - feeds.keys():
            thread = threading.Thread(target=Feed(stream_id).run, args=(stop,), daemon=True)
            thread.start()
            feeds[stream_id] = thread
        for stream_id in [name for name, thread in feeds.items() if not thread.is_alive()]:
            del feeds[stream_id]
        stop.wait(0.5)
    for thread in feeds.values():
        thread.join(timeout=5)
    sys.exit(0)


if __name__ == "__main__":
    main()
