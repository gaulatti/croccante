#!/usr/bin/env python3
"""The program monitor: Croccante feeds each monitored stream into LiveKit, for Alcántara's control panel.

Owner's design (2026-12-24): Croccante feeds LiveKit and the panel receives the feed over WebRTC. The monitored
streams are the condell streams Croccante holds (a live order or /v1/programs claim; control-server writes them to
``$STATE_DIR/monitor/held.json`` every second), plus any stream named in the optional CROCCANTE_MONITOR_STREAMS.
A stream that appears gets one LiveKit RTMP Ingress, found by name or created, in room ``program-<streamId>`` (the
pinned contract the Alcántara backend mints subscribe tokens for), and one ffmpeg that copies to it:

- the stream Alana publishes, while nginx has an admitted publisher for it;
- otherwise the relay's test pattern (pattern_gen.py), so the monitor is active even when there is no source.

A stream that is stopped or expires leaves the set: its ffmpeg stops and its Ingress is released (kept, unfed, and
reused by name when the stream returns), so a blue/green colour whose lease lapses never deletes the key the other
colour is feeding. It never touches a program's directory or an order, only reads the publisher marker. The Ingress stream key is held in memory and reaches ffmpeg through the destination URL shim's
environment variable, never an argument, a file or a log line.

Configuration (the last three are required to run; with all three unset the monitor does nothing):
  CROCCANTE_MONITOR_STREAMS   optional extra comma-separated stream ids, monitored whether held or not
  CROCCANTE_MONITOR_RTMP_URL  the Ingress RTMP base, e.g. rtmp://192.168.0.99:1936/x
  LIVEKIT_API_URL             LiveKit's HTTPS origin, for the Ingress API
  LIVEKIT_KEY_SECRET_ID       Secrets Manager secret with fields api_key and api_secret
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Callable, Mapping

STREAM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
PLACEHOLDER = "rtmp://127.0.0.1:1/croccante-destination/monitor"
SHIM = "/usr/local/lib/croccante-destination-shim.so"
PARTICIPANT_IDENTITY = "croccante-monitor"
RTMP_INPUT = 0
TOKEN_SECONDS = 600


def room_name(stream_id: str) -> str:
    """The pinned contract with Alcántara: the room the panel subscribes to."""
    return f"program-{stream_id}"


def ingress_name(stream_id: str) -> str:
    return f"croccante-monitor-{stream_id}"


def log(message: str) -> None:
    print(f"[monitor] {message}", flush=True)


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def admin_token(api_key: str, api_secret: str, now: float) -> str:
    """A LiveKit access token (HS256 JWT) with the ingressAdmin grant only."""
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {
        "iss": api_key,
        "nbf": int(now) - 10,
        "exp": int(now) + TOKEN_SECONDS,
        "video": {"ingressAdmin": True},
    }
    signing_input = f"{b64url(json.dumps(header).encode())}.{b64url(json.dumps(claims).encode())}"
    signature = hmac.new(api_secret.encode(), signing_input.encode(), hashlib.sha256).digest()
    return f"{signing_input}.{b64url(signature)}"


class IngressClient:
    """LiveKit's Ingress Twirp API, reduced to finding or creating the monitor's RTMP ingress."""

    def __init__(
        self,
        api_url: str,
        credentials: Callable[[], Mapping[str, object]],
        opener: Callable[..., object] = urllib.request.urlopen,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.credentials = credentials
        self.opener = opener
        self.clock = clock

    def _call(self, method: str, body: Mapping[str, object]) -> Mapping[str, object]:
        secret = self.credentials()
        api_key, api_secret = secret.get("api_key"), secret.get("api_secret")
        if not isinstance(api_key, str) or not isinstance(api_secret, str) or not api_key or not api_secret:
            raise RuntimeError("livekit credentials are incomplete")
        request = urllib.request.Request(
            f"{self.api_url}/twirp/livekit.Ingress/{method}",
            data=json.dumps(body).encode(),
            headers={
                "Authorization": f"Bearer {admin_token(api_key, api_secret, self.clock())}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        with self.opener(request, timeout=15) as response:
            return json.loads(response.read().decode())

    def stream_key(self, stream_id: str) -> str:
        """The stream key of the monitor's ingress, created when it does not exist yet."""
        listed = self._call("ListIngress", {"room_name": room_name(stream_id)})
        for item in listed.get("items") or []:
            if item.get("name") == ingress_name(stream_id) and (item.get("streamKey") or item.get("stream_key")):
                return str(item.get("streamKey") or item.get("stream_key"))
        created = self._call(
            "CreateIngress",
            {
                "input_type": RTMP_INPUT,
                "name": ingress_name(stream_id),
                "room_name": room_name(stream_id),
                "participant_identity": PARTICIPANT_IDENTITY,
                "participant_name": "On air",
            },
        )
        key = created.get("streamKey") or created.get("stream_key")
        if not key:
            raise RuntimeError("livekit created an ingress without a stream key")
        log(f"{stream_id}: created ingress {ingress_name(stream_id)}")
        return str(key)


def current_source(stream_id: str, programs_dir: Path, pattern_url: str) -> str:
    """Alana's stream while nginx has an admitted publisher for it, else the test pattern."""
    try:
        application = (programs_dir / stream_id / "publisher").read_text(encoding="utf-8").strip()
    except OSError:
        application = ""
    if application in ("ingest", "live"):
        return f"rtmp://127.0.0.1:1935/{application}/{stream_id}"
    # The channel's own slate once pattern_gen.py has it running, else the generic one.
    try:
        slate = (programs_dir.parent / "slates" / f"{stream_id}.ready").read_text(encoding="utf-8").strip()
    except OSError:
        slate = ""
    return slate if slate.startswith("rtmp://127.0.0.1:1935/pattern/") else pattern_url


class Feed:
    """One stream's feed: keeps an ffmpeg copying the current source to the ingress, switching when it changes."""

    def __init__(
        self,
        stream_id: str,
        rtmp_base: str,
        client: IngressClient,
        programs_dir: Path,
        pattern_url: str,
        state_dir: Path,
        popen: Callable[..., subprocess.Popen] = subprocess.Popen,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.stream_id = stream_id
        self.rtmp_base = rtmp_base.rstrip("/")
        self.client = client
        self.programs_dir = programs_dir
        self.pattern_url = pattern_url
        self.state_file = state_dir / f"{stream_id}.state"
        self.popen = popen
        self.sleep = sleep
        self.clock = clock
        self.key: str | None = None
        self.backoff = 1.0
        self.stopped = threading.Event()

    def stop(self) -> None:
        """Ask the feed to end: its ffmpeg is stopped within a second and its Ingress released (kept for reuse)."""
        self.stopped.set()

    def set_state(self, state: str) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(state + "\n", encoding="utf-8")
        tmp.replace(self.state_file)

    def source(self) -> str:
        return current_source(self.stream_id, self.programs_dir, self.pattern_url)

    def run_once(self) -> None:
        """One attempt: resolve the key, run ffmpeg until the source changes or it exits, then back off if short."""
        if self.key is None:
            try:
                self.key = self.client.stream_key(self.stream_id)
            except Exception as exc:  # the API or the secret: say which kind, never a value
                log(f"{self.stream_id}: ingress unavailable ({type(exc).__name__}); retrying in {self.backoff:.0f}s")
                self.set_state("backoff")
                self._back_off()
                return
        if self.stopped.is_set():
            return
        source = self.source()
        mode = "pattern" if source == self.pattern_url or source.startswith("rtmp://127.0.0.1:1935/pattern/") else "relaying"
        self.set_state(mode)
        log(f"{self.stream_id}: feeding LiveKit from {mode}")
        environment = dict(os.environ, CROCCANTE_DESTINATION_URL=f"{self.rtmp_base}/{self.key}", LD_PRELOAD=SHIM)
        process = self.popen(
            ["ffmpeg", "-hide_banner", "-loglevel", "quiet", "-rw_timeout", "10000000", "-i", source,
             "-c", "copy", "-rw_timeout", "10000000", "-f", "flv", PLACEHOLDER],
            env=environment,
            stdin=subprocess.DEVNULL,
        )
        started = self.clock()
        switched = False
        while process.poll() is None:
            if self.stopped.is_set():
                self._end(process)
                return
            if self.source() != source:
                switched = True
                self._end(process)
                break
            self.sleep(1)
        if switched:
            self.backoff = 1.0
            return
        elapsed = self.clock() - started
        if elapsed >= 30:
            log(f"{self.stream_id}: feed ended after {elapsed:.0f}s; reconnecting")
            self.backoff = 1.0
            return
        log(f"{self.stream_id}: feed failed after {elapsed:.0f}s (exit {process.returncode}); retrying in {self.backoff:.0f}s")
        # A rejected key (the ingress was deleted) is found again on the next attempt.
        self.key = None
        self.set_state("backoff")
        self._back_off()

    @staticmethod
    def _end(process: subprocess.Popen) -> None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def _back_off(self) -> None:
        # No ffmpeg runs during a back-off, so a stop that lands in one is honoured when it ends.
        self.sleep(self.backoff)
        self.backoff = min(self.backoff * 2, 30.0)

    def run_forever(self) -> None:
        while not self.stopped.is_set():
            self.run_once()
        try:
            self.state_file.unlink()
        except OSError:
            pass
        log(f"{self.stream_id}: stopped; ingress {ingress_name(self.stream_id)} released")


def held_streams(path: Path) -> list[str] | None:
    """The streams control-server says the condell engine holds, or None while the file is missing or unreadable."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    streams = document.get("streams") if isinstance(document, dict) else None
    if not isinstance(streams, list):
        return None
    return sorted({item for item in streams if isinstance(item, str) and STREAM_ID.match(item)})


class Monitor:
    """Keeps one Feed per monitored stream: the held streams plus the configured extras."""

    def __init__(
        self,
        held_file: Path,
        extras: list[str],
        make_feed: Callable[[str], Feed],
        start: Callable[[Feed], None] | None = None,
    ) -> None:
        self.held_file = held_file
        self.extras = list(extras)
        self.make_feed = make_feed
        self.start = start or (
            lambda feed: threading.Thread(target=feed.run_forever, name=f"monitor-{feed.stream_id}", daemon=True).start()
        )
        self.feeds: dict[str, Feed] = {}
        self.held: list[str] = []

    def desired(self) -> set[str]:
        held = held_streams(self.held_file)
        if held is not None:
            self.held = held
        # A missing or torn file keeps the last set: a monitor is never cut by a read that failed.
        return set(self.held) | set(self.extras)

    def reconcile(self) -> None:
        desired = self.desired()
        for stream_id in sorted(set(self.feeds) - desired):
            log(f"{stream_id}: no longer held; stopping its monitor")
            self.feeds.pop(stream_id).stop()
        for stream_id in sorted(desired - set(self.feeds)):
            log(f"{stream_id}: held; starting its monitor")
            feed = self.make_feed(stream_id)
            self.feeds[stream_id] = feed
            self.start(feed)


def configuration(environ: Mapping[str, str]) -> tuple[list[str], dict[str, str]] | None:
    """The extra streams and settings, or None when the monitor is off. Raises on a partial configuration."""
    streams = [item.strip() for item in environ.get("CROCCANTE_MONITOR_STREAMS", "").split(",") if item.strip()]
    for stream in streams:
        if not STREAM_ID.match(stream):
            raise ValueError("CROCCANTE_MONITOR_STREAMS holds an invalid stream id")
    names = ("CROCCANTE_MONITOR_RTMP_URL", "LIVEKIT_API_URL", "LIVEKIT_KEY_SECRET_ID")
    settings = {name: environ.get(name, "").strip() for name in names}
    if not any(settings.values()):
        if streams:
            raise ValueError("CROCCANTE_MONITOR_RTMP_URL is required when CROCCANTE_MONITOR_STREAMS is set")
        return None
    for name in names:
        if not settings[name]:
            raise ValueError(f"{name} is required to run the monitor")
    if not settings["CROCCANTE_MONITOR_RTMP_URL"].startswith("rtmp://"):
        raise ValueError("CROCCANTE_MONITOR_RTMP_URL must be an rtmp:// URL")
    if not settings["LIVEKIT_API_URL"].startswith("https://"):
        raise ValueError("LIVEKIT_API_URL must be an https:// origin")
    return streams, settings


def main(environ: Mapping[str, str] = os.environ) -> int:
    try:
        configured = configuration(environ)
    except ValueError as exc:
        log(str(exc))
        return 1
    if configured is None:
        log("not configured; the monitor is off")
        return 0
    extras, settings = configured
    from destination_store import provider_from_environment

    secret_id = settings["LIVEKIT_KEY_SECRET_ID"]
    client = IngressClient(settings["LIVEKIT_API_URL"], lambda: provider_from_environment().current(secret_id))
    state_dir = Path(environ.get("STATE_DIR", "/run/croccante"))
    pattern_url = environ.get("PATTERN_URL", "rtmp://127.0.0.1:1935/pattern/main")

    def make_feed(stream_id: str) -> Feed:
        return Feed(stream_id, settings["CROCCANTE_MONITOR_RTMP_URL"], client, state_dir / "programs", pattern_url,
                    state_dir / "monitor")

    monitor = Monitor(state_dir / "monitor" / "held.json", extras, make_feed)
    while True:
        monitor.reconcile()
        time.sleep(2)


if __name__ == "__main__":
    sys.exit(main())
