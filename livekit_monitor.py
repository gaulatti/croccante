#!/usr/bin/env python3
"""The program monitor: Croccante feeds each monitored stream into LiveKit, for Alcántara's control panel.

Owner's design (2026-12-24): Croccante feeds LiveKit and the panel receives the feed over WebRTC. Every stream in
CROCCANTE_MONITOR_STREAMS gets one LiveKit RTMP Ingress, in room ``program-<streamId>`` (the pinned contract the
Alcántara backend mints subscribe tokens for), and one ffmpeg that copies to it:

- the stream Alana publishes, while nginx has an admitted publisher for it;
- otherwise the relay's test pattern (pattern-gen.sh), so the monitor is active even when there is no source.

It is independent of condell orders and destinations: it never touches a program's directory, only reads its
publisher marker. The Ingress stream key is held in memory and reaches ffmpeg through the destination URL shim's
environment variable, never an argument, a file or a log line.

Configuration (all required to run; with CROCCANTE_MONITOR_STREAMS empty the monitor does nothing):
  CROCCANTE_MONITOR_STREAMS   comma-separated stream ids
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
    return pattern_url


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
        source = self.source()
        mode = "relaying" if source != self.pattern_url else "pattern"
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
            if self.source() != source:
                switched = True
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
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

    def _back_off(self) -> None:
        self.sleep(self.backoff)
        self.backoff = min(self.backoff * 2, 30.0)

    def run_forever(self) -> None:
        while True:
            self.run_once()


def configuration(environ: Mapping[str, str]) -> tuple[list[str], dict[str, str]] | None:
    """The monitored streams and settings, or None when the monitor is off. Raises on a partial configuration."""
    streams = [item.strip() for item in environ.get("CROCCANTE_MONITOR_STREAMS", "").split(",") if item.strip()]
    if not streams:
        return None
    for stream in streams:
        if not STREAM_ID.match(stream):
            raise ValueError("CROCCANTE_MONITOR_STREAMS holds an invalid stream id")
    settings = {}
    for name in ("CROCCANTE_MONITOR_RTMP_URL", "LIVEKIT_API_URL", "LIVEKIT_KEY_SECRET_ID"):
        value = environ.get(name, "").strip()
        if not value:
            raise ValueError(f"{name} is required when CROCCANTE_MONITOR_STREAMS is set")
        settings[name] = value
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
        log("no monitored streams; the monitor is off")
        return 0
    streams, settings = configured
    from destination_store import provider_from_environment

    secret_id = settings["LIVEKIT_KEY_SECRET_ID"]
    client = IngressClient(settings["LIVEKIT_API_URL"], lambda: provider_from_environment().current(secret_id))
    state_dir = Path(environ.get("STATE_DIR", "/run/croccante"))
    pattern_url = environ.get("PATTERN_URL", "rtmp://127.0.0.1:1935/pattern/main")
    for stream in streams:
        feed = Feed(stream, settings["CROCCANTE_MONITOR_RTMP_URL"], client, state_dir / "programs", pattern_url,
                    state_dir / "monitor")
        threading.Thread(target=feed.run_forever, name=f"monitor-{stream}", daemon=True).start()
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    sys.exit(main())
