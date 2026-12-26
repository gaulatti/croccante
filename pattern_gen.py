#!/usr/bin/env python3
"""The no-source slate: what Croccante sends wherever a channel has no source.

Bars, the channel's ident, a reference ring whose gradient arc turns so a frozen picture is obvious, the
format in its centre, a running clock and, unless the channel turns it off, 1 kHz tone at -20 dBFS.

One slate per held channel, from its order's labels (slate.py, via $STATE_DIR/slates/slates.json, which
control-server writes), published to the loopback-only nginx application `pattern` as `ch-<stream id>`;
plus the generic slate on PATTERN_URL for anything else. Consumers (destination supervisors, the LiveKit
monitor) copy with -c copy, so a channel's encode costs the same whatever its number of destinations.

A slate is encoded only while something plays it. Croccante is a fan-out: with a healthy source nothing
plays a slate, and nothing is encoded. A consumer connects to the slate's stream and waits (nginx-rtmp
holds a player on a stream with no publisher); this process sees the player in nginx's /stat within
TICK_SECONDS and starts the encoder, and stops it once the stream has had no player for IDLE_SECONDS.
Until 2026-12-24 every slate was encoded all the time: three encoders used 3.6 of Helix's cores for
pictures nobody was receiving.

A channel's slate is "ready" once its card is drawn: $STATE_DIR/slates/<stream id>.ready holds its URL.
A consumer uses it when present, else the generic slate.

The static card is drawn once per slate; per frame only the arc turns and the clock runs. Nothing exits:
a failed encoder is restarted while it is still played, a vanished channel's encoder is stopped and its
files removed.
"""

from __future__ import annotations

import json
import re
import os
import signal
import subprocess
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from slate import GENERIC  # noqa: E402

STATE_DIR = Path(os.environ.get("STATE_DIR", "/run/croccante"))
SLATES_DIR = STATE_DIR / "slates"
PATTERN_URL = os.environ.get("PATTERN_URL", "rtmp://127.0.0.1:1935/pattern/main")
CHANNEL_URL = "rtmp://127.0.0.1:1935/pattern/ch-{stream_id}"
FONT = os.environ.get("PATTERN_FONT", "/usr/share/fonts/dejavu/DejaVuSans.ttf")
STREAM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")  # condell_runtime.STREAM_ID
STAT_URL = os.environ.get("PATTERN_STAT_URL", "http://127.0.0.1:8080/stat")
TICK_SECONDS = 0.5
IDLE_SECONDS = 10.0   # an encoder outlives its last player by this long, so a reconnecting consumer finds it

WIDTH, HEIGHT = 1920, 1080
# SMPTE 75% bars, left to right.
BARS = ("C0C0C0", "C0C000", "00C0C0", "00C000", "C000C0", "C00000", "0000C0", "101010")
RING = 520            # the arc image's side
CENTRE = (960, 545)
ARC_SECONDS = 4       # one turn of the arc


def log(message: str) -> None:
    print(f"[pattern] {message}", flush=True)


def fitted(text: str, largest: int, width: int = 1760) -> int:
    """A font size that keeps an uppercase DejaVu Sans line within `width`."""
    return max(36, min(largest, int(width / (max(len(text), 1) * 0.72))))


def text_line(path: Path, text: str, size: int, y: int) -> str:
    # textfile, not text: a channel's words never pass through filter escaping.
    path.write_text(text, encoding="utf-8")
    return (f"drawtext=fontfile={FONT}:textfile={path}:expansion=none:fontsize={size}:fontcolor=white"
            f":borderw=4:bordercolor=0x000000@0.55:x=(w-tw)/2:y={y}")


def card_filter(slate: dict, workdir: Path) -> str:
    column = WIDTH // len(BARS)
    parts = [f"drawbox=x={i * column}:y=0:w={column}:h=ih:c=0x{c}:t=fill" for i, c in enumerate(BARS)]
    parts.append(text_line(workdir / "title.txt", slate["title"], fitted(slate["title"], 104), 58))
    if slate["subtitle"]:
        parts.append(text_line(workdir / "subtitle.txt", slate["subtitle"], fitted(slate["subtitle"], 104), 186))
    if slate["location"]:
        parts.append(text_line(workdir / "location.txt", slate["location"], fitted(slate["location"], 96), 840))
    centre = ("-20dBFS 1kHz" if slate["tone"] else "NO TONE", "NO SOURCE", "16:9", "1080p30")
    for index, line in enumerate(centre):
        parts.append(text_line(workdir / f"centre-{index}.txt", line, 50, CENTRE[1] - 128 + index * 64))
    return ",".join(parts)


def arc_filter() -> str:
    half = RING // 2
    d = f"hypot(X-{half},Y-{half})"
    grey = f"255*(atan2(Y-{half},X-{half})+PI)/(2*PI)"
    alpha = f"255*clip(10.5-abs({d}-{half - 20}),0,1)"
    return f"format=rgba,geq=r='{grey}':g='{grey}':b='{grey}':a='{alpha}'"


def draw(inputs: list[str], vf: str, out: Path) -> bool:
    tmp = out.with_suffix(".tmp.png")
    result = subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", *inputs, "-vf", vf,
                             "-frames:v", "1", str(tmp)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if result.returncode != 0:
        return False
    tmp.replace(out)
    return True


def encoder_command(card: Path, arc: Path, slate: dict, url: str) -> list[str]:
    x, y = CENTRE[0] - RING // 2, CENTRE[1] - RING // 2
    clock = ("drawtext=fontfile=" + FONT + r":text='%{localtime\:%H\\\:%M\\\:%S %Z}'"
             ":fontsize=54:fontcolor=white:borderw=3:bordercolor=0x000000@0.55:x=(w-tw)/2:y=968")
    video = (f"[1:v]format=rgba,rotate=a=2*PI*t/{ARC_SECONDS}:c=none:ow=iw:oh=ih[arc];"
             f"[0:v][arc]overlay=x={x}:y={y}:format=auto,{clock},format=yuv420p[v]")
    tone = ("aevalsrc=0.1*sin(2*PI*1000*t)|0.1*sin(2*PI*1000*t):s=48000" if slate["tone"]
            else "anullsrc=r=48000:cl=stereo")
    # Two threads each for the filters and x264: uncapped, one slate took up to
    # 3 of Helix's 24 cores, and three slates starved the relays under the
    # pod's CPU limit (broken HLS on 2026-12-24).
    return ["ffmpeg", "-hide_banner", "-loglevel", "error", "-filter_complex_threads", "2",
            "-re", "-loop", "1", "-framerate", "30", "-i", str(card),
            "-re", "-loop", "1", "-framerate", "30", "-i", str(arc),
            "-f", "lavfi", "-i", tone,
            "-filter_complex", video, "-map", "[v]", "-map", "2:a",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-profile:v", "high", "-bf", "0",
            "-threads", "2", "-r", "30", "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
            "-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "5000k",
            "-c:a", "aac", "-b:a", "128k", "-f", "flv", url]


def players(stat_xml: bytes) -> dict[str, int] | None:
    """Players per stream of the `pattern` application, from nginx-rtmp's /stat. None when it cannot be read."""
    try:
        root = ET.fromstring(stat_xml)
    except ET.ParseError:
        return None
    found: dict[str, int] = {}
    for application in root.iter("application"):
        if application.findtext("name") != "pattern":
            continue
        for stream in application.iter("stream"):
            name = stream.findtext("name") or ""
            found[name] = sum(1 for client in stream.findall("client") if client.find("publishing") is None)
    return found


def read_players() -> dict[str, int] | None:
    try:
        with urllib.request.urlopen(STAT_URL, timeout=2) as response:
            return players(response.read())
    except (OSError, ValueError):
        return None


MEDIA_MAX_BYTES = 50 * 1024 * 1024
MEDIA_RETRY_SECONDS = 60.0


def fetch_media(url: str, out: Path) -> bool:
    """The channel's standby card, downloaded whole or not at all. Never follows the address anywhere but https."""
    tmp = out.with_suffix(".tmp")
    try:
        request = urllib.request.Request(url, headers={"User-Agent": "croccante-slate"})
        with urllib.request.urlopen(request, timeout=10) as response, tmp.open("wb") as handle:
            if not response.geturl().startswith("https://"):
                return False
            size = 0
            while chunk := response.read(1 << 16):
                size += len(chunk)
                if size > MEDIA_MAX_BYTES:
                    return False
                handle.write(chunk)
        if size == 0:
            return False
        tmp.replace(out)
        return True
    except (OSError, ValueError):
        return False
    finally:
        tmp.unlink(missing_ok=True)


def is_still(path: Path) -> bool:
    with path.open("rb") as handle:
        head = handle.read(8)
    return head.startswith(b"\x89PNG") or head.startswith(b"\xff\xd8")


def media_command(media: Path, url: str) -> list[str]:
    """The standby card as the slate: a still held, or a video looped, fitted to 1080p30, silent. Same encode as the bars."""
    source = (["-re", "-loop", "1", "-framerate", "30", "-i", str(media)] if is_still(media)
              else ["-re", "-stream_loop", "-1", "-i", str(media)])
    video = (f"[0:v]scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease,"
             f"pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2,fps=30,format=yuv420p[v]")
    return ["ffmpeg", "-hide_banner", "-loglevel", "error", "-filter_complex_threads", "2",
            *source, "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
            "-filter_complex", video, "-map", "[v]", "-map", "1:a",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-profile:v", "high", "-bf", "0",
            "-threads", "2", "-r", "30", "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
            "-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "5000k",
            "-c:a", "aac", "-b:a", "128k", "-f", "flv", url]


class Channel:
    """One slate: drawn once, redrawn when it changes, encoded only while it is played."""

    def __init__(self, key: str, url: str, ready_file: Path | None):
        self.key, self.url, self.ready_file = key, url, ready_file
        self.workdir = SLATES_DIR / f"work-{key}"
        self.slate: dict | None = None
        self.process: subprocess.Popen | None = None
        self.last_played = float("-inf")
        self.media: Path | None = None          # the standby card, when the slate names one and it was fetched
        self.media_tried = float("-inf")

    @property
    def stream(self) -> str:
        return self.url.rsplit("/", 1)[-1]

    def update(self, slate: dict, arc: Path, played: bool = True, now: float | None = None) -> None:
        """`played`: something plays this slate now. True when /stat cannot be read, so a slate is never withheld."""
        now = time.monotonic() if now is None else now
        if slate != self.slate:
            self.stop()
            self.workdir.mkdir(parents=True, exist_ok=True)
            card = self.workdir / "card.png"
            if not draw(["-f", "lavfi", "-i", f"color=c=black:s={WIDTH}x{HEIGHT}:r=1"],
                        card_filter(slate, self.workdir), card):
                log(f"{self.key}: could not draw the slate; retrying")
                return
            self.slate = slate
            self.media, self.media_tried = None, float("-inf")
            log(f"{self.key}: slate drawn")
        # The standby card replaces the bars. Until it is fetched the bars run; a failed fetch is retried.
        if self.slate.get("image") and self.media is None and now - self.media_tried >= MEDIA_RETRY_SECONDS:
            self.media_tried = now
            target = self.workdir / "media.bin"
            if fetch_media(str(self.slate["image"]), target):
                self.media = target
                self._stop_encoder()
                log(f"{self.key}: standby card fetched")
            else:
                log(f"{self.key}: standby card not fetched; bars until it is")
        if self.ready_file is not None and not self.ready_file.exists():
            tmp = self.ready_file.with_suffix(".tmp")
            tmp.write_text(self.url + "\n", encoding="utf-8")
            tmp.replace(self.ready_file)
        if played:
            self.last_played = now
        if self.process is not None and self.process.poll() is not None:
            log(f"{self.key}: encoder exited (rc={self.process.returncode})")
            self.process = None
        wanted = now - self.last_played < IDLE_SECONDS
        if self.process is None and wanted:
            environment = dict(os.environ, TZ=str(self.slate["timezone"]))
            command = (media_command(self.media, self.url) if self.media is not None
                       else encoder_command(self.workdir / "card.png", arc, self.slate, self.url))
            self.process = subprocess.Popen(command,
                                            env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            log(f"{self.key}: encoding (it is being played)")
        elif self.process is not None and not wanted:
            self._stop_encoder()
            log(f"{self.key}: encoder stopped (nothing plays it)")

    def _unready(self) -> None:
        if self.ready_file is not None:
            self.ready_file.unlink(missing_ok=True)

    def stop(self) -> None:
        self._unready()
        self._stop_encoder()

    def _stop_encoder(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
        self.process = None

    def remove(self) -> None:
        self.stop()
        for path in self.workdir.glob("*"):
            path.unlink(missing_ok=True)
        try:
            self.workdir.rmdir()
        except OSError:
            pass


def wanted_slates() -> dict[str, dict]:
    try:
        slates = json.loads((SLATES_DIR / "slates.json").read_text(encoding="utf-8")).get("slates", {})
        return {k: v for k, v in slates.items() if STREAM_ID.match(k) and isinstance(v, dict)}
    except (OSError, ValueError, AttributeError):
        return {}


def main() -> None:
    SLATES_DIR.mkdir(parents=True, exist_ok=True)
    for stale in SLATES_DIR.glob("*.ready"):
        stale.unlink(missing_ok=True)
    arc = SLATES_DIR / "arc.png"
    while not draw(["-f", "lavfi", "-i", f"color=c=black:s={RING}x{RING}:r=1"], arc_filter(), arc):
        log("could not draw the ring; retrying")
        time.sleep(5)
    generic = Channel("main", PATTERN_URL, None)
    channels: dict[str, Channel] = {}

    def shutdown(*_args: object) -> None:
        for channel in [generic, *channels.values()]:
            channel.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    log("slates ready")
    while True:
        playing = read_players()

        def played(channel: Channel) -> bool:
            return playing is None or playing.get(channel.stream, 0) > 0

        generic.update(GENERIC, arc, played(generic))
        wanted = wanted_slates()
        for stream_id in list(channels):
            if stream_id not in wanted:
                channels.pop(stream_id).remove()
                log(f"{stream_id}: slate removed")
        for stream_id, slate in wanted.items():
            channel = channels.get(stream_id)
            if channel is None:
                channel = channels[stream_id] = Channel(
                    stream_id, CHANNEL_URL.format(stream_id=stream_id), SLATES_DIR / f"{stream_id}.ready")
            channel.update(slate, arc, played(channel))
        time.sleep(TICK_SECONDS)


if __name__ == "__main__":
    main()
