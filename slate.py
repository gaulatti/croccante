"""A channel's no-source slate: what it says, from its condell order's labels.

The labels are opaque to condell v1 (Order.labels); this is the contract between Alcántara and Croccante:

  slate.title     the channel's name, e.g. "MODOITALIANO.TV"       default: the stream id
  slate.subtitle  the line under it                                 default: "MASTER CONTROL"
  slate.location  the bottom line, e.g. "NEW YORK"                  default: none
  slate.timezone  the clock's IANA zone                             default: America/New_York
  slate.tone      "on" sends 1 kHz at -20 dBFS, "off" silence       default: on

Every text is uppercased, stripped of control characters and cut to MAX_TEXT characters.
"""

from __future__ import annotations

from pathlib import Path

MAX_TEXT = 32
DEFAULT_SUBTITLE = "MASTER CONTROL"
DEFAULT_TIMEZONE = "America/New_York"
ZONEINFO = Path("/usr/share/zoneinfo")


def clean(value: str) -> str:
    text = "".join(ch for ch in str(value) if ch.isprintable()).strip().upper()
    return " ".join(text.split())[:MAX_TEXT]


def timezone(value: str, zoneinfo: Path = ZONEINFO) -> str:
    """An IANA zone that exists here, else the default. Never a path out of the zoneinfo tree."""
    name = str(value).strip()
    if name and ".." not in name.split("/") and not name.startswith("/") and (zoneinfo / name).is_file():
        return name
    return DEFAULT_TIMEZONE


def slate_from_labels(stream_id: str, labels: dict[str, str], zoneinfo: Path = ZONEINFO) -> dict[str, object]:
    return {
        "title": clean(labels.get("slate.title", "")) or clean(stream_id),
        "subtitle": clean(labels.get("slate.subtitle", DEFAULT_SUBTITLE)),
        "location": clean(labels.get("slate.location", "")),
        "timezone": timezone(labels.get("slate.timezone", ""), zoneinfo),
        "tone": str(labels.get("slate.tone", "on")).strip().lower() != "off",
    }


GENERIC = {"title": "CROCCANTE", "subtitle": DEFAULT_SUBTITLE, "location": "", "timezone": DEFAULT_TIMEZONE, "tone": True}
