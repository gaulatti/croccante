#!/bin/sh
# Shared helpers for the relay scripts. Sourced, not executed.
#
# Every stream owns $STATE_DIR/programs/<streamId>/ and nothing outside it.
# Call use_program <streamId> before reading any stream path below.

# Root-owned. Destination URLs, pid files and supervisor state live here so a
# compromised ingest client cannot rewrite where the stream is being sent.
STATE_DIR="${STATE_DIR:-/run/croccante}"
PROGRAMS_DIR="$STATE_DIR/programs"

# The test pattern pattern_gen.py publishes, for every program and destination with no source.
PATTERN_URL="${PATTERN_URL:-rtmp://127.0.0.1:1935/pattern/main}"

# The channel's own no-source slate once pattern_gen.py has it running, else the generic one.
slate_url() {
    _ready="$STATE_DIR/slates/$STREAM_ID.ready"
    if [ -f "$_ready" ]; then cat "$_ready"; else printf '%s\n' "$PATTERN_URL"; fi
}

# The stream's continuous feed, published by source_bus.py: what every destination supervisor copies.
bus_url() {
    printf 'rtmp://127.0.0.1:1935/bus/%s\n' "$STREAM_ID"
}

# Durable immutable versions prepared by the authenticated control service.
FILLER_STORE_DIR="${FILLER_STORE_DIR:-/var/lib/croccante/fillers}"

use_program() {
    case "${1:-}" in
        ''|*[!A-Za-z0-9._-]*|.*) echo "invalid program identifier" >&2; return 1 ;;
    esac
    STREAM_ID="$1"
    PROGRAM_DIR="$PROGRAMS_DIR/$STREAM_ID"
    # Written by the control server when nginx admits a publisher: its
    # application name. The stream name is the program identifier itself.
    PUBLISHER_FILE="$PROGRAM_DIR/publisher"
    PUBLISHER_SEEN_FILE="$PROGRAM_DIR/publisher.seen"
    # Root-owned explicit lifecycle state, read and written only by the control server.
    CONTROL_DIR="$PROGRAM_DIR/control"
    REQUESTED_STATE_FILE="$CONTROL_DIR/requested.state"
    SESSION_FILE="$CONTROL_DIR/session.id"
    ACTIVE_FILLER_VERSION_FILE="$CONTROL_DIR/active-filler.version"
    METRICS_DIR="$PROGRAM_DIR/metrics"
}

active_filler_file() {
    _version=$(cat "$ACTIVE_FILLER_VERSION_FILE" 2>/dev/null) || return 1
    _program_hash=$(printf '%s' "${STREAM_ID:?}" | sha256sum | cut -d ' ' -f1)
    _file="$FILLER_STORE_DIR/$_program_hash/$_version/filler.flv"
    [ -s "$_file" ] || return 1
    printf '%s\n' "$_file"
}

log() {
    printf '[%s] %s\n' "${LOG_TAG:-croccante}" "$*"
}

# Is a pid recorded in $1 still running?
pid_alive() {
    _pf="$1"
    [ -f "$_pf" ] || return 1
    _p=$(cat "$_pf" 2>/dev/null) || return 1
    [ -n "$_p" ] || return 1
    kill -0 "$_p" 2>/dev/null || return 1
    # kill -0 succeeds for an unreaped zombie. A dead supervisor remains a
    # zombie child of the controller until Stop, so check kernel state too.
    [ "$(cut -d ' ' -f3 "/proc/$_p/stat" 2>/dev/null)" != "Z" ]
}

# Write a file atomically so no reader ever sees a half-written value.
atomic_write() {
    _dest="$1"
    _val="$2"
    printf '%s\n' "$_val" > "$_dest.tmp" && mv -f "$_dest.tmp" "$_dest"
}

# Increment a non-negative integer metric file. Each destination supervisor
# owns its own files, so no cross-process lock is needed.
metric_inc() {
    _metric_file="$METRICS_DIR/$1"
    mkdir -p "$(dirname "$_metric_file")"
    _metric_value=$(cat "$_metric_file" 2>/dev/null || echo 0)
    case "$_metric_value" in
        ''|*[!0-9]*) _metric_value=0 ;;
    esac
    atomic_write "$_metric_file" "$((_metric_value + 1))"
}

session_started() {
    [ -f "$SESSION_FILE" ] && [ "$(cat "$REQUESTED_STATE_FILE" 2>/dev/null)" = "started" ]
}

# Number of publishers nginx itself believes are connected. This is the
# authority on whether a stream is arriving; our own state files only reflect
# whether the control server admitted it.
# One per publishing stream. The pattern and bus applications are left out: their publishers are the relay's
# own (the slate generator and source_bus.py), never admitted.
nginx_publisher_count() {
    wget -q -O - "http://127.0.0.1:8080/stat" 2>/dev/null \
        | tr '<' '\n' \
        | awk '/^application>/ { next_name = 1; next }
               next_name && /^name>/ { app = substr($0, 6); next_name = 0 }
               /^stream>/ { counted = 0 }
               /^publishing/ && app != "pattern" && app != "bus" && !counted { n++; counted = 1 }
               END { print n + 0 }'
}
