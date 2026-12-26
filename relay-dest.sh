#!/bin/sh
# One long-lived supervisor per destination of one program.
#
# Invoked as: relay-dest.sh <programId> <index>
# Reads its destination URL from CROCCANTE_DESTINATION_URL in its process
# environment, which the control server sets when it starts this supervisor.
# The URL is never written to disk, so no key material is baked into a
# generated script or left in the state directory. A tiny
# libavformat boundary shim replaces the harmless loopback output placeholder
# from private process state only when ffmpeg opens its outbound connection.
# Nothing here reads or writes another program's files.
#
# The supervisor copies the stream's bus feed (source_bus.py) to its destination for as long as the session is
# started, and nothing else. It never chooses a source: the publisher leaving, coming back or being replaced,
# and the slate changing, all happen inside the bus feed, so this connection stays open through them (owner,
# 2026-12-25: a destination must never see a reconnect because something changed upstream).
#
# State, as the control server and the metrics report it:
#   idle      — explicitly stopped; nothing is pushed
#   relaying  — the feed carries the publisher
#   filler    — the feed carries the prepared filler (publisher seen, then gone)
#   pattern   — the feed carries the channel's slate (no source)
#   backoff   — the last attempt to reach the destination failed; waiting before retrying
# relaying, filler and pattern are the bus's own word ($PROGRAM_DIR/bus.mode), mirrored here.
#
# The loop never exits. A dead network or a rejecting destination resolve themselves once conditions recover.

set -u

. /usr/local/bin/relay-lib.sh
use_program "${1:?program identifier is required}" || exit 1
IDX="${2:?destination index is required}"

LOG_TAG="dest:$STREAM_ID:$IDX"
STATE_FILE="$PROGRAM_DIR/dest-$IDX.state"
FFMPEG_PID_FILE="$PROGRAM_DIR/dest-$IDX.ffmpeg.pid"
ERROR_FILE="$PROGRAM_DIR/dest-$IDX.error"

DST="${CROCCANTE_DESTINATION_URL:-}"
if [ -z "$DST" ]; then
    echo "dest:$STREAM_ID:$IDX: CROCCANTE_DESTINATION_URL is not set in the supervisor environment" >&2
    exit 1
fi
DEST_ID=$(cat "$PROGRAM_DIR/dest-$IDX.id")
case "$DST" in
    srt://*)
        OUTPUT_FORMAT="mpegts"
        OUTPUT_PLACEHOLDER="srt://127.0.0.1:1/croccante-destination/$IDX"
        ;;
    *)
        OUTPUT_FORMAT="flv"
        OUTPUT_PLACEHOLDER="rtmp://127.0.0.1:1/croccante-destination/$IDX"
        ;;
esac
DESTINATION_SHIM="/usr/local/lib/croccante-destination-shim.so"

RW_TIMEOUT="${RELAY_RW_TIMEOUT:-10000000}"
BACKOFF_MAX="${RELAY_BACKOFF_MAX:-30}"
QUICK_RETRIES="${RELAY_QUICK_RETRIES:-30}"

backoff=1
fails=0

set_state() {
    atomic_write "$STATE_FILE" "$1"
    if [ "$1" != "backoff" ]; then
        atomic_write "$METRICS_DIR/dest-$IDX.backoff.seconds" 0
    fi
}

# End the running ffmpeg now. One TERM is not enough: an ffmpeg blocked reading a quiet source ignores a single
# signal until its socket timeout. It gets one second to leave, then it is killed.
stop_relay() {
    kill "$ff" 2>/dev/null
    sleep 1
    kill -KILL "$ff" 2>/dev/null
}

# What the bus feed carries now; pattern until the bus has said.
bus_mode() {
    _mode=$(cat "$PROGRAM_DIR/bus.mode" 2>/dev/null)
    case "$_mode" in relaying|filler|pattern) printf '%s\n' "$_mode" ;; *) printf 'pattern\n' ;; esac
}

# Mirror the bus's source into this destination's state, counting each time it turns to filler or pattern.
mirror_mode() {
    _now=$(bus_mode)
    [ "$_now" = "${MODE:-}" ] && return
    MODE="$_now"
    set_state "$MODE"
    if [ "$MODE" = filler ]; then
        metric_inc "dest-$IDX.filler-activation.total"
    elif [ "$MODE" = pattern ]; then
        metric_inc "dest-$IDX.pattern-activation.total"
    fi
    log "feed is on $MODE; destination id: $DEST_ID"
}

# On container stop, take the child with us rather than orphaning it.
cleanup() {
    if [ -f "$FFMPEG_PID_FILE" ]; then
        p=$(cat "$FFMPEG_PID_FILE" 2>/dev/null)
        [ -n "${p:-}" ] && kill "$p" 2>/dev/null
    fi
    rm -f "$FFMPEG_PID_FILE"
    set_state idle
    exit 0
}
trap cleanup TERM INT

log "supervisor up, destination id: $DEST_ID"
set_state idle

while true; do
    if ! session_started; then
        set_state idle
        MODE=""
        sleep 1
        continue
    fi

    MODE=""
    mirror_mode
    metric_inc "dest-$IDX.attempt.total"
    started=$(date +%s)

    # -c copy: no transcoding on the fan-out path. -rw_timeout bounds a stalled socket on both sides.
    CROCCANTE_DESTINATION_URL="$DST" LD_PRELOAD="$DESTINATION_SHIM" \
    ffmpeg -hide_banner -loglevel quiet \
        -rw_timeout "$RW_TIMEOUT" \
        -i "$(bus_url)" \
        -c copy \
        -rw_timeout "$RW_TIMEOUT" \
        -f "$OUTPUT_FORMAT" "$OUTPUT_PLACEHOLDER" &
    ff=$!
    atomic_write "$FFMPEG_PID_FILE" "$ff"

    # The supervisor owns its child: it ends it when the session stops (the nginx hooks run as another user and
    # cannot), and meanwhile reports what the feed carries.
    (
        # An output that has stayed up for RELAY_ERROR_CLEAR_SECONDS has recovered: its last error no longer
        # describes it, so the condell status stops reporting it.
        alive=0
        while kill -0 "$ff" 2>/dev/null; do
            alive=$((alive + 1))
            [ "$alive" -eq "${RELAY_ERROR_CLEAR_SECONDS:-10}" ] && rm -f "$ERROR_FILE"
            if ! session_started; then
                stop_relay
                break
            fi
            mirror_mode
            sleep 1
        done
    ) &
    watchdog=$!

    wait "$ff"
    rc=$?
    kill "$watchdog" 2>/dev/null
    wait "$watchdog" 2>/dev/null
    rm -f "$FFMPEG_PID_FILE"

    elapsed=$(( $(date +%s) - started ))

    if ! session_started; then
        log "session stopped; destination idle"
        metric_inc "dest-$IDX.result-transition.total"
        set_state idle
        backoff=1
        continue
    fi

    if [ "$elapsed" -ge 30 ]; then
        # It ran for a meaningful stretch, so whatever ended it was transient.
        log "relay ended after ${elapsed}s (rc=$rc); reconnecting"
        metric_inc "dest-$IDX.result-interrupted.total"
        backoff=1
        fails=0
    else
        log "relay failed after ${elapsed}s (rc=$rc); retrying in ${backoff}s"
        # The reason condell reports as the target's lastError. It names the exit, never the URL or key.
        atomic_write "$ERROR_FILE" "output failed after ${elapsed}s (ffmpeg exit $rc); retrying in ${backoff}s"
        metric_inc "dest-$IDX.result-failure.total"
        metric_inc "dest-$IDX.retry.total"
        set_state "backoff"
        atomic_write "$METRICS_DIR/dest-$IDX.backoff.seconds" "$backoff"
        slept=0
        while [ "$slept" -lt "$backoff" ] && session_started; do
            sleep 1
            slept=$((slept + 1))
        done
        # The first two minutes of failures are retried every two seconds at most. After a promotion the
        # destination refuses this copy until the old one lets go, and with the wait doubling to 16 s the
        # stream sat on Copacabana's standby for 18 s after it was free (2026-12-26 02:00 UTC).
        fails=$((fails + 1))
        backoff=$(( backoff * 2 ))
        if [ "$fails" -le "$QUICK_RETRIES" ]; then
            [ "$backoff" -gt 2 ] && backoff=2
        fi
        [ "$backoff" -gt "$BACKOFF_MAX" ] && backoff="$BACKOFF_MAX"
    fi
done
