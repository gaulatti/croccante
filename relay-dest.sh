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
# Lifecycle:
#   idle      — explicitly stopped; nothing is pushed
#   relaying  — publisher live; ffmpeg copies the stream to this destination
#   filler    — session open but publisher gone; the pre-encoded filler asset
#               is looped to this destination so the outbound leg never starves
#   pattern   — session open with no source and no prepared filler (before the
#               first publisher, or a condell stream, which has no filler): the
#               relay's test pattern (pattern_gen.py) is copied to this
#               destination. Owner, 2026-12-24: Croccante is active even when
#               there is no source.
#   backoff   — the last relay attempt failed; waiting before retrying
#
# The loop never exits. A publisher gap, a dead network, or a rejecting
# destination all resolve themselves once conditions recover, with no restart.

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

backoff=1

set_state() {
    atomic_write "$STATE_FILE" "$1"
    if [ "$1" != "backoff" ]; then
        atomic_write "$METRICS_DIR/dest-$IDX.backoff.seconds" 0
    fi
}

# End the running ffmpeg now. One TERM is not enough: an ffmpeg blocked reading a source that has gone quiet
# ignores a single signal until its socket timeout, which left the destination with no picture for 20 s when the
# publisher was replaced (modoitaliano.tv, 2026-12-25). It gets one second to leave, then it is killed.
stop_relay() {
    kill "$ff" 2>/dev/null
    sleep 1
    kill -KILL "$ff" 2>/dev/null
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
    # The publisher marker holds the application the publisher was admitted on
    # (ingest, or the one-release live alias). The stream name is the program.
    APPLICATION=""
    if [ -f "$PUBLISHER_FILE" ]; then
        APPLICATION=$(cat "$PUBLISHER_FILE" 2>/dev/null)
    fi

    if ! session_started; then
        set_state idle
        sleep 1
        continue
    fi

    if [ -n "${APPLICATION:-}" ]; then
        MODE=relaying
        SRC="rtmp://127.0.0.1:1935/$APPLICATION/$STREAM_ID"
        log "relaying source to destination id: $DEST_ID"
    elif [ -f "$PUBLISHER_SEEN_FILE" ] && SRC=$(active_filler_file); then
        MODE=filler
        log "publisher gone; filling destination id: $DEST_ID"
    else
        MODE=pattern
        SRC=$(slate_url)
        log "no source; sending the test pattern to destination id: $DEST_ID"
    fi
    set_state "$MODE"
    metric_inc "dest-$IDX.attempt.total"
    if [ "$MODE" = filler ]; then
        metric_inc "dest-$IDX.filler-activation.total"
    elif [ "$MODE" = pattern ]; then
        metric_inc "dest-$IDX.pattern-activation.total"
    fi

    started=$(date +%s)

    # -c copy: no transcoding on the fan-out path.
    # -rw_timeout: bounds a stalled socket. (-stimeout is RTSP-only and was
    # removed in ffmpeg 6; using it here made the relay fail to start at all.)
    # Both modes are -c copy. Filler was encoded once by filler_store.py at the
    # configured broadcast profile, so no encoder runs per destination and a
    # destination sees identical parameters across live/filler transitions.
    if [ "$MODE" = filler ]; then
        # -re paces the file at realtime; without it ffmpeg would blast the
        # whole loop at the destination as fast as the socket accepts it.
        # +genpts keeps timestamps monotonic across loop wraps.
        CROCCANTE_DESTINATION_URL="$DST" LD_PRELOAD="$DESTINATION_SHIM" \
        ffmpeg -hide_banner -loglevel quiet \
            -re -stream_loop -1 -fflags +genpts \
            -i "$SRC" \
            -c copy \
            -rw_timeout "$RW_TIMEOUT" \
            -f "$OUTPUT_FORMAT" "$OUTPUT_PLACEHOLDER" &
    else
        CROCCANTE_DESTINATION_URL="$DST" LD_PRELOAD="$DESTINATION_SHIM" \
        ffmpeg -hide_banner -loglevel quiet \
            -rw_timeout "$RW_TIMEOUT" \
            -i "$SRC" \
            -c copy \
            -rw_timeout "$RW_TIMEOUT" \
            -f "$OUTPUT_FORMAT" "$OUTPUT_PLACEHOLDER" &
    fi
    ff=$!
    atomic_write "$FFMPEG_PID_FILE" "$ff"

    # Tear the relay down promptly when the publisher goes away.
    #
    # This cannot be left to relay-stop.sh: the nginx hooks run as the nginx
    # worker user and ffmpeg runs as root, so the hook has no permission to
    # signal it. Nor should it be left to -rw_timeout, which would take the
    # full timeout to notice. The supervisor owns its own child, so it does
    # the teardown itself.
    # Tear the current mode down as soon as the world changes under it: in
    # relaying that means the publisher vanished, in filler it means the
    # publisher came back and we must stop pushing black frames over them.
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
            elif [ "$MODE" = filler ] || [ "$MODE" = pattern ]; then
                [ -f "$PUBLISHER_FILE" ] && { stop_relay; break; }
                # The channel's own slate became ready (or went away) under the generic one: switch to it.
                [ "$MODE" = pattern ] && [ "$(slate_url)" != "$SRC" ] && { stop_relay; break; }
            else
                [ -f "$PUBLISHER_FILE" ] || { stop_relay; break; }
            fi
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

    if [ "$MODE" = relaying ] && [ ! -f "$PUBLISHER_FILE" ]; then
        # Expected: the publisher dropped. The next iteration picks up filler.
        log "live relay ended after ${elapsed}s; switching to filler"
        metric_inc "dest-$IDX.result-transition.total"
        backoff=1
        continue
    fi

    if { [ "$MODE" = filler ] || [ "$MODE" = pattern ]; } && [ -f "$PUBLISHER_FILE" ]; then
        # Expected: the publisher returned.
        log "$MODE ended after ${elapsed}s; switching to live"
        metric_inc "dest-$IDX.result-transition.total"
        backoff=1
        continue
    fi

    if [ "$elapsed" -ge 30 ]; then
        # It ran for a meaningful stretch, so whatever ended it was transient.
        log "relay ended after ${elapsed}s (rc=$rc); reconnecting"
        metric_inc "dest-$IDX.result-interrupted.total"
        backoff=1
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
        backoff=$(( backoff * 2 ))
        [ "$backoff" -gt "$BACKOFF_MAX" ] && backoff="$BACKOFF_MAX"
    fi
done
