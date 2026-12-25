#!/bin/sh
# Healthy means: nginx and the lifecycle controller are accepting work, and for
# every program, each destination supervisor is alive and its state agrees with
# that program's explicit requested session state.
#
# A supervisor legitimately sits in "idle" (no publisher) or "backoff" (the
# destination is rejecting us). Neither is unhealthy on its own. What is
# unhealthy: a supervisor process that died, or one still reporting "idle"
# while a publisher is connected, or one claiming to relay with no ffmpeg.

set -u
. /usr/local/bin/relay-lib.sh

# Checks the program selected by use_program. Prints the first failure and returns 1.
check_program() {
    COUNT=$(cat "$PROGRAM_DIR/dest.count" 2>/dev/null) || { echo "$STREAM_ID: no destination count"; return 1; }
    case "$COUNT" in ''|*[!0-9]*) echo "$STREAM_ID: invalid destination count"; return 1 ;; esac

    REQUESTED_STATE=$(cat "$REQUESTED_STATE_FILE" 2>/dev/null) || { echo "$STREAM_ID: no requested session state"; return 1; }
    case "$REQUESTED_STATE" in
        started|stopped) ;;
        *) echo "$STREAM_ID: invalid requested session state"; return 1 ;;
    esac
    # A condell stream (control/condell) has no filler; a legacy session needs its prepared one.
    if [ "$REQUESTED_STATE" = "started" ] && [ ! -f "$CONTROL_DIR/condell" ] && ! active_filler_file >/dev/null; then
        echo "$STREAM_ID: active session has no valid prepared filler"
        return 1
    fi
    if [ "$REQUESTED_STATE" = "started" ] && [ "$COUNT" -eq 0 ]; then
        echo "$STREAM_ID: active session has no destination supervisors"
        return 1
    fi

    i=1
    while [ "$i" -le "$COUNT" ]; do
        # An empty slot: its destination was removed while the stream ran.
        if [ ! -f "$PROGRAM_DIR/dest-$i.id" ] && [ ! -f "$PROGRAM_DIR/dest-$i.wrapper.pid" ]; then
            i=$((i + 1))
            continue
        fi
        pid_alive "$PROGRAM_DIR/dest-$i.wrapper.pid" || { echo "$STREAM_ID: supervisor $i is dead"; return 1; }

        state=$(cat "$PROGRAM_DIR/dest-$i.state" 2>/dev/null || echo unknown)

        if [ "$REQUESTED_STATE" = "stopped" ]; then
            if [ "$state" != "idle" ] || pid_alive "$PROGRAM_DIR/dest-$i.ffmpeg.pid"; then
                echo "$STREAM_ID: supervisor $i is not idle while the session is stopped"
                return 1
            fi
            i=$((i + 1))
            continue
        fi

        # Started before the first publisher is a healthy waiting state and must
        # not connect a destination. Once media has appeared, idle/waiting would
        # starve the explicitly active session.
        if [ ! -f "$PUBLISHER_SEEN_FILE" ] && [ "$state" = "waiting" ]; then
            i=$((i + 1))
            continue
        fi
        if [ "$state" = "idle" ] || [ "$state" = "waiting" ]; then
            echo "$STREAM_ID: supervisor $i is $state during an active media session"
            return 1
        fi

        if [ "$state" = "relaying" ] && ! pid_alive "$PROGRAM_DIR/dest-$i.ffmpeg.pid"; then
            echo "$STREAM_ID: supervisor $i claims to be relaying but has no ffmpeg"
            return 1
        fi

        # Filler is healthy, but only if it is actually pushing. A filler-mode
        # supervisor with no ffmpeg is a starved outbound leg wearing a green badge.
        if [ "$state" = "filler" ] && ! pid_alive "$PROGRAM_DIR/dest-$i.ffmpeg.pid"; then
            echo "$STREAM_ID: supervisor $i claims to be filling but has no ffmpeg"
            return 1
        fi

        # Likewise the test pattern, sent while there is no source.
        if [ "$state" = "pattern" ] && ! pid_alive "$PROGRAM_DIR/dest-$i.ffmpeg.pid"; then
            echo "$STREAM_ID: supervisor $i claims to send the test pattern but has no ffmpeg"
            return 1
        fi

        i=$((i + 1))
    done
    return 0
}

nc -z 127.0.0.1 1935 || { echo "nginx not accepting on 1935"; exit 1; }
pid_alive "$STATE_DIR/control.pid" || { echo "lifecycle control server is dead"; exit 1; }

# nginx is the authority on whether a stream is actually arriving. If it sees a
# publisher and no program has one admitted, the publish callbacks are broken.
NGINX_PUBLISHERS=$(nginx_publisher_count)
ADMITTED=0
PROGRAM_COUNT=0
for DIRECTORY in "$PROGRAMS_DIR"/*/; do
    [ -d "$DIRECTORY" ] || continue
    PROGRAM_COUNT=$((PROGRAM_COUNT + 1))
    use_program "$(basename "$DIRECTORY")" || { echo "invalid program directory"; exit 1; }
    [ -f "$PUBLISHER_FILE" ] && ADMITTED=$((ADMITTED + 1))
    check_program || exit 1
done

if [ "${NGINX_PUBLISHERS:-0}" -gt "$ADMITTED" ]; then
    echo "nginx reports $NGINX_PUBLISHERS publisher(s) but $ADMITTED admitted; the publish callbacks are failing"
    exit 1
fi

echo "ok: programs=$PROGRAM_COUNT, nginx up, control up, admitted_publishers=$ADMITTED, nginx_publishers=${NGINX_PUBLISHERS:-0}"
