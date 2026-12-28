#!/bin/sh
# Container entrypoint: initialize private state and hand PID 1 to nginx.
# Streams exist only as live condell orders (croccante#50-1), or as programs of
# the one-release /v1/programs adapter. Nothing is re-adopted after a restart:
# the clients re-apply their orders.
set -eu
umask 077

. /usr/local/bin/relay-lib.sh
LOG_TAG=entrypoint

# Fresh state on every start. A previous unclean stop must not leave a stale
# "publisher is live" marker behind.
rm -rf "$STATE_DIR"
mkdir -p "$PROGRAMS_DIR"

CONTROL_TOKEN_FILE="${CONTROL_TOKEN_FILE:-/run/secrets/croccante-control-token}"
if [ ! -s "$CONTROL_TOKEN_FILE" ]; then
    log "ERROR: CONTROL_TOKEN_FILE must name a readable, non-empty secret file"
    exit 1
fi

mkdir -p "$FILLER_STORE_DIR"

# No stream state is durable. control-server removes session records an older image left here.
mkdir -p "${CROCCANTE_STATE_DIR:-/var/lib/croccante/state}"

# The lifecycle surface is a separate process so nginx remains the RTMP PID 1.
# It receives the token through a mounted file, never a command-line argument.
# It also answers nginx's publish-auth callbacks on loopback.
/usr/local/bin/control-server.py &
CONTROL_SERVER_PID=$!
atomic_write "$STATE_DIR/control.pid" "$CONTROL_SERVER_PID"
sleep 1
if ! kill -0 "$CONTROL_SERVER_PID" 2>/dev/null; then
    log "ERROR: control or metrics listener failed to bind"
    wait "$CONTROL_SERVER_PID" || true
    exit 1
fi

# The test pattern for every destination with no source, and the LiveKit program monitor (the Alcántara
# panel's on-air feed). Both loop on their own until nginx accepts them; neither is PID 1.
/usr/local/bin/pattern_gen.py &
# The bus: one continuous feed per started stream, the only thing a destination supervisor copies.
/usr/local/bin/source_bus.py &
/usr/local/bin/livekit_monitor.py &

# ── nginx takes over as the foreground process ───────────────────────────────
log "starting nginx"
exec nginx -g 'daemon off;'
