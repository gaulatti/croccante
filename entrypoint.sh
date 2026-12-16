#!/bin/sh
# Container entrypoint: initialize private state and hand PID 1 to nginx.
# Programs are created by their first authenticated PUT on the control API.
# Destination resolution and supervisor creation happen atomically at Start.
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

# Durable lifecycle record (requested state, identities, filler version, destination references; never a
# resolved URL). A persisted session is re-adopted by control-server, not here (croccante#48-2).
mkdir -p "${CROCCANTE_STATE_DIR:-/var/lib/croccante/state}"

# The lifecycle surface is a separate process so nginx remains the RTMP PID 1.
# It receives the token through a mounted file, never a command-line argument.
# It also answers nginx's publish-auth callbacks on loopback.
/usr/local/bin/control-server.py &
atomic_write "$STATE_DIR/control.pid" "$!"

# ── nginx takes over as the foreground process ───────────────────────────────
log "starting nginx"
exec nginx -g 'daemon off;'
