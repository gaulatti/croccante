#!/bin/sh
# croccante blue/green relay swap (croccante#49-2).
#
#   bluegreen.sh deploy            build the idle colour from $BG_IMAGE, import, cut over
#   bluegreen.sh cutover <colour>  manual: move the public relay to <colour>
#   bluegreen.sh rollback          manual: move the relay back to the other colour
#   bluegreen.sh status            print the active colour and each container's state
#
# Two colours, blue and green, each a croccante container with its own state
# volume and as-aired directory. Fillers are a shared read-only directory. The
# front (front/) is the only public ingest; it forwards to the active colour.
#
# Deploy steps, each logged as "==> step ...":
#   1. preflight: inputs, image, and the host files the colours mount;
#   2. start the idle colour and wait for it to be healthy;
#   3. import: PUT the destination selection and GET the prepared filler.
#      If this fails, the idle colour is removed and the active colour, which
#      has not been touched, keeps relaying;
#   4. cut over: point the front at the new colour and validate it with
#      nginx -t before reload; release the old colour's destination keys;
#      open the new colour's keys; stop the old colour (its renderer
#      connection closes and the renderer reconnects through the front);
#   5. record the active colour.
#
# Destination keys are released by the old colour before the new one opens
# them. Two colours never hold the same destination key at once.
#
# Environment:
#   BG_STREAM_ID, AWS_REGION      required for every action that touches a colour; BG_STREAM_ID
#                                 names the stream the colours carry through the /v1/programs adapter
#   BG_IMAGE                      image reference to deploy (deploy only)
#   BG_FILLER_VERSION             the prepared filler version a session starts with
#   BG_SELECTION_FILE             JSON {"version", "destinations"} for the selection
#   BG_FRONT_IMAGE                front image; needed when the front is not running
#   BG_ROOT, BG_NETWORK, BG_DOCKER, BG_FRONT_NAME, BG_CONTROL_CALL  overrides (tests)
#   BG_SECRET_PROVIDER, BG_RUN_EXTRA  overrides for the colour containers (e2e only;
#                                 production leaves these unset and uses aws)
set -eu

DOCKER="${BG_DOCKER:-docker}"
ROOT="${BG_ROOT:-/opt/croccante}"
NETWORK="${BG_NETWORK:-broadcast-control}"
FRONT="${BG_FRONT_NAME:-croccante-front}"
FRONT_IMAGE="${BG_FRONT_IMAGE:-}"
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
CONTROL_CALL="${BG_CONTROL_CALL:-$SCRIPT_DIR/control_call.py}"
STATE="$ROOT/bluegreen"
ACTIVE_FILE="$STATE/active"
FRONT_DIR="$STATE/front"

log() { printf '==> %s\n' "$*"; }
fail() { printf '::error::bluegreen: %s\n' "$*" >&2; exit 1; }

colour_container() { printf 'croccante-%s' "$1"; }

other_colour() {
    case "$1" in
        blue) echo green ;;
        green) echo blue ;;
        *) fail "unknown colour '$1' (expected blue or green)" ;;
    esac
}

active_colour() {
    if [ -s "$ACTIVE_FILE" ]; then
        head -n 1 "$ACTIVE_FILE"
    fi
}

exists() { "$DOCKER" inspect "$1" >/dev/null 2>&1; }

is_running() {
    [ "$("$DOCKER" inspect -f '{{.State.Running}}' "$1" 2>/dev/null || echo false)" = true ]
}

wait_healthy() {
    _i=0
    while [ "$_i" -lt 30 ]; do
        _status=$("$DOCKER" inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null || echo starting)
        case "$_status" in
            healthy) log "$1 is healthy after ${_i}s"; return 0 ;;
            unhealthy) return 1 ;;
        esac
        _i=$((_i + 1))
        sleep 1
    done
    return 1
}

ensure_network() {
    "$DOCKER" network inspect "$NETWORK" >/dev/null 2>&1 || "$DOCKER" network create "$NETWORK" >/dev/null || fail "docker network create $NETWORK"
}

# Starts one colour. Colours publish no host port: the front owns 1935.
run_colour() {
    _c="$1"; _image="$2"; _name=$(colour_container "$_c")
    mkdir -p "$STATE/$_c/as-aired"
    "$DOCKER" run -d --name "$_name" --restart unless-stopped --network "$NETWORK" \
        -e AWS_REGION="$AWS_REGION" \
        -e CROCCANTE_ENVIRONMENT=production \
        -e DESTINATION_SECRET_PROVIDER="${BG_SECRET_PROVIDER:-aws}" \
        -e AWS_SHARED_CREDENTIALS_FILE=/run/secrets/aws-credentials \
        --mount type=bind,src="$ROOT/control-token",dst=/run/secrets/croccante-control-token,readonly \
        --mount type=bind,src="$ROOT/aws-credentials",dst=/run/secrets/aws-credentials,readonly \
        --mount type=bind,src="$ROOT/fillers",dst=/var/lib/croccante/fillers,readonly \
        --mount type=bind,src="$STATE/$_c/as-aired",dst=/var/lib/croccante/as-aired \
        --mount type=volume,src="croccante-state-$_c",dst=/var/lib/croccante/state \
        ${BG_RUN_EXTRA:-} \
        "$_image" >/dev/null || fail "docker run $_name from $_image"
}

# One control-API command against a colour. The body is the selection file;
# the in-container helper reads the token from the mounted secret.
api() {
    _c="$1"; _action="$2"; _name=$(colour_container "$_c")
    _key="bg-$_action-$_c-$(date +%s)-$$"
    _sequence=$(date +%s)
    "$DOCKER" exec -i "$_name" python3 -c "$CONTROL_CODE" \
        "$_action" "$BG_FILLER_VERSION" "$_key" "$_sequence" "$BG_STREAM_ID" < "$BG_SELECTION_FILE"
}

# Points the front at colour $1. The candidate is validated before any reload;
# on failure the previous file is restored and the front keeps its old config.
front_point_at() {
    _c="$1"
    if ! is_running "$FRONT"; then
        [ -n "$FRONT_IMAGE" ] || fail "BG_FRONT_IMAGE is not set and $FRONT is not running"
    fi
    mkdir -p "$FRONT_DIR"
    _live="$FRONT_DIR/active-upstream.conf"
    _next="$_live.next"
    _prev="$_live.prev"
    printf 'upstream active {\n    server %s:1935;\n}\n' "$(colour_container "$_c")" > "$_next"
    if [ -f "$_live" ]; then cp -p "$_live" "$_prev"; else rm -f "$_prev"; fi
    mv -f "$_next" "$_live"

    if is_running "$FRONT"; then
        if ! "$DOCKER" exec "$FRONT" nginx -t >/dev/null 2>&1; then
            front_restore; return 1
        fi
        log "front config for $_c passed nginx -t; reloading"
        if ! "$DOCKER" exec "$FRONT" nginx -s reload >/dev/null 2>&1; then
            front_restore; return 1
        fi
        return 0
    fi

    exists "$FRONT" && "$DOCKER" rm -f "$FRONT" >/dev/null 2>&1
    "$DOCKER" run -d --name "$FRONT" --restart unless-stopped --network "$NETWORK" \
        -p 127.0.0.1:1935:1935 \
        --mount type=bind,src="$FRONT_DIR",dst=/etc/nginx/croccante,readonly \
        "$FRONT_IMAGE" >/dev/null || { front_restore; return 1; }
    is_running "$FRONT" || { front_restore; return 1; }
    log "front started on $_c"
}

front_restore() {
    _live="$FRONT_DIR/active-upstream.conf"
    if [ -f "$_live.prev" ]; then mv -f "$_live.prev" "$_live"; fi
}

# Brings a colour to a healthy, imported state. Step 2 and step 3 of deploy.
prepare() {
    _c="$1"; _name=$(colour_container "$_c")
    if ! is_running "$_name"; then
        log "starting $_name"
        "$DOCKER" start "$_name" >/dev/null || return 1
    fi
    wait_healthy "$_name" || return 1
    log "importing destinations and filler $BG_FILLER_VERSION into $_c"
    api "$_c" import >/dev/null
}

# Moves the relay from $1 (may be empty) to $2. Assumes $2 is prepared.
cutover() {
    _from="$1"; _to="$2"
    if [ "$_from" = "$_to" ]; then
        log "relay is already on $_to; nothing to do"
        return 0
    fi
    _from_name=""
    if [ -n "$_from" ]; then _from_name=$(colour_container "$_from"); fi

    log "step 4a: point the front at $_to (validated with nginx -t before reload)"
    front_point_at "$_to" || fail "front config for $_to did not validate or reload; ${_from:-nothing} is still relaying"

    if [ -n "$_from" ] && is_running "$_from_name"; then
        log "step 4b: release $_from's destination keys before $_to opens them"
        api "$_from" stop >/dev/null || {
            log "release on $_from failed; restoring the front to $_from"
            front_point_at "$_from" >/dev/null 2>&1 || true
            fail "stop on $_from failed; $_from keeps relaying"
        }
    fi

    log "step 4c: open $_to's destination keys"
    if ! api "$_to" start >/dev/null; then
        if [ -n "$_from" ]; then
            log "start on $_to failed; reopening $_from and restoring the front"
            api "$_from" start >/dev/null 2>&1 || true
            front_point_at "$_from" >/dev/null 2>&1 || true
        fi
        fail "start on $_to failed"
    fi

    if [ -n "$_from" ]; then
        log "step 4d: stop $_from (its renderer connection closes and reconnects through the front)"
        "$DOCKER" stop "$_from_name" >/dev/null || fail "docker stop $_from_name"
    fi

    mkdir -p "$STATE"
    printf '%s\n' "$_to" > "$ACTIVE_FILE.next"
    mv -f "$ACTIVE_FILE.next" "$ACTIVE_FILE"
    log "cutover complete: relay is on $_to"
}

# Preflight: every missing input and host file is named before any container is touched.
require_inputs() {
    _missing=""
    for _name in BG_STREAM_ID AWS_REGION BG_FILLER_VERSION; do
        eval "_value=\${$_name:-}"
        [ -n "$_value" ] || { printf '::error::bluegreen: %s is not set\n' "$_name" >&2; _missing="$_missing $_name"; }
    done
    for _file in "${BG_SELECTION_FILE:-BG_SELECTION_FILE}" "$ROOT/control-token" "$ROOT/aws-credentials" "$CONTROL_CALL"; do
        [ -s "$_file" ] || { printf '::error::bluegreen: missing or empty %s\n' "$_file" >&2; _missing="$_missing $_file"; }
    done
    [ -z "$_missing" ] || fail "preflight: missing$_missing"
}

deploy() {
    [ -n "${BG_IMAGE:-}" ] || fail "BG_IMAGE is not set"
    require_inputs
    _active=$(active_colour)
    if [ -z "$_active" ]; then
        if is_running "$(colour_container blue)"; then
            fail "blue is running but the active colour is not recorded; reconcile by hand before deploying"
        fi
        _target=blue
    else
        _target=$(other_colour "$_active")
    fi
    _target_name=$(colour_container "$_target")

    log "step 1: preflight ok; active=${_active:-none}; building $_target from $BG_IMAGE"
    "$DOCKER" image inspect "$BG_IMAGE" >/dev/null 2>&1 || "$DOCKER" pull "$BG_IMAGE" >/dev/null || fail "docker pull $BG_IMAGE"
    ensure_network
    if exists "$_target_name"; then
        log "removing a $_target container left by an earlier attempt"
        "$DOCKER" rm -f "$_target_name" >/dev/null || fail "docker rm $_target_name"
    fi

    log "step 2: start $_target from $BG_IMAGE"
    run_colour "$_target" "$BG_IMAGE"
    if ! wait_healthy "$_target_name"; then
        "$DOCKER" logs --tail 50 "$_target_name" 2>&1 || true
        "$DOCKER" rm -f "$_target_name" >/dev/null 2>&1 || true
        fail "$_target did not become healthy; ${_active:-no colour} keeps relaying and $_target is removed"
    fi

    log "step 3: import destinations and filler $BG_FILLER_VERSION into $_target"
    if ! api "$_target" import >/dev/null; then
        "$DOCKER" rm -f "$_target_name" >/dev/null 2>&1 || true
        fail "import into $_target failed at step 3; ${_active:-no colour} keeps relaying and $_target is removed"
    fi

    log "step 4: cut over ${_active:-none} -> $_target"
    cutover "$_active" "$_target"
    log "step 5: deploy finished; $_target is on air, ${_active:-no colour} is stopped"
}

manual_cutover() {
    _to="$1"
    other_colour "$_to" >/dev/null
    require_inputs
    _active=$(active_colour)
    if [ "$_to" = "$_active" ]; then
        log "relay is already on $_to; nothing to do"
        return 0
    fi
    log "manual cutover: ${_active:-none} -> $_to"
    prepare "$_to" || fail "$_to could not be prepared; ${_active:-no colour} keeps relaying"
    cutover "$_active" "$_to"
}

rollback() {
    _active=$(active_colour)
    [ -n "$_active" ] || fail "no active colour is recorded; there is nothing to roll back"
    _to=$(other_colour "$_active")
    exists "$(colour_container "$_to")" || fail "no $_to container exists to roll back to; deploy the previous image instead"
    require_inputs
    log "manual rollback: $_active -> $_to"
    prepare "$_to" || fail "$_to could not be prepared; $_active keeps relaying"
    cutover "$_active" "$_to"
}

status() {
    printf 'active=%s\n' "$(active_colour)"
    for _c in blue green; do
        _name=$(colour_container "$_c")
        if exists "$_name"; then
            printf '%s running=%s health=%s\n' "$_name" \
                "$(is_running "$_name" && echo true || echo false)" \
                "$("$DOCKER" inspect -f '{{.State.Health.Status}}' "$_name" 2>/dev/null || echo none)"
        else
            printf '%s absent\n' "$_name"
        fi
    done
    if exists "$FRONT"; then
        printf '%s running=%s\n' "$FRONT" "$(is_running "$FRONT" && echo true || echo false)"
    else
        printf '%s absent\n' "$FRONT"
    fi
}

usage() {
    cat >&2 <<'USAGE'
usage: bluegreen.sh deploy | cutover <blue|green> | rollback | status
USAGE
    exit 2
}

main() {
    _cmd="${1:-}"
    [ $# -gt 0 ] && shift
    case "$_cmd" in
        deploy) CONTROL_CODE=$(cat "$CONTROL_CALL" 2>/dev/null) || fail "cannot read $CONTROL_CALL"; deploy ;;
        cutover) [ $# -eq 1 ] || usage; CONTROL_CODE=$(cat "$CONTROL_CALL" 2>/dev/null) || fail "cannot read $CONTROL_CALL"; manual_cutover "$1" ;;
        rollback) CONTROL_CODE=$(cat "$CONTROL_CALL" 2>/dev/null) || fail "cannot read $CONTROL_CALL"; rollback ;;
        status) status ;;
        *) usage ;;
    esac
}

main "$@"
