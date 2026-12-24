#!/bin/sh
# The test pattern Croccante sends wherever there is no source (owner, 2026-12-24: "croccante should be
# active even if there's no source"). A PM5544-inspired card, the same design Pioggia shows for Celesti's
# audio-only slots, with the date and a running clock.
#
# One generator for the whole relay: it publishes to the loopback-only nginx application `pattern`
# (PATTERN_URL), and every consumer (destination supervisors, the LiveKit monitor) copies from it with
# -c copy, so the encode costs the same whatever the number of programs or destinations.
#
# The static card is drawn once into a PNG; per frame only the date and the clock are drawn on it.
# The loop never exits: a failed encode is retried after a short pause.

set -u

. /usr/local/bin/relay-lib.sh
LOG_TAG=pattern

FONT="${PATTERN_FONT:-/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf}"
CARD="$STATE_DIR/pattern-card.png"
# The clock's zone: the station's (ModoItaliano airs from New York).
export TZ="${PATTERN_TZ:-America/New_York}"

# 1920x1080, laid out in the proportions of Pioggia's Pm5544PatternView.
card_filter() {
    bars=""
    x=414
    for color in F3E52C 3DD4DF 3CBD4E CE4BBA D8504F 3766C7; do
        bars="$bars,drawbox=x=$x:y=81:w=182:h=103:c=0x$color:t=fill"
        x=$((x + 182))
    done
    grays=""
    x=414
    for color in F5F5F5 C8C8C8 969696 646464 373737 0F0F0F; do
        grays="$grays,drawbox=x=$x:y=907:w=182:h=87:c=0x$color:t=fill"
        x=$((x + 182))
    done
    # The circle: filled light grey, an outer and an inner ring, and its cross.
    d='hypot(X-960,Y-540)'
    ink="lt(abs($d-367),2)+lt(abs($d-272),1)+lt($d,367)*(lt(abs(Y-540),1)+lt(abs(X-960),1))"
    printf '%s' "drawgrid=w=iw/6:h=ih/6:t=1:c=0xA0A0A0"
    printf '%s' ",drawbox=x=0:y=0:w=iw:h=81:c=0x181818:t=fill$bars"
    printf '%s' ",format=rgb24,geq=r='if($ink,24,if(lt($d,367),244,r(X,Y)))':g='if($ink,24,if(lt($d,367),244,g(X,Y)))':b='if($ink,24,if(lt($d,367),244,b(X,Y)))'"
    printf '%s' "$grays,drawbox=x=0:y=0:w=27:h=ih:c=0x121212:t=fill"
    printf '%s' ",drawtext=fontfile=$FONT:text='NO SOURCE':fontsize=40:fontcolor=0x181818:x=(w-tw)/2:y=600"
}

make_card() {
    ffmpeg -hide_banner -loglevel error -y \
        -f lavfi -i "color=c=0xD4D4D4:s=1920x1080:r=1" \
        -vf "$(card_filter)" -frames:v 1 "$CARD.tmp.png" \
        && mv -f "$CARD.tmp.png" "$CARD"
}

clock_filter() {
    printf '%s' "drawtext=fontfile=$FONT:text='%{localtime\:%a, %b %d}':fontsize=43:fontcolor=white:x=58:y=19"
    printf '%s' ",drawtext=fontfile=$FONT:text='%{localtime\:%T}':fontsize=43:fontcolor=white:x=w-tw-58:y=19"
    printf '%s' ",format=yuv420p"
}

until make_card; do
    log "could not draw the test card; retrying"
    sleep 5
done
log "test card ready"

while true; do
    ffmpeg -hide_banner -loglevel error \
        -re -loop 1 -framerate 30 -i "$CARD" \
        -f lavfi -i "anullsrc=r=48000:cl=stereo" \
        -vf "$(clock_filter)" \
        -c:v libx264 -preset ultrafast -tune zerolatency -profile:v high -bf 0 \
        -r 30 -g 60 -keyint_min 60 -sc_threshold 0 \
        -b:v 2500k -maxrate 2500k -bufsize 5000k \
        -c:a aac -b:a 128k \
        -f flv "$PATTERN_URL"
    log "pattern encoder exited (rc=$?); restarting"
    sleep 2
done
