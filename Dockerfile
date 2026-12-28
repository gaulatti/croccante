FROM alpine:3.21 AS destination-shim-builder

RUN apk add --no-cache build-base
COPY destination_url_shim.c /tmp/destination_url_shim.c
RUN cc -shared -fPIC -O2 -Wall -Wextra -Werror \
        -o /tmp/croccante-destination-shim.so /tmp/destination_url_shim.c -ldl

FROM alpine:3.21

ARG BUILD_VERSION=development
ENV CROCCANTE_BUILD_VERSION=$BUILD_VERSION

# ca-certificates is what makes ffmpeg's native rtmps:// usable — it replaces
# the stunnel sidecar this image used to carry for Facebook. See
# docs/architecture.md for the evidence behind that removal.
RUN apk add --no-cache \
        nginx \
        nginx-mod-rtmp \
        ffmpeg \
        python3 \
        py3-boto3 \
        py3-pip \
        ca-certificates \
        font-dejavu \
        tzdata \
    && update-ca-certificates \
    && mkdir -p /var/log/nginx /run/nginx /var/lib/croccante/as-aired

COPY requirements-mcp.txt /tmp/requirements-mcp.txt
RUN python3 -m pip install --no-cache-dir --break-system-packages -r /tmp/requirements-mcp.txt && rm /tmp/requirements-mcp.txt

COPY nginx.conf        /etc/nginx/nginx.conf
COPY relay-lib.sh      /usr/local/bin/relay-lib.sh
COPY relay-dest.sh     /usr/local/bin/relay-dest.sh
COPY pattern_gen.py slate.py source_bus.py /usr/local/bin/
COPY livekit_monitor.py /usr/local/bin/livekit_monitor.py
COPY healthcheck.sh    /usr/local/bin/healthcheck.sh
COPY control-server.py /usr/local/bin/control-server.py
COPY destination_store.py /usr/local/bin/destination_store.py
COPY destination_runtime.py /usr/local/bin/destination_runtime.py
COPY handover.py       /usr/local/bin/handover.py
COPY --from=destination-shim-builder /tmp/croccante-destination-shim.so /usr/local/lib/croccante-destination-shim.so
COPY relay_metrics.py  /usr/local/bin/relay_metrics.py
COPY filler_store.py   /usr/local/bin/filler_store.py
COPY as_aired_capture.py /usr/local/bin/as_aired_capture.py
COPY capture_runtime.py /usr/local/bin/capture_runtime.py
COPY recording_manifest.py /usr/local/bin/recording_manifest.py
COPY mcp_*.py pompeii_client.py programs.py /usr/local/bin/
# condell v1 distribute role: engine, wire codec and the deploy gate (croccante#50).
COPY condell_*.py /usr/local/bin/
COPY entrypoint.sh     /entrypoint.sh

RUN chmod +x /entrypoint.sh /usr/local/bin/relay-*.sh /usr/local/bin/pattern_gen.py /usr/local/bin/source_bus.py /usr/local/bin/livekit_monitor.py /usr/local/bin/healthcheck.sh /usr/local/bin/control-server.py

EXPOSE 1935
EXPOSE 8081
EXPOSE 9101

# Checks relay supervisor liveness, not just the listener. See healthcheck.sh.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD /usr/local/bin/healthcheck.sh || exit 1

ENTRYPOINT ["/entrypoint.sh"]
