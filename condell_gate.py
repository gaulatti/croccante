"""Deploy gate: may the running container be replaced now? (croccante#50-4)

Run inside the running container by the deploy workflow:

    docker exec croccante python3 /usr/local/bin/condell_gate.py

It calls ``condell.v1.StreamControl/List`` with ``all_holders=true`` and the admin
PAT (``condell:stream:admin``) mounted at ``CONDELL_ADMIN_TOKEN_FILE``, and prints
one line:

    safe                  no stream is on air; exit 0
    on-air:<id>,<id>      the swap must wait; exit 3
    error:<reason>        no answer; the swap must not proceed; exit 2

A stream is on air while its state is live, standby (filler) or failed (an
output may still be running). The token is never printed. No program identifier
is involved: every stream the runtime holds is checked.
"""

from __future__ import annotations

import os
import sys
from typing import Mapping

import condell_wire as wire

TOKEN_FILE = "/run/secrets/condell-admin-token"
DEFAULT_TARGET = "127.0.0.1:50051"
LIST_METHOD = f"/{wire.SERVICE}/List"
ON_AIR_STATES = frozenset({wire.LIVE, wire.STANDBY, wire.FAILED})
TIMEOUT_SECONDS = 5


def on_air(streams: tuple[wire.StreamStatus, ...]) -> list[str]:
    return sorted(status.stream_id for status in streams if status.state in ON_AIR_STATES)


def main(argv: list[str] | None = None, *, grpc_module: object | None = None,
         environ: Mapping[str, str] | None = None) -> int:
    source = os.environ if environ is None else environ
    token_file = source.get("CONDELL_ADMIN_TOKEN_FILE", TOKEN_FILE)
    target = source.get("CONDELL_GRPC_BIND", DEFAULT_TARGET)
    try:
        with open(token_file, encoding="utf-8") as handle:
            token = handle.read().strip()
    except OSError:
        token = ""
    if not token:
        print("error:admin-token-missing")
        return 2
    if grpc_module is None:
        import grpc as grpc_module
    grpc = grpc_module
    channel = grpc.insecure_channel(target)
    try:
        call = channel.unary_unary(LIST_METHOD)
        raw = call(
            wire.encode_list_request(True),
            metadata=(("authorization", f"Bearer {token}"),),
            timeout=TIMEOUT_SECONDS,
        )
        streams = wire.decode_list_response(raw)
    except grpc.RpcError as error:
        print(f"error:{getattr(error.code(), 'name', 'rpc')}")
        return 2
    except wire.WireError:
        print("error:undecodable")
        return 2
    finally:
        channel.close()
    live = on_air(streams)
    if live:
        print("on-air:" + ",".join(live))
        return 3
    print("safe")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
