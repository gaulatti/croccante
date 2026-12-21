"""Shared harness for the condell promotion checks (croccante#50-3, #50-6). Not a test module.

It needs Docker, ffmpeg, grpcio, a built Croccante image (CONDELL_IMAGE) and the test
sink image (CONDELL_SINK_IMAGE, built from test/sink/). Nothing here is run by CI or
deploy (leonardo:docs/ci-cd-standard.md): the checks are promotion checks only.

The Authorizer is a host-side gRPC server answering Pompeii's Authorize from the
condell#1 PAT vectors (test/fixtures/condell/pat.json) with fixed principals, as the
condell-authorizer does. The container reaches it through host.docker.internal.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent import futures
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "test"))

import condell_wire as wire  # noqa: E402
from condell_fakes import FakeAuthorizer  # noqa: E402
from pompeii_client import SERVICE_METHOD, AuthorizeResult  # noqa: E402

RUN_ID = str(os.getpid())
NETWORK = f"croccante-condell-{RUN_ID}"
CONTAINER = f"croccante-condell-{RUN_ID}"
REQUIRED = ("CONDELL_IMAGE", "CONDELL_SINK_IMAGE")


def require_inputs() -> None:
    missing = [name for name in REQUIRED if not os.environ.get(name)]
    if missing:
        raise unittest.SkipTest("promotion inputs not set: " + ", ".join(missing))


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("0.0.0.0", 0))
        return probe.getsockname()[1]


# --- the Authorizer ------------------------------------------------------------------

def _varint(value: int) -> bytes:
    return wire.encode_varint(value)


def _text(number: int, value: str) -> bytes:
    raw = value.encode("utf-8")
    return _varint((number << 3) | 2) + _varint(len(raw)) + raw


def encode_authorize_response(result: AuthorizeResult) -> bytes:
    """AuthorizeResponse as pompeii_client decodes it: 1 authenticated, 2 allowed, 3 reason,
    4 subject, 5 effective_permissions, 6 roles, 7 principal_id."""
    body = _varint(1 << 3) + _varint(int(result.authenticated))
    body += _varint(2 << 3) + _varint(int(result.allowed))
    body += _text(3, result.reason) + _text(4, result.subject)
    for permission in result.effective_permissions:
        body += _text(5, permission)
    for role in result.roles:
        body += _text(6, role)
    return body + _text(7, result.principal_id)


def decode_authorize_request(data: bytes) -> tuple[str, str]:
    fields = wire.parse(data)
    return wire._text(fields, 1), wire._text(fields, 2)


class AuthorizerServer:
    """condell-authorizer stand-in: fixed principals, no persistence, can be taken down."""

    def __init__(self) -> None:
        import grpc

        self.decisions = FakeAuthorizer()
        self.port = free_port()
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        service, method = SERVICE_METHOD.strip("/").split("/")

        def authorize(request: bytes, context) -> bytes:
            token, permission = decode_authorize_request(request)
            if self.decisions.down:
                context.abort(grpc.StatusCode.UNAVAILABLE, "down")
            return encode_authorize_response(self.decisions.authorize(token, permission))

        handler = grpc.unary_unary_rpc_method_handler(authorize)
        self.server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(service, {method: handler}),))
        self.server.add_insecure_port(f"0.0.0.0:{self.port}")
        self.server.start()

    def close(self) -> None:
        self.server.stop(0)


# --- StreamControl client ----------------------------------------------------------

class RpcRefused(Exception):
    def __init__(self, code: str, reason: str) -> None:
        super().__init__(f"{code} {reason}")
        self.code, self.reason = code, reason


class StreamControlClient:
    def __init__(self, target: str) -> None:
        import grpc

        self.grpc = grpc
        self.channel = grpc.insecure_channel(target)

    def call(self, method: str, request: bytes, token: str | None) -> bytes:
        metadata = (("authorization", f"Bearer {token}"),) if token else ()
        try:
            return self.channel.unary_unary(f"/{wire.SERVICE}/{method}")(request, metadata=metadata, timeout=10)
        except self.grpc.RpcError as error:
            reason = ""
            for name, value in error.trailing_metadata() or ():
                if name == "grpc-status-details-bin":
                    reason = wire.decode_status_reason(value)
            raise RpcRefused(error.code().name, reason) from None

    def capabilities(self) -> wire.Capabilities:
        return wire.decode_capabilities(self.call("Capabilities", b"", None))

    def apply(self, token: str | None, order: wire.Order) -> wire.StreamStatus:
        return wire.decode_stream_status(self.call("Apply", wire.encode_apply_request(order), token))

    def get(self, token: str | None, stream_id: str) -> wire.StreamStatus:
        return wire.decode_stream_status(self.call("Get", wire.encode_get_request(stream_id), token))

    def list(self, token: str | None, all_holders: bool = False) -> tuple[wire.StreamStatus, ...]:
        return wire.decode_list_response(self.call("List", wire.encode_list_request(all_holders), token))

    def stop(self, token: str | None, stream_id: str, generation: int) -> wire.StreamStatus:
        return wire.decode_stream_status(self.call("Stop", wire.encode_stop_request(stream_id, generation), token))


# --- the container under test -------------------------------------------------------

class Deployment:
    """One Croccante container, two RTMP sinks on a private network, and the Authorizer."""

    SINKS = ("sink-a", "copacabana")

    def __init__(self, admin_token: str) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="condell-promotion-"))
        (self.tmp / "control-token").write_text("promotion-control-token\n")
        (self.tmp / "condell-admin-token").write_text(admin_token + "\n")
        self.authorizer = AuthorizerServer()
        docker("network", "create", NETWORK)
        for sink in self.SINKS:
            docker("run", "-d", "--name", f"{sink}-{RUN_ID}", "--network-alias", sink, "--network", NETWORK,
                   os.environ["CONDELL_SINK_IMAGE"])
        docker(
            "run", "-d", "--name", CONTAINER, "--network", NETWORK,
            "--add-host", "host.docker.internal:host-gateway",
            "-e", "CROCCANTE_ENVIRONMENT=test",
            "-e", "CONDELL_GRPC_BIND=0.0.0.0:50051",
            "-e", f"CONDELL_AUTHORIZER_URL=host.docker.internal:{self.authorizer.port}",
            "--mount", f"type=bind,src={self.tmp / 'control-token'},dst=/run/secrets/croccante-control-token,readonly",
            "--mount", f"type=bind,src={self.tmp / 'condell-admin-token'},dst=/run/secrets/condell-admin-token,readonly",
            "-p", "127.0.0.1::1935", "-p", "127.0.0.1::50051",
            os.environ["CONDELL_IMAGE"],
        )
        self.rtmp_port = self.host_port(1935)
        self.client = StreamControlClient(f"127.0.0.1:{self.host_port(50051)}")
        self.wait_ready()

    def host_port(self, port: int) -> int:
        return int(docker("port", CONTAINER, f"{port}/tcp").stdout.strip().splitlines()[0].rsplit(":", 1)[1])

    def wait_ready(self, timeout: float = 60.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                self.client.capabilities()
                return
            except RpcRefused:
                time.sleep(1)
        raise AssertionError("StreamControl never answered: " + self.logs()[-2000:])

    def publish(self, stream_id: str, key: str, seconds: int = 60) -> subprocess.Popen:
        url = f"rtmp://127.0.0.1:{self.rtmp_port}/ingest/{stream_id}?key={key}"
        return subprocess.Popen(
            ["ffmpeg", "-loglevel", "error", "-re", "-f", "lavfi", "-i", "testsrc=size=320x180:rate=25",
             "-f", "lavfi", "-i", "sine=frequency=1000", "-t", str(seconds),
             "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-c:a", "aac", "-f", "flv", url],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    def sink_bytes(self, sink: str) -> int:
        out = docker("exec", f"{sink}-{RUN_ID}", "sh", "-c", "cat /rec/*.flv 2>/dev/null | wc -c", check=False)
        return int(out.stdout.strip() or 0)

    def gate(self) -> tuple[int, str]:
        result = docker("exec", CONTAINER, "python3", "/usr/local/bin/condell_gate.py", check=False)
        return result.returncode, result.stdout.strip()

    def logs(self) -> str:
        result = docker("logs", CONTAINER, check=False)
        return result.stdout + result.stderr

    def close(self) -> None:
        docker("rm", "-f", CONTAINER, *(f"{sink}-{RUN_ID}" for sink in self.SINKS), check=False)
        docker("network", "rm", NETWORK, check=False)
        self.authorizer.close()


def wait_for(predicate, timeout: float, interval: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()
