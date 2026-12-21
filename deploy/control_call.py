"""Run one lifecycle command against a colour's private control API.

Executed inside a croccante container by deploy/bluegreen.sh:

    docker exec -i croccante-<colour> python3 -c "$(cat control_call.py)" \
        ACTION FILLER_VERSION KEY SEQUENCE STREAM_ID < selection.json

STREAM_ID is the stream the colour carries through the one-release
/v1/programs adapter (croccante#50-5).

ACTION is one of:
  import  PUT destinations/{version} (validate and record the selection while
          stopped) and then GET fillers/{version} (the prepared filler must
          already be ready). Any failure exits non-zero.
  start   POST session/start with the selection as the body.
  stop    POST session/stop.

The bearer token is read from the mounted secret and is never printed. Error
output carries only the HTTP status and the reason phrase, never a body.
"""

import json
import sys
import urllib.error
import urllib.parse
import urllib.request

TOKEN_FILE = "/run/secrets/croccante-control-token"
CONTROL = "http://127.0.0.1:8081/v1/programs/"


def call(method, url, headers, body=None):
    request = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        code, reason = error.code, error.reason
        error.close()
        raise SystemExit(f"{method} {url.split('/v1/')[1].split('?')[0]} failed: HTTP {code} {reason}")
    except OSError as error:
        raise SystemExit(f"{method} failed: control API unreachable ({type(error).__name__})")


def main(argv):
    action, version, key, sequence, program = argv[1:6]
    with open(TOKEN_FILE, encoding="utf-8") as handle:
        token = handle.read().strip()
    if not token:
        raise SystemExit("control token is empty")
    base = CONTROL + urllib.parse.quote(program, safe="")
    selection = sys.stdin.buffer.read()
    headers = {"Authorization": "Bearer " + token, "Idempotency-Key": key}

    if action == "import":
        request = json.loads(selection)
        if not isinstance(request, dict):
            raise SystemExit("selection is not a JSON object")
        request["commandId"] = key
        url = f"{base}/destinations/{urllib.parse.quote(version, safe='')}"
        call("PUT", url, {**headers, "Content-Type": "application/json"}, json.dumps(request).encode())
        call("GET", f"{base}/fillers/{urllib.parse.quote(version, safe='')}", {"Authorization": headers["Authorization"]})
        print(f"import ok: destinations and filler {version} accepted")
        return

    if action not in ("start", "stop"):
        raise SystemExit(f"unknown action: {action}")
    headers["X-Command-Sequence"] = sequence
    if action == "start":
        headers["X-Filler-Version"] = version
        headers["Content-Type"] = "application/json"
        body = selection
    else:
        body = None
    call("POST", f"{base}/session/{action}", headers, body)
    print(f"{action} ok: sequence {sequence}")


if __name__ == "__main__":
    main(sys.argv)
