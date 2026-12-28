# croccante

Minimal nginx-rtmp relay container. Receives one RTMP program stream on port
1935 and, only after an authenticated Start command, relays it without
transcoding to any number of destinations.

```
                                   ┌─► rtmp://…   (supervisor 1 ─ ffmpeg -c copy)
Alana ─► [host:1935] ─► nginx-rtmp ├─► rtmps://…  (supervisor 2 ─ ffmpeg -c copy)
                                   └─► rtmp://…   (supervisor 3 ─ ffmpeg -c copy)
```

Each destination gets its own long-lived supervisor process that retries
forever with backoff, so one dead or rejecting destination never affects the
others, and a network blip resolves itself without restarting anything.

## Configuring destinations

Croccante accepts no destination URLs or stream keys in environment variables.
At authenticated Start, Alana supplies an exact configuration version plus one
to twenty opaque IDs and versioned AWS Secrets Manager references:

```json
{
  "version": "destinations-2026-08-25.1",
  "destinations": [
    {"id": "primary", "secretId": "broadcast/example/primary", "versionId": "00000000-0000-0000-0000-000000000000"}
  ]
}
```

Both the selection and each destination must carry these keys. A key Croccante
does not know, on the selection, on a destination or on the
`PUT /destinations/{version}` body, is ignored rather than refused
(gaulatti/ariston#217): it is never read, so it cannot reach a resolved URL or
the selection hash, and it is counted in
`croccante_destination_unknown_keys_total{level="request|selection|destination"}`.

Each referenced secret is a strict JSON object containing only `scheme`,
`host`, optional `port`, `application`, and `streamKey`. Croccante resolves
every exact version before opening any output and binds the resulting selection
immutably to that session. A secret rotation takes effect only through an
explicit Stop, validation/reload, and new Start.

## Explicit broadcast lifecycle

One Croccante runtime serves up to `CROCCANTE_MAX_PROGRAMS` programs (default 16),
each identified by an opaque program ID. Its control API listens
on port 8081 and must stay on the private `broadcast-control` Docker network.
It requires a bearer token mounted at `CONTROL_TOKEN_FILE`; the token is never
accepted on the command line or returned by the API.

An RTMP publisher may connect while Croccante is stopped, but public
destinations remain disconnected until Alana sends an authenticated Start.
Start and Stop require both an `Idempotency-Key` and a monotonically increasing
`X-Command-Sequence`. Stop ends every public output without restarting the
container. Publisher loss during a started session invokes filler and never
implies Stop.

Before Start, Alana prepares an immutable program-scoped filler version through
the same authenticated private API. Croccante downloads the signed source,
verifies its checksum, transcodes it once to the supplied H.264/AAC live profile,
and stores it on the durable filler volume. Start names the prepared version with
`X-Filler-Version`; unprepared or mismatched versions are refused, and an active
session never switches versions.

The machine contract and example requests are documented in
[docs/operations.md](docs/operations.md#lifecycle-control-api).

The versioned, credential-free contract for as-aired recording manifests and
bounded operator reports, and the always-on capture that writes them for every
session (bounded to 50 GiB and 168 hours, no switch), are documented in
[docs/recording-contract.md](docs/recording-contract.md).

The same private listener exposes authenticated Prometheus metrics at
`GET /metrics`. It reports container process, publisher, relay, retry,
backoff, filler, and control-request behavior using bounded labels only. The
endpoint never emits program names, destination URLs, stream keys, or
credentials. See [docs/operations.md](docs/operations.md#prometheus-metrics).

RTMPS is handled natively by ffmpeg. Resolved URLs are injected at its I/O
boundary from root-only runtime state, so keys never appear in process
arguments. See [docs/architecture.md](docs/architecture.md).

## MCP access for assistants

`POST /mcp` serves three read-only Model Context Protocol tools (destinations,
as-aired capture and health) to an assistant, signed in through Pompeii for
`croccante:destinations:read`. No tool writes, and no tool returns a stream key.
The connection steps, permission table, write rules, metrics and configuration
are in [docs/mcp.md](docs/mcp.md).

## Publisher settings

| Field      | Value                          |
|------------|--------------------------------|
| Service    | Custom                         |
| Server     | `rtmp://<server-ip>:1935/ingest/<programId>` (token required) |
| Stream key | anything (e.g. `stream`)       |

## Running it

Server setup, deployment, and key rotation live in
[docs/operations.md](docs/operations.md).

Locally:

```bash
docker build -t croccante:dev .
docker run --rm -p 1935:1935 \
  -e AWS_REGION=us-east-1 \
  --mount type=bind,src="$PWD/control-token",dst=/run/secrets/croccante-control-token,readonly \
  --mount type=bind,src="$PWD/aws-credentials",dst=/run/secrets/aws-credentials,readonly \
  -e AWS_SHARED_CREDENTIALS_FILE=/run/secrets/aws-credentials \
  croccante:dev
```

## Tests

```bash
python3 -m pip install coverage==7.17.0
python3 -m coverage run --branch --source=. --omit='test/*' -m unittest discover -s test -p 'test_*.py'
python3 -m coverage report -m
./test/smoke.sh
```

The unit suite needs `ffmpeg`/`ffprobe` and Python 3.12 or newer. It runs every
Python module in this repository: real local ffmpeg preparation for image,
silent video and WebM-with-audio fillers; the authenticated lifecycle, filler
and destination routes and the Start/Stop state machine of `control-server.py`
served over real HTTP in-process (supervisors are tiny shell scripts, secrets
come from the explicit non-production file provider, and subprocess, signal,
clock and filesystem faults are injected, so no Docker, nginx-rtmp or ffmpeg
relay is needed); destination parsing, AWS and file secret providers; the
metrics collector's `/proc` sources; and the recording manifest rejection matrix,
artifact verification and bounded redacted reports. The smoke harness brings up
local RTMP and RTMPS sinks, runs the relay, and asserts on actual relayed bytes
plus authenticated lifecycle and metrics behavior. It needs Docker, touches no
real platform account and no real stream key, and also runs in CI on every push.

On macOS with Colima, set `TMPDIR` to an existing directory shared with that
VM (for example a private directory under your home folder); the smoke harness
honors it for its temporary fake-secret bind mounts. macOS `mktemp` without a
template can otherwise select an unshared `/var/folders` path, which Docker
mounts as a directory rather than the expected secret file. The harness removes
its fake-secret files and disposable containers on exit.

## Pull request verification

Local agent review uses the shared `clouseau` skill and `.clouseau-local.json`;
it needs no CI provider keys. Every PR runs the unit suite with **exactly 100%
line and branch coverage** over all application Python (measured by
coverage.py with branch measurement and no exclusion patterns or pragmas, then
validated by Clouseau's complete source inventory), the Clouseau and workflow
security tests, and the real relay smoke harness. After those pass, Clouseau
reviews the change against [.github/clouseau.md](.github/clouseau.md), approves
and arms auto-merge. See [docs/automatic-ci-upgrades.md](docs/automatic-ci-upgrades.md).

Merging and deploying are separate. `deploy.yml` runs on `main` pushes only when
a file that ships in the image changes (see `deployment.paths` in
`.github/clouseau.json`); Clouseau merges use a token that does not start push
workflows, so it dispatches the deployment explicitly in that case. A deploy
updates the Helix blue/green Rollout (croccante#52-3): the new colour waits as the
preview, and promoting it to air is a manual `kubectl argo rollouts promote`.

## File map

```
croccante/
├── Dockerfile           # Alpine + nginx-mod-rtmp + ffmpeg
├── nginx.conf           # RTMP ingest + loopback stat endpoint (static, not templated)
├── destination_store.py # Selection parsing (unknown keys ignored) and exact secret resolution
├── destination_runtime.py # Atomic supervisor ownership for one session
├── destination_url_shim.c # Keeps resolved output URLs out of ffmpeg argv
├── entrypoint.sh        # Initializes stopped state and execs nginx
├── relay-dest.sh        # One supervisor per destination: relay, retry, back off
├── relay-lib.sh         # Shared helpers (atomic writes, pid checks, counters)
├── healthcheck.sh       # Relay-aware container healthcheck
├── control-server.py    # Authenticated, program-scoped Start/Stop/state API
├── relay_metrics.py     # Bounded Prometheus collector for private scraping
├── recording_manifest.py # Versioned recording manifest validation and reports
├── as_aired_capture.py  # As-aired recorder: segments, verification, quota, retention
├── capture_runtime.py   # Always-on capture driven by Start/Stop and the relay state
├── condell_recorder.py  # Recording of a condell stream on request (label recording.id)
├── contracts/           # Closed machine-readable recording contract schemas
├── filler_store.py      # Durable immutable source preparation and validation
├── docs/                # Architecture and operations (destined for the wiki)
├── test/smoke.sh        # End-to-end harness against local sinks
└── .github/workflows/deploy.yml
```

### Opt-in complete filler profile

`CROCCANTE_EXACT_FILLER_PROFILE=1` enables profile contract 2 for this one-program
runtime. It defaults off. With it off, existing requests, encoder arguments,
state and Start behavior retain the legacy contract. Change the setting only
while the session is stopped; it never replaces an active artifact. The session
status advertises `fillerProfileContractVersion: 2` only when enabled.

Contract 2 requires all nine existing profile fields (including an explicit
`loopSeconds`) and these additional fields:

| Field | Contract |
| --- | --- |
| `contractVersion` | Integer `2` |
| `videoMinrate` | Explicit `null` for no minimum, or a positive `k`/`M` bitrate no greater than `videoBitrate` |
| `videoMaxrate`, `videoBufsize` | Positive `k`/`M` values; maximum is not below target bitrate |
| `h264Profile`, `pixelFormat` | `baseline`, `main` or `high` with `yuv420p`; `high444` with `yuv444p` |
| `h264Level` | Explicit supported H.264 level identifier, e.g. integer `40` for level 4.0 |
| `maxBFrames` | Integer 0–16; baseline requires 0 |
| `minKeyint` | Integer 1–`gop` |
| `sceneThreshold` | Integer 0–100 |
| `encoderPreset` | A supported libx264 preset (`ultrafast` through `placebo`) |

Types are strict: omitted fields, stringified numbers, booleans used as integers,
unknown fields and unsupported combinations are rejected. Preparation uses the
explicit libx264 settings with the `zerolatency` tune and supplied overrides.
The acknowledged profile is complete and participates in the immutable request
hash; changing a version's configuration remains a conflict. A valid field set
alone does not promise readiness: encoding must succeed and the observed codec,
dimensions, rate, pixel format, H.264 profile/level, reordering bound and audio
format must agree. Rate-control and GOP fields describe actual encoder options,
not a claim that every frame has an exact instantaneous bitrate.

The producer retains the configured min/max/buffer independently. It does not
silently replace them with `videoBitrate`. Start rechecks the local artifact's
checksum and observable stream properties without fetching its source. Failed
preparation/revalidation retains previously prepared media. A legacy version
remains available and unchanged, but cannot authorize a contract-2 Start; prepare
a new version explicitly. Rollback disables this setting and restores legacy
acceptance without deleting artifacts; coordinate the matching renderer's
setting and selected version while stopped.

This producer cannot establish what Alana is actually rendering. The qualified
consumer in [Alana #29](https://github.com/gaulatti/alana/issues/29) must derive the
actual effective live profile, check capability before preparation and compare
the complete acknowledgement. Do not use README sample values as live authority
or enable this against an unqualified producer/consumer pair. Audio normalization
and loudness policy remain owned by Alana #27.

`test/test_exact_filler_profile.py` executes real image, silent video and WebM
preparation, private authenticated HTTP preparation/Start, version conflict,
wrong-program/no-token rejection and restart revalidation. Destination supervision
in the HTTP fixture is explicitly local; it does not prove a production broadcast.
The native coverage recipe remains unchanged. Shipping paths still require the
existing owner intent and normal deployment gate; this source change does not
authorize a production deployment by itself.
