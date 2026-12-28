# croccante — architecture

## Shape

One runtime serves up to `CROCCANTE_MAX_PROGRAMS` programs (default 16). Each
program has an opaque program ID. Publishers use the single `ingest` application
with that ID as the stream name.

```
                                          ┌─► program-a destination 1
Alana ─► nginx-rtmp (app "ingest",  ──────├─► program-a destination 2
         stream = program ID)             └─► program-b destination 1 ...
         │  on_publish / on_publish_done
         ▼  (loopback HTTP to the control server)
   control server: admits (stream, PAT)   ──► programs/<id>/publisher marker
                                               ▲ polled by one supervisor per
                                               │ (program, destination)
```

nginx accepts a publisher only after the control server admits it. nginx does
**not** push anywhere itself. Fan-out is done by one long-lived supervisor per
(program, destination), each running `ffmpeg -c copy` from the local nginx back
out to its destination.

## Programs

- **Creation.** The first authenticated `PUT …/destinations/{version}` or
  `PUT …/fillers/{version}` for an identifier creates that program. A request that
  fails validation creates nothing. Once `CROCCANTE_MAX_PROGRAMS` programs exist,
  a new identifier gets `409`. Known programs keep working.
- **Unknown programs.** Reads and lifecycle commands for a program that was never
  created get `404`. A publish for an unknown program is refused. `GET /v1/programs`
  lists the known programs with their state and whether a deploy may replace the
  container.
- **Isolation.** Each program owns `$STATE_DIR/programs/<programId>/`: requested
  state, publisher marker, destination supervisors, filler pointer, command log
  and metrics. Start, Stop, filler switch, publisher loss and supervisor failure
  touch only that directory. Supervisors are keyed by `(programId, destinationId)`.
  Each program has its own command lock.
- **Publishing.** A publisher connects to `rtmp://<host>:1935/ingest/<streamId>?key=<PAT>`.
  nginx calls `POST /internal/publish-auth` on loopback with `name`, `app` and
  `key`. The control server answers `200` only for the `ingest` or `live`
  application and a PAT the Authorizer (`CONDELL_AUTHORIZER_URL`, Pompeii's
  `Authorize`) allows `condell:stream:publish`, within condell#1 rules 4 and 5
  (one publisher; publish matches holder). Anything else is `403`, and nginx drops
  the publisher. `application live` remains as an alias for one release.
- **Keys.** There is no per-program publish secret (croccante#50-2). Authorizer
  decisions are cached for at most 30 seconds, keyed by token hash and
  permission. No key is logged or returned in a status.
- **Publisher end.** `publish-done` clears a program's marker only when the
  application it names matches the admitted one.
- **As-aired capture.** Each program records under `as-aired/<programId>/`. The
  50 GiB storage bound and 168-hour retention apply across all programs. Over
  quota, the oldest terminal session of any program is deleted first. Running and
  legal-hold sessions are never deleted.
- **Recording on request.** A condell order with the label `recording.id` is
  recorded by `condell_recorder.py`, which reads the stream's bus like an output
  does and writes as-aired sessions ("parts") under `as-aired/<streamId>/`. The
  store is a persistent volume shared by both colours, so recordings survive a
  deploy. `ListRecordings` and `ReadRecording` on `condell.v1.StreamControl`
  list and download them (operations: "Recording a stream on request").

## Why supervisors instead of nginx `push`

`push` is fire-and-forget: nginx retries on its own schedule, gives no
visibility into whether a given destination is actually up, and takes every
destination down together when it reconnects. A supervisor per destination
gives independent failure, independent retry with backoff, and a state file per
destination that the healthcheck can reason about.

## Supervisor states

| State      | Meaning                                                        |
|------------|----------------------------------------------------------------|
| `idle`     | Explicitly stopped. Nothing is being pushed.                    |
| `relaying` | Publisher live; ffmpeg is copying the stream to this destination. |
| `filler`   | Session open but publisher gone; the filler asset is looped out. |
| `pattern`  | Session open with no source and no prepared filler (before the first publisher, or any condell stream): the test pattern is copied out. |
| `backoff`  | The last attempt failed. Waiting before retrying.              |

Backoff doubles from 1s to `RELAY_BACKOFF_MAX` (default 30s). A relay that ran
for 30 seconds or more is treated as a transient drop and reconnects
immediately rather than backing off — only fast, repeated failures are
throttled.

A publisher disconnect is not Stop. After live media has appeared in an active
session, supervisors switch to filler and wait for the publisher to return.

## State directory layout

`/run/croccante` is root-owned. Each program lives under `programs/<programId>/`,
which holds its destination URLs, pid files, supervisor state, publisher marker,
requested state and command journal. Destination URLs are removed on Stop and
never enter the durable filler store or command records. The tree is mode `0700`.

nginx writes nothing to the host. Its `on_publish` and `on_publish_done` callbacks
go to the control server, which alone writes the publisher marker and the publisher
counters. A compromised nginx worker can reach the callbacks, and they refuse any
program token it does not hold. It cannot read or rewrite destinations or lifecycle
files.

`programs/<programId>/metrics` holds the numeric counters the supervisors write.
The control server renders them with the program label.

## Three constraints that are easy to get wrong

**`worker_processes` must be 1.** nginx-rtmp keeps live stream state per worker
and does not share it between them. With multiple workers the publisher lands on
one worker while a relay's playback request lands on another that has never
heard of the stream, and every relay times out having received no data. The
symptom is `naccepted` incrementing while `nclients` stays at 0.

**`-stimeout` does not exist.** It is an RTSP-only option and was removed in
ffmpeg 6; Alpine 3.21 ships ffmpeg 6.1.2, which rejects it outright with
`Unrecognized option 'stimeout'`. The correct option for bounding a stalled
RTMP socket is `-rw_timeout`.

**Teardown belongs to the supervisor, not the callback.** nginx's callbacks do not
signal relay ffmpeg processes. Each supervisor runs a watchdog alongside its own
ffmpeg that kills the child once its program's publisher marker disappears.

## RTMPS and the process-argument boundary

This image used to run stunnel as a sidecar to wrap Facebook's RTMPS ingest,
because nginx-rtmp's `push` speaks only plain RTMP.

Now that ffmpeg does the pushing, that indirection is unnecessary: Alpine's
ffmpeg build supports `rtmps://` natively. Verified as follows.

- `ffmpeg -protocols` lists `rtmps`, `tls` and `https`.
- ffmpeg completes a real TLS session — fetching an `https://` URL succeeds,
  which rules out a build without working TLS.
- The smoke harness includes an RTMPS sink (stunnel in *server* mode fronting an
  RTMP recorder) and asserts that a `rtmps://` destination receives real bytes.
  That test passes.

The resolved URL cannot be placed in ffmpeg's argv: `/proc/<pid>/cmdline` would
then expose the stream key. Each supervisor instead launches ffmpeg with a
fixed loopback placeholder and supplies the real URL in private process state.
`croccante-destination-shim.so` intercepts libavformat's `avio_open2` boundary
and substitutes that value only when the outbound protocol is opened. This
preserves ffmpeg's native RTMP/RTMPS behavior, retry exit codes, and independent
supervision while keeping complete destinations out of process arguments.

The shim accepts only Croccante's fixed placeholder. It does not alter input
URLs or arbitrary ffmpeg I/O. The dedicated container runs these processes as
root because the root-only runtime files and process environment are the active
session's secret boundary. Stop terminates the process and removes the files.

## Healthcheck

`healthcheck.sh` reports unhealthy when:

- nginx is not accepting on 1935;
- the lifecycle control process has died;
- any supervisor process of any program has died;
- **nginx reports more connected publishers than the control server has admitted**
  — the signature of a broken publish callback, which is otherwise invisible;
- a stopped destination is not idle or still owns an ffmpeg process;
- a started destination remains `idle`/`waiting` after live media has appeared;
- a supervisor claims to be `relaying` but has no live ffmpeg.

`idle` while stopped, `waiting` before the first publisher, and `backoff`
against a rejecting destination are healthy. The cross-check against nginx's
own `rtmp_stat` (loopback only, port 8080) is what makes this more than a port
probe.

## Timing

| Event                                   | Detection time                |
|-----------------------------------------|-------------------------------|
| Clean publisher disconnect              | ~1s (watchdog poll)           |
| Abrupt publisher loss (cable pulled)    | up to ~10s (`drop_idle_publisher`) |
| Failed relay attempt → retry            | 1s, doubling to 30s           |

## Filler, and the broadcast session

The container runs on the server, not on the machine running OBS. When the
publisher's uplink drops — a captive portal being the painful case — the
publisher leg dies, the relay hits EOF, and without intervention the outbound
leg dies with it and the platform ends the broadcast.

Filler covers that gap. While a session is open but no publisher is connected,
every destination is fed a pre-encoded asset instead of the live input.

**Each version is encoded once**, before Start, by `filler_store.py`, at the
profile supplied by Alana for that program. It is then looped to every destination with
`-c copy`. No encoder runs per destination, so destination count does not cost
CPU, and a destination sees identical codec, resolution, framerate and audio
layout across live → filler → live. A mid-stream parameter change is one of the
things platforms drop a stream for.

Prepared versions live below `/var/lib/croccante/fillers/<program-hash>/<version>`
on a durable host-mounted volume. Each directory contains only the H.264/AAC FLV
and a redacted manifest with source/checksum/profile/artifact facts; signed URLs
and credentials are never persisted. Still images gain silent audio. Video and
WebM audio is retained when present; silent video gains silence. A temporary
directory is checksum-verified, transcoded, probed, and atomically renamed only
after the complete profile matches, so failure cannot damage a ready version.

Start binds the selected version into immutable session state. Supervisors
resolve that exact file whenever publisher loss selects filler. New versions may
be prepared while live, but are eligible only for a later session. Cleanup keeps
the newest versions and always excludes the active reference. Restart returns
lifecycle state to stopped and revalidates durable manifests and artifact
checksums, so a prepared version remains usable without Alana, object storage,
or network access.

### The session boundary

The authenticated control service is the only session authority. A publisher
connection is an observation, never an implicit Start or Stop.

- `stopped`: supervisors are `idle` and public destinations are disconnected,
  even when an RTMP publisher is connected to nginx.
- `started` before media: supervisors are `waiting`; filler does not start a
  public stream before the first live frame.
- `started` after media: publisher loss selects filler indefinitely. No timeout,
  control-plane outage, or missing packet infers Stop.
- explicit Stop removes the active session marker. Each supervisor kills its
  child publisher and returns to idle within its one-second watch interval.
- the next Start creates a fresh UUID session without restarting the container.

The controller first parses and resolves the entire bounded selection. Only
after all references and resolved URLs validate does it create every supervisor;
any startup failure rolls the set back. It then records the session marker,
filler version, configuration version/hash/count, and opaque IDs. References,
URLs, and keys never enter command records. The resolved selection is immutable
until explicit Stop. The controller serializes commands and rejects a sequence
number that is not newer than the last accepted command, preventing late
delivery from reopening a session after a newer Stop.

## Test pattern

Croccante is active even when there is no source (owner, 2026-12-24). `pattern_gen.py` keeps one slate per
held channel plus a generic one: SMPTE bars, the channel's ident, a reference ring whose gradient arc turns (so a
frozen picture is obvious), the format in its centre and a running clock, 1920x1080 at 30 fps, H.264 and AAC with
1 kHz tone at -20 dBFS unless the channel turns it off. Each publishes to the loopback-only nginx application
`pattern` (a channel as `ch-<stream id>`, the generic one as `main`). A destination with no source copies its
channel's slate with `-c copy` once `$STATE_DIR/slates/<stream id>.ready` exists, else the generic one, so a
channel's encode costs the same whatever its number of destinations.

A slate is encoded only while something plays it: Croccante is a fan-out, and with a healthy source it encodes
nothing. A consumer connects to the slate's stream and waits (nginx-rtmp holds a player on a stream that has no
publisher); `pattern_gen.py` reads nginx's `/stat` twice a second, starts the encoder for a stream that has a
player, and stops it once the stream has had none for 10 s. The slate reaches a destination about a second
later than when every slate was always encoded, which cost 3.6 cores for two channels. If `/stat` cannot be
read, every slate is encoded. The healthcheck's nginx publisher count
leaves the `pattern` application out: its publisher is never admitted.

A channel's slate comes from its condell order's labels (opaque to condell v1); `slate.py` is the contract:
`slate.title` (default: the stream id), `slate.subtitle` (default `MASTER CONTROL`), `slate.location`,
`slate.timezone` (IANA, default `America/New_York`) and `slate.tone` (`on`/`off`, default on). Alcántara sets
them from the program's settings. control-server writes them to `$STATE_DIR/slates/slates.json` every second.

## LiveKit program monitor

The Alcántara control panel shows the real program on air over WebRTC. `livekit_monitor.py` feeds every condell
stream Croccante holds (a live order or `/v1/programs` claim, which control-server writes to
`$STATE_DIR/monitor/held.json` on its one-second sweep), plus any stream in the optional extra
`CROCCANTE_MONITOR_STREAMS`, into LiveKit room `program-<streamId>` (the pinned contract the Alcántara backend
mints subscribe-only tokens for), through one LiveKit RTMP Ingress per stream (`croccante-monitor-<streamId>`,
found or created with the Ingress API and the key pair in `LIVEKIT_KEY_SECRET_ID`). Its ffmpeg copies Alana's
stream while nginx has an admitted publisher for it, and the test pattern otherwise, switching within a second.
A stream that appears starts its feed within two seconds; one that is stopped or expires stops its ffmpeg and
releases its Ingress (kept unfed and reused by name when the stream returns, so a blue/green colour whose lease
lapses never deletes the key the other colour feeds). The monitor never changes an order or a destination, and the
Ingress stream key reaches ffmpeg only through the destination shim's environment. State per stream: `$STATE_DIR/monitor/<streamId>.state` (`pattern`, `relaying`,
`backoff`). The Ingress listens on Helix's LAN address only (`192.168.0.99:1936`, Alcántara's
`infra/helix/compose.livekit.yml`).

## Private control boundary

`control-server.py` listens on the internal `broadcast-control` Docker network.
The production workflow does not publish port 8081 to the host or internet.
Every program route names its program in the path and uses a bearer token read
from a mounted secret file. An unknown program gets `404`, and only an authenticated
first PUT creates one, up to the maximum. `GET /v1/programs` lists them.
`/internal/publish-auth` and `/internal/publish-done` are the nginx callbacks. They
accept loopback clients only and take no bearer token, because nginx sends none. Responses expose lifecycle, publisher,
supervisor, and per-destination mode/health state, but never destination URLs,
stream keys, or credentials. Croccante authenticates only Alana machine calls;
operator identity and Pompeii authorization remain upstream concerns.

## Private metrics boundary

The control process also serves `GET /metrics` on the same internal port 8081
and requires the same mounted bearer token. This deliberately introduces no
second listener, published port, or credential. The central Prometheus runtime
must join the private `broadcast-control` network and mount the matching token;
the endpoint must not be exposed through the edge proxy.

The collector reads runtime state rather than destination configuration. It
exports container PID 1 CPU, resident memory, and file descriptors; build
identity; requested session and publisher lifecycle; aggregate destination
counts; relay attempts, outcomes, retries and backoff; filler activation; and
control-request counts and duration. Supervisors write only numeric counter files
under their own program's `metrics` directory.

Metric labels are a closed set. The `program` label carries the opaque program
identifier, and there are at most `CROCCANTE_MAX_PROGRAMS` of them. Destination slots 1 through 20 are identified
only by number, and any larger configured set is aggregated as `overflow`.
States, results, routes, methods, publisher events, service, and build version
are likewise bounded. Publisher stream names, destination names,
URLs, stream keys, credentials, and error contents are never labels or sample
values. This keeps series cardinality predictable and the scrape safe to use
for fleet alerting.

### Measured behaviour

Filler is a separate ffmpeg invocation from the live relay, so each transition
costs one RTMP reconnect at each destination. Whether that mattered was settled
by measurement rather than argument, against a real YouTube broadcast:

| Transition        | Outbound gap |
|-------------------|--------------|
| live → filler     | 0.18s        |
| filler → live     | 2.40s        |

A single continuous YouTube broadcast survived both transitions and a
five-minute publisher gap, still reporting one uninterrupted stream afterwards.

The alternative — one persistent ffmpeg per destination fed through a FIFO, so
the outbound connection never closes at all — would eliminate the reconnect
entirely but re-architects the fan-out path from pull to push. The measurements
above say it is not needed. Revisit only if a destination is found that does not
tolerate a sub-three-second reconnect.

`test/smoke.sh` measures this gap on every run and fails above five seconds, so
a regression that lengthens a transition is caught rather than discovered live.
