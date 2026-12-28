# croccante — operations

## Production deploy

Production is the blue/green Argo Rollout on Helix Kubernetes, described in
[Kubernetes Rollout](#kubernetes-rollout-croccante51-2). The SSH `docker run`
path and its `/opt/croccante` host files are retired (croccante#52-3): no
workflow job reads a host file or opens an SSH session.

Push to `main`, or dispatch the workflow. The pipeline is:

```
build → push to GHCR → kustomize edit set image (digest) → kubectl apply -k → rollout status
```

`deploy.yml` runs on a `main` push only when a file that ships in the image
changes (`deployment.paths` in `.github/clouseau.json`). A push or a dispatch
with `target=helix` (the default) runs `deploy-kubernetes`. A dispatch with
`target=cumulus-emergency` builds and pushes the image only, for the manual
Cumulus standby; it never touches Helix.

### GitHub configuration

| Setting | Where | Used for |
|---------|-------|----------|
| `KUBECONFIG` | `production` environment secret | The Helix API, LAN-only. |
| `HELIX_TUNNEL_KEY` | `production` environment secret | Forward-only SSH key: `deploy-kubernetes` (on `ubuntu-latest`) tunnels to the LAN-only Helix API (`192.168.0.99:6443`). |
| `HELIX_KNOWN_HOSTS`, `HELIX_TUNNEL_TARGET` | `production` environment variables | Helix's pinned SSH host key and the tunnel's `user@host`. |
| `GITHUB_TOKEN` | the run's own token | Pushes the image to GHCR. There is deliberately **no `GHCR_PAT`**. |

The `production` environment can hold a required reviewer if deploys should
pause for approval. A deploy never replaces the colour on air: promotion is
manual (see Promote).

### Release evidence and rollback

A source merge, a green CI run, a deploy run and an accepted live relay are
four separate facts. Record each separately for every release. Never copy
stream URLs, keys, tokens or credentials into the record.

1. Deployed `main` SHA, and the `Build & push` job result for that exact SHA.
2. Image digest the Rollout runs:
   `kubectl argo rollouts get rollout croccante -n croccante` lists it per
   ReplicaSet.
3. The Rollout is `Healthy` after promotion, and condell `Capabilities` on
   `http://192.168.0.99:31951` lists `DISTRIBUTE`.
4. Redaction: `kubectl logs -n croccante <pod>` contains no stream key or full
   destination URL.
5. Media continuity, which only a real authorized publisher and destination can
   prove: nginx `/stat` incoming bytes and each destination's
   `croccante_relay_slot_state` and outbound progress advancing.

Rollback is `kubectl argo rollouts undo croccante -n croccante` (see Undo). Every
image tag is immutable per commit, so no rebuild is needed.

## Kubernetes Rollout (croccante#51-2)

The Helix production relay is a blue/green Argo Rollout in namespace `croccante`.
Manifests live under `deploy/k8s/`: `base` holds the resources, and the overlays
`helix` (production) and `cumulus-emergency` (cold standby) reuse them.

**Status: the production deploy path (croccante#52).** Pushes deploy here. The
pods start once the owner has stored the control token and the handover token
(owner steps below); until then the token Secrets do not exist and the pods wait
in `ContainerCreating`. Pre- and post-promotion analysis Jobs are not in these
manifests, so promotion is manual.

### Pinned chain contract (v1)

Shared by croccante, copacabana, alana and condell (croccante#52):

| Role | Endpoint | Media in | Media out |
|------|----------|----------|-----------|
| DISTRIBUTE (Croccante) | condell `http://192.168.0.99:31951` (NodePort) | RTMP `192.168.0.99:31935` (NodePort), from Alana in namespace `alana` | RTMP to Copacabana `192.168.0.99:1935` |

condell is plaintext gRPC on the LAN; every call carries a Pompeii PAT checked by
the Authorizer (`CONDELL_AUTHORIZER_URL`, pinned to the image default
`api.pompeii.gaulatti.com:443`). TLS is out of scope for v1. Both NodePorts are
inside 30000–32767 and below the ephemeral range.

### Layout

| Object | Purpose |
|--------|---------|
| `Rollout/croccante` | blueGreen: `activeService` `croccante-ingest`, `previewService` `croccante-preview`, `autoPromotionEnabled: false`, `scaleDownDelaySeconds: 15`. One pod per colour. `CONDELL_GRPC_BIND=0.0.0.0:50051`. |
| `Service/croccante-ingest` | The active colour. NodePort `31935` to `1935` (RTMP), `31951` to `50051` (condell), and `31981` to `9101` (metrics). `externalTrafficPolicy: Local`, so the NetworkPolicy sees the client address. |
| `Service/croccante-preview` | ClusterIP `1935` and `8081`. The preview colour. |
| `NetworkPolicy/croccante-relay` | Ingress: `1935` from namespace `alana` and from `192.168.0.0/16`; `50051` (condell) from `192.168.0.0/16`; `9101` from Helix host and Docker bridges; no ingress to `8081`. Egress: TCP `1935` to `192.168.0.99/32` (Copacabana), DNS to `kube-system`, TCP `443` (AWS Secrets Manager and the Authorizer). |
| `ExternalSecret/croccante-aws` | `k8s/croccante/aws-credentials` into Secret `croccante-aws-credentials`, mounted at `/etc/croccante/secrets/aws`. |
| `ExternalSecret/croccante-control-token` | `k8s/croccante/control-token` into Secret `croccante-control-token`, mounted read-only at `/etc/croccante/secrets/croccante-control-token`, named by `CONTROL_TOKEN_FILE`. Not `/run/secrets`: CRI-O on Helix mounts its own empty `/run/secrets` (Fedora's containers `mounts.conf`), which hides anything mounted there. |
| `ExternalSecret/croccante-handover-token` | `k8s/croccante/handover-token` into Secret `croccante-handover-token`, mounted read-only at `/etc/croccante/secrets/croccante-handover-token`, named by `HANDOVER_TOKEN_FILE`. |
| `ExternalSecret/croccante-metrics-token` | `k8s/croccante/metrics-token` into Secret `croccante-metrics-token`, mounted read-only at `/etc/croccante/secrets/croccante-metrics-token`, named by `METRICS_TOKEN_FILE`. It guards only the port 9101 listener. With no token, that listener answers 401 to everything. |
| `PersistentVolumeClaim/croccante-fillers` | local-path, 5Gi, mounted read-only into both colours. |
| `PersistentVolumeClaim/croccante-as-aired` | local-path, 60Gi, mounted read-write into both colours at `/var/lib/croccante/as-aired`. It is ReadWriteOnce, which binds it to one node, not to one pod; Helix is a single node, so both colours mount it during a promotion. Recordings survive a deploy (croccante#68). |
| Ephemeral claim | `state` (1Gi) per pod. It is removed with the pod. |

Every ExternalSecret reads the `aws-sm` ClusterSecretStore with
`data[].remoteRef.key` (plain strings, not JSON). No secret value is in git. The
token files are `subPath` mounts, so a rotated value reaches the pod only after a
restart: rotate in Secrets Manager, wait for the ExternalSecret refresh (1h, or
annotate it to force a sync), then restart the pods.

The egress policy admits plain RTMP only to Copacabana. Any other destination
must use RTMPS on 443, or the policy has to be widened.

Quota: two colours up use 1 CPU and 2Gi of requests, and 4 PVCs. That is within
`requests.cpu 4`, `requests.memory 8Gi` and 10 PVCs. Each container limit is
2 CPU and 2Gi. `test/test_k8s_rollout_contract.py` checks these numbers and the
chain contract above.

Once a colour is scaled down, its `state` is gone with its pod. `as-aired` is the
shared persistent claim: what a colour recorded stays, and the new colour lists
and serves it (see "Recording a stream on request").

### Before the first deploy (owner steps)

1. Store the plain-string secrets in Secrets Manager (the `aws-sm` store reads
   `k8s/*`; confirm it is Ready): `k8s/croccante/aws-credentials`, and the two
   tokens `k8s/croccante/control-token` and `k8s/croccante/handover-token` (hex,
   32 bytes each, prepared by `croccante-tokens.sh`).
2. Map public 1935 to NodePort `31935` in host nginx `stream.d`.

### Deploy

The `deploy-kubernetes` job in `.github/workflows/deploy.yml` runs on `ubuntu-latest` and
reaches the LAN-only Helix API through an SSH tunnel (`HELIX_TUNNEL_KEY`). It pins the image by digest with `kustomize
edit set image`, applies `deploy/k8s/overlays/helix` with the `production`
KUBECONFIG, and then waits until `kubectl argo rollouts status croccante -n
croccante` reads Healthy (a first deploy) or Paused (a later one, ready to promote). It runs on every `main` push that changes a shipped file and on a
dispatch with `target=helix`. Promotion is never automatic: run `kubectl argo
rollouts promote` yourself. A first deploy has no active colour, so it goes
active at once.

Check the state at any time:

```bash
kubectl argo rollouts get rollout croccante -n croccante
```

### Promote

The preview colour is ready when `get rollout` shows it `Paused` with the new
image. Promotion is manual: `autoPromotionEnabled` is false. Promotion switches
`croccante-ingest` to the new colour, and renderers reconnect to it.

```bash
kubectl argo rollouts promote croccante -n croccante
```

No pre-promotion handover analysis runs yet, so promotion moves the publisher and
carries no session state. Check that the new colour shows the streams you expect
before you promote; condell clients re-apply their orders to the new colour.

The renderer stays connected to the retired colour until that pod is removed,
15 s after promotion; by then the new colour holds every order (Alcántara
renews them ten seconds apart at most). Until the renderer moves, the new colour
sends its standby card, so expect about half a minute of it on each channel.

### Abort

Abort before promotion, or on a failed preview. The preview colour is scaled
down and the active colour keeps relaying.

```bash
kubectl argo rollouts abort croccante -n croccante
```

### Undo

Undo returns to the previous ReplicaSet. The previous colour is kept for
`scaleDownDelaySeconds` (15 s) after promotion. Undo inside that window is a
switch back. Undo after it scales the previous ReplicaSet up again, as a fresh
pod with empty `state`; it mounts the same `as-aired` claim.

```bash
kubectl argo rollouts undo croccante -n croccante
```

### Emergency failover to Cumulus

Cumulus is a cold standby. It is started by hand and DNS is switched by hand. It
is never a second live copy, so never run it while Helix is serving.

1. The owner decides that Helix cannot be restored, and records the decision.
2. Start the standby on Cumulus with `deploy/k8s/overlays/cumulus-emergency`
   at the last healthy image digest (a dispatch with `target=cumulus-emergency`
   builds an image without touching Helix). That is a manual step.
3. Confirm the pods are Ready. Cumulus needs the same three Secrets Manager values.
4. Switch DNS to Cumulus. This is a manual step.
5. When Helix is restored: switch DNS back, then stop the Cumulus standby.

## Blue/green relay (croccante#49-2)

The relay runs as two colours, `croccante-blue` and `croccante-green`, behind a
stream proxy `croccante-front` (`front/`). Renderers publish to the front on
`127.0.0.1:1935`; the front forwards each new publisher connection to the active
colour. Colours publish no host port. Only the front owns 1935.

Layout on the host (`/opt/croccante`):

| Path | Purpose |
|------|---------|
| `bluegreen/<colour>/as-aired` | As-aired records of that colour (own directory). |
| volume `croccante-state-<colour>` | Per-colour state volume, mounted at `/var/lib/croccante/state`. |
| `fillers/` | Shared filler versions, mounted read-only into both colours. |
| `bluegreen/active` | The colour the front points at. Written only by `deploy/bluegreen.sh`. |
| `bluegreen/front/active-upstream.conf` | The front's upstream file, mounted into the front. |

Runtime state under `/run/croccante` is still wiped at container start by
`entrypoint.sh`, so the state volume does not make session state durable across
a restart. A stopped colour is therefore started and re-imported by a manual
cutover or rollback before the front is moved to it.

Commands (`deploy/bluegreen.sh`; run from the repository on the host, with
`BG_STREAM_ID` (the stream the colours carry through the `/v1/programs` adapter),
`AWS_REGION`, `BG_FILLER_VERSION` and `BG_SELECTION_FILE` set; the preflight names
every missing one):

```bash
deploy/bluegreen.sh status               # active colour, each colour, the front
BG_IMAGE=ghcr.io/<owner>/croccante:<sha> deploy/bluegreen.sh deploy   # build idle colour, import, cut over, stop old
deploy/bluegreen.sh cutover green        # manual cutover to a prepared colour
deploy/bluegreen.sh rollback             # manual rollback to the other colour
```

`deploy` runs five logged steps: preflight, start the idle colour (wait for
healthy), import (PUT destinations, GET the prepared filler), cutover, and
record. Cutover validates the front with `nginx -t` before any reload, then the
old colour releases its destination keys, the new colour opens them, and the old
colour is stopped. Two colours never hold the same destination key at once.

### Manual cutover

Use this to move the relay to a colour that is already imported, for example
after an incident on the active one.

1. `deploy/bluegreen.sh status`. Confirm the target is `absent` or stopped and
   the active colour is relaying.
2. `deploy/bluegreen.sh cutover <target>`. It starts and imports the target if it
   is stopped, then runs the same cutover as `deploy`.
3. Confirm `status` shows the target running and healthy, the old colour stopped,
   and the front on the target. Confirm the destination is receiving bytes.

A cutover to the colour already active is a no-op and makes no docker call.

### Manual rollback

Use this when the new colour misbehaves after a deploy. The previous colour is
still a stopped container with its previous image, so rollback needs no rebuild.

1. `deploy/bluegreen.sh status`. Confirm the previous colour exists.
2. `deploy/bluegreen.sh rollback`. It starts the previous colour, imports it,
   moves the front back, releases the current colour's keys and stops it.
3. Confirm `status` and the destination as in a manual cutover.

If the previous colour is absent, rollback fails closed: deploy the previous
image as a normal deploy instead.

### Failure behaviour

| Failure | Result |
|---------|--------|
| Idle colour not healthy | Idle colour removed. Active colour keeps relaying. |
| Import fails at step 3 | Idle colour removed. Active colour keeps relaying (no key released, front not reloaded). |
| `nginx -t` fails on the front | Front file restored. Nothing else changed; active colour keeps relaying. |
| Release on the old colour fails | Front restored to the old colour; it keeps relaying. |
| Start on the new colour fails | Old colour's keys reopened and front restored to it. |

### Renderer contract

Renderers (Palazzo, Alana) must reconnect to `127.0.0.1:1935` on drop, with a
backoff of 1 s or less at first. The cutover moves a publisher by stopping the
old colour's ingest, so the reconnect is what carries the program to the new
colour. A renderer that does not reconnect loses the program until it is
restarted. The measured destination gap is asserted under 5 s by the
integration test (`test/integration/bluegreen_cutover.int.spec.py`), which no
workflow runs.

### Front reload

A front change is a reload, not a restart, and it is validated first. Connections
already open keep their old upstream until they close. The front config is
`front/nginx.conf`; the active colour lives in `active-upstream.conf`. The
hostname of a colour must resolve when `nginx -t` runs, so a colour is always
started before the front points at it.

### Not yet switched

No workflow runs `deploy/bluegreen.sh`. Production moved to the Kubernetes
Rollout (croccante#52-3), which replaces this host procedure; the script and the
sections above remain only as the Docker host procedure.

## Destination secrets and IAM

There is no production destination `.env` file. Store each destination in AWS
Secrets Manager as a JSON object matching one of the supported scheme allowlists:

For RTMP / RTMPS:
```json
{"scheme":"rtmps","host":"ingest.example","port":443,"application":"live","streamKey":"replace-in-secrets-manager"}
```

For SRT:
```json
{"scheme":"srt","host":"ingest.example","port":9000,"streamId":"#!::u=user,r=live/stream","passphrase":"replace-in-secrets-manager"}
```

SRT destinations relay the program with `-c copy` in `mpegts` format. The
`streamId` and `passphrase` fields are optional (passphrase must be 10–64
characters if set). Passphrase and stream ID remain ephemeral process state and
never appear in argv, logs or metrics.

The Croccante runtime principal needs only `secretsmanager:GetSecretValue` for
the approved destination secret ARNs. It does not need list, create, update, or
delete access. Scope the resource list to the program's approved secrets; if a
customer-managed KMS key protects them, add only `kms:Decrypt` for that key.
Prefer a workload/instance role. The deployment's root-readable AWS credential
file is the fallback for a host without workload identity and should contain a
dedicated, equally restricted principal.

Alana must send both `secretId` and the exact immutable `versionId`. Croccante
does not request `AWSCURRENT`, cache a last-known-good configuration, or poll
for changes. Updating a secret creates a new version but cannot mutate a
running relay. Apply rotation only as:

1. explicit Stop;
2. optional stopped reconfiguration validation;
3. Start with a new configuration version and exact secret version IDs.

If Secrets Manager is unavailable before Start, Start fails with a bounded
`secret_unavailable` diagnostic and no destination worker is created. An
already running session does not call Secrets Manager again and continues from
its ephemeral resolved runtime state.

## Lifecycle control API

The API is reachable as `http://croccante:8081` only from containers attached
to the private `broadcast-control` network. Do not publish this port publicly.
Alana supplies the mounted bearer token and the exact configured program ID.

| Method and path | Purpose |
|-----------------|---------|
| `GET /v1/programs/{programId}/session` | Authoritative requested/actual state, session timestamps, publisher presence, mode, destination health, and last command result. |
| `GET /v1/programs/{programId}/on-air` | Read-only on-air state of one adapter program (croccante#39): `onAir`, `safeToReplace`, `mode`. No deploy reads it. The retired SSH deploy gated on `condell_gate.py` (condell `List` with `all_holders`, croccante#50-4); the Kubernetes deploy never replaces the colour on air, because promotion is manual (croccante#52-3). |
| `POST /v1/programs/{programId}/session/start` | Open or idempotently retain the session. |
| `POST /v1/programs/{programId}/session/stop` | End all public destination sessions and return to idle. |
| `PUT /v1/programs/{programId}/destinations/{version}` | While stopped, idempotently resolve and validate an exact destination selection without retaining the resolved URLs. |
| `PUT /v1/programs/{programId}/fillers/{version}` | Idempotently download, checksum, transcode, validate, and atomically prepare an immutable version. |
| `GET /v1/programs/{programId}/fillers/{version}` | Revalidate and report one prepared version after restart or retry. |
| `GET /metrics` | Authenticated private preparation counters and version inventory. |

Both POST routes require `Idempotency-Key` and a positive,
monotonically increasing `X-Command-Sequence`. Reusing a key returns its stored
result without applying the command again. A sequence older than or equal to a
different accepted command returns `409`, so a delayed Start cannot undo a
newer Stop.

Start additionally requires `X-Filler-Version`; the named version must already
be ready for this program. Its JSON body is the exact destination selection:

```json
{
  "version": "destinations-2026-08-25.1",
  "destinations": [
    {"id":"primary","secretId":"broadcast/example/primary","versionId":"00000000-0000-0000-0000-000000000000"}
  ]
}
```

The list is bounded to 1-20 entries. IDs are opaque and unique. Unknown fields,
unsupported schemes, malformed values, duplicate IDs or resolved URLs, and any
unresolved exact version reject the whole Start before public output exists.
The response and command record contain only version, selection hash, count,
and opaque IDs.

Preparation requires an `Idempotency-Key` equal to the payload's bounded
`commandId`:

```json
{
  "commandId": "alana-config-123",
  "source": {
    "id": "asset-456",
    "sha256": "64-lowercase-hex-characters",
    "downloadUrl": "https://signed-download.example/object"
  },
  "profile": {
    "width": 1920, "height": 1080, "fps": 30,
    "videoBitrate": "6000k", "audioRate": 48000,
    "audioChannels": 2, "audioBitrate": "160k",
    "gop": 60, "loopSeconds": 10
  }
}
```

Responses expose only bounded readiness/failure, source identity/checksum,
artifact checksum, and profile. They never echo or persist the signed URL.
Repeating the same version/request is safe; different content for an existing
version returns `409`. Failed work leaves ready and active versions untouched.
The authenticated `/metrics` surface uses only the bounded `outcome` label and
reports preparation counts, ready-version inventory, and whether a session has
a bound version. `croccante_destination_unknown_keys_total{level}` counts
destination request keys Croccante does not know and ignored, with `level`
`request`, `selection` or `destination`, all exposed from 0; the key names are
never labels. Version, program, source, command, URL, and credential values
never become labels.

Example from an authorized container on the private network (read the token
into the request without printing it):

```bash
curl --fail-with-body \
  -H "Authorization: Bearer $(< /run/secrets/croccante-control-token)" \
  -H 'Idempotency-Key: alana-command-123' \
  -H 'X-Command-Sequence: 123' \
  -H 'X-Filler-Version: filler-v7' \
  -H 'Content-Type: application/json' \
  --data '{"version":"destinations-2026-08-25.1","destinations":[{"id":"primary","secretId":"broadcast/example/primary","versionId":"00000000-0000-0000-0000-000000000000"}]}' \
  -X POST \
  http://croccante:8081/v1/programs/example-program/session/start
```

Stopped validation uses the same selection plus a bounded `commandId` matching
the idempotency key. It resolves every exact reference, discards the URLs, and
returns a redacted record. Reusing the key with different content returns 409:

```bash
curl --fail-with-body \
  -H "Authorization: Bearer $(< /run/secrets/croccante-control-token)" \
  -H 'Idempotency-Key: alana-destination-check-124' \
  -H 'Content-Type: application/json' \
  --data '{"commandId":"alana-destination-check-124","version":"destinations-2026-08-25.1","destinations":[{"id":"primary","secretId":"broadcast/example/primary","versionId":"00000000-0000-0000-0000-000000000000"}]}' \
  -X PUT \
  http://croccante:8081/v1/programs/example-program/destinations/destinations-2026-08-25.1
```

Filler continues for a missing publisher until explicit Stop. If Alana or the
control route becomes unavailable, Croccante keeps the last accepted state.
Manual recovery uses the same API with a new idempotency key and sequence; a
container restart is an emergency reset that returns the runtime to stopped.

## Internal handover API

Handover moves one program's non-secret state to a successor and releases the
outgoing instance in a fixed order. These routes are internal: they sit on the
private `broadcast-control` network beside the lifecycle API and are never
routed through the public front.

- `GET /internal/handover` exports the program's binding as a `handover-v1`
  document. A started program carries its bound filler version, its destination
  references (destination id, secret id, secret version id) and the selection
  hash. A stopped program exports no bindings.
- `PUT /internal/handover` validates an incoming document and answers `accepted`
  with the canonical form. It is refused with `409` unless the program is stopped.
  It refuses, with `422`, a document whose filler version or any secret version is
  not known locally, a selection hash that does not match its references, a
  different `programId`, or an unsupported `schemaVersion`. It does not start,
  stop or bind outputs: a Start still goes through the normal command path.
- `POST /internal/programs/{programId}/release` releases outputs first and the
  publisher second. Outputs are released by the Stop transition without waiting
  for the publisher; the publisher binding and the bound filler are then cleared.
  A failed output release stops the sequence before the publisher is touched and
  answers `503`. Successor renderers must not open a destination until this order
  has completed, so two colours never hold the same destination key.

With many programs in one runtime, `GET /internal/handover` names its program with
`?program=<programId>` (it may be omitted while the runtime holds exactly one),
`PUT /internal/handover` names it in the document's `programId`, and release names
it in the path. Each operation touches only that program.

Both routes require the control bearer token in `Authorization` and a second
secret in the `X-Handover-Token` header. That second secret is read from the file
named by `HANDOVER_TOKEN_FILE`. When the variable is unset or empty, the internal
surface refuses every request with `401`.

The wire contract is [contracts/handover-v1.schema.json](../contracts/handover-v1.schema.json).
A handover document contains identifiers only. It never contains a secret value,
a resolved output URL, a stream key or a host.

Renderers that consume the program's output must reconnect after a drop, starting
with a backoff of 1 second or less. That contract belongs to the renderers
themselves; Croccante does not reconnect on their behalf.

Outcomes are counted in `croccante_handover_total` (see Prometheus metrics).

## condell v1 StreamControl (distribute role)

Croccante serves `condell.v1.StreamControl` (`Capabilities`, `Apply`, `Get`,
`List`, `Stop`, and for recordings `ListRecordings` and `ReadRecording`) over gRPC on `CONDELL_GRPC_BIND` (default `127.0.0.1:50051`, not
published by the image; the Kubernetes Rollout sets `0.0.0.0:50051` and publishes
it on NodePort `31951`), as pinned in gaulatti/condell#1. Every call carries
`authorization: Bearer <PAT>` and is authorized through the Authorizer at
`CONDELL_AUTHORIZER_URL` with one `condell:stream:*` permission; decisions are
cached for at most 30 seconds, and an unreachable Authorizer refuses new actions
(`UNAVAILABLE authorizer-unavailable`) while live streams keep flowing.

- **Streams exist only as live orders.** An order expires unless it is re-applied
  before `lease_seconds` (30..3600) runs out; expiry reports `expired`, releases
  the claim and stops the outputs, but a connected publisher with a valid key is
  not cut. Nothing is durable: after a restart `List` is empty and the clients
  re-apply. Leftover runtime directories, and session records an older image
  left under `CROCCANTE_STATE_DIR/programs/`, are removed at start.
- **Holder, fencing and outputs guard** (condell#1 rules 2, 3 and 6). The first
  accepted `Apply` makes the caller's principal the holder; another principal gets
  `FAILED_PRECONDITION stream-claimed` unless it holds `condell:stream:takeover`.
  A lower `generation` is `stale-generation`; the same generation with a different
  order is `generation-conflict`.
- **Targets.** Each output is `url` + `key` or `url` + `keyRef` (Secrets Manager,
  resolved by Croccante with the destination payload contract). One supervisor
  runs per `(streamId, targetId)`. A failing target does not stop the others; its
  `lastError` says why and never contains a key.
- **Capacity.** `maxStreams` is `CROCCANTE_MAX_PROGRAMS` (default 16).

### Recording a stream on request

Contract: croccante#68. The code is `condell_recorder.py`; the engine side is in
`condell_runtime.py`.

**Start and stop.** A Distribute order with the label `recording.id` (value
`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, otherwise the order is `INVALID_ARGUMENT`)
is recorded while the label is on the held stream. Removing or changing the
label, `Stop`, a lapsed lease or a takeover closes the recording. The recorder
reads the stream's bus (`rtmp://127.0.0.1:1935/bus/<streamId>`, the feed every
output copies), so it records the live source or the standby card, whichever the
channel is sending. It is one more reader of the bus: a label change never
starts, stops or reconnects an output or the publisher. A renewal, or a new
generation with the same label, keeps the recording running.

**Status.** While the label is present, `StreamStatus.outputs` has one more
entry, id `recording`. No real output may be named `recording`.

| State | Meaning |
|-------|---------|
| `ACCEPTED` | Armed. The bus has no media yet, or the recorder is finding out what it carries (a few seconds). |
| `LIVE` | Recording. |
| `FAILED` | Not recording. `last_error` is one of `disk_full` (the store is at its bound), `capture_interrupted` (the capture stopped; a new part opens by itself) or `recorder_unavailable` (the recorder could not start, or this service has none). It is tried again after 60 seconds. |
| `EXPIRED` | The order's lease lapsed, like every other output. |

**Parts.** A recording is stored as parts. Each part has its own generated id,
its own directory `as-aired/<streamId>/<partId>/`, a manifest
(`docs/recording-contract.md`) and, once closed, one MPEG-TS file
`artifacts/final.ts`. A new part opens when the label is set or changed, when
another principal takes the stream over, when the bus went away and came back,
once an hour (the next part opens before the previous one closes, so the two
overlap by a moment and nothing is lost), and in the new pod after a deploy. A
part that recorded nothing is removed. The recording starts a few seconds after
the label arrives: the recorder first asks the bus what it carries.

**Listing.** `ListRecordings{stream_id}` returns the caller's parts of that
stream, newest first: `id` (the part's id), `state`, `started_at`, `ended_at`,
`byte_length`, `duration_ms`, `sha256` and `label` (the `recording.id` it was
recorded under). `state` is `recording`, `finalizing`, `complete`, `partial` or
`failed`. `partial` means the capture was interrupted inside the part; such a
part has no final file. A part whose pod died before closing it shows `failed`
after 30 minutes and is removed after 7 days. While a part is open,
`byte_length` and `duration_ms` are what is recorded so far and `sha256` is
empty.

**Download.** `ReadRecording{stream_id, recording_id, offset}` is server
streaming: chunks `{data, offset}` of at most 1 MiB of the part's final file,
from `offset` to its end. It answers `NOT_FOUND` until the part has a final
file, and `INVALID_ARGUMENT` for an offset outside the file. At most two
downloads run at once; a third gets `RESOURCE_EXHAUSTED` and can be retried.
The limit keeps downloads from using the workers that renew the orders on air.

**Who may call.** `ListRecordings` and `ReadRecording` need
`condell:stream:apply`. A caller gets only the parts recorded while its own
principal held the stream. A stream another principal holds, or whose parts are
all another principal's, is `PERMISSION_DENIED`. The principal and the label
are kept in `recording.json` inside the part's directory, never in the
manifest. A recording outlives its stream: it can be listed and read after
`Stop` and after a deploy.

**Storage.** Recordings share the as-aired store and its bounds with the
`/v1/programs` capture: 50 GiB and 7 days across all streams
(`capture_runtime.py`). When a part opens, expired closed parts are removed,
then the oldest closed parts until the store is within its bound. An open part
is never removed, also when another pod has it open. A closed part keeps its
segments beside the final file, so it takes about twice its size (about 4 GB per
recorded hour at 4.6 Mbit/s).

**During a deploy.** Both colours mount the same store. After promotion the
orders reach the new pod, which opens a new part under the same label. The old
pod's lease lapses and it closes its part. Both parts are listed by either pod.
On `SIGTERM` a pod closes its open parts before it exits.

**Isolation.** The engine only tells the recorder what is wanted; the work
happens on the once-a-second capture thread and on closing threads. Every
recorder fault is counted and shown as `FAILED recorder_unavailable`; it is
never raised into `Apply`, `Stop` or the outputs. The capture metrics
(`croccante_as_aired_capture_*`, label `program`) show a stream's open part
while it has one.

## Publishing to a stream

- publish URL: `rtmp://<host>:1935/ingest/<streamId>?key=<PAT>`; in OBS the
  stream key is `<streamId>?key=<PAT>`;
- the key is a personal access token narrowed to `condell:stream:publish`,
  checked through the Authorizer (croccante#50-2). There is no per-program
  publish secret any more;
- while an order is live only its holder's principal (or `takeover`) may
  publish; with no order the first authorized publisher holds the stream while
  connected. A second publisher is refused unless the holder raised the order's
  generation, or it holds `takeover`.

The `live` application is an alias for one release, on the same rules.

### `/v1/programs` adapter (one release)

The `/v1/programs/{programId}/...` routes keep working for Alana: each call binds
the program to principal `legacy-alana` (a service-account PAT) and renews a
120-second lease, so the stream shows in `List` with that holder. A condell order
from another principal for the same id gets `stream-claimed`, and a `/v1/programs`
call for a stream another principal holds gets `409`. Alana publishes with a
`legacy-alana` PAT. The adapter is removed by the condell#1 closer.

### Promotion checks (never run by CI or deploy)

Per the fleet CI/CD standard (leonardo:docs/ci-cd-standard.md), CI runs only
mocked unit tests (`test/test_condell_unit.py`). The Tier 2 proof
(`test/integration/test_condell_tier2_int.py`: ffmpeg into Croccante, one order
with two targets, both sinks receive signal and both report `live`) and the
anti-seizure conformance cases (`test/integration/test_condell_conformance_int.py`)
are kept in the repository and run by hand against a built image:

```bash
CONDELL_IMAGE=ghcr.io/<owner>/croccante:<sha> \
  python3 -m unittest discover -s test/integration -p 'test_condell_*_int.py'
```

## MCP endpoint settings

The MCP endpoint and its sign-in proxy are described in [mcp.md](mcp.md). Three
operator settings govern them: `MCP_PUBLIC_BASE_URL` (public origin, default
`https://croccante.gaulatti.com`), and the Cognito hosted-UI authorize URL,
token URL and app client ID in `MCP_COGNITO_AUTHORIZE_URL`,
`MCP_COGNITO_TOKEN_URL` and `MCP_COGNITO_CLIENT_ID`. Until the Cognito values
are set, sign-in answers `503`. The Pompeii authorization endpoint is set with
`POMPEII_AUTHORIZATION_GRPC_URL`. Metrics appear under `croccante_mcp_*` on the
private `/metrics` scrape.

## Prometheus metrics

`GET /metrics` is available on the isolated, read-only listener at port 9101
through active-colour NodePort 31981. It requires the dedicated
`croccante-metrics-token`; the lifecycle token is rejected there, and the
metrics token is rejected by the control listener on 8081, which keeps its own
`/metrics` route for the control token inside the pod network. The 9101
listener serves `GET /metrics` only: a request without the bearer gets 401,
any other path gets 404, and the write verbs get 401 or 404. TCP 9101 ingress
is limited to the Helix host (`192.168.0.99`) and Docker bridge addresses
(`172.16.0.0/12`). Milano scrapes `http://host.docker.internal:31981/metrics`
with its token at `/run/milano/scrape/croccante`.

An authenticated diagnostic scrape from a container on that network is:

```bash
curl --fail-with-body \
  -H "Authorization: Bearer $(< /run/milano/scrape/croccante)" \
  http://host.docker.internal:31981/metrics
```

Do not publish port 8081 or put the metrics token in a Prometheus label or URL. The
collector omits program IDs, destination URLs, stream keys, credentials,
publisher stream names, and error contents.

| Metric family | Operational use |
|---------------|-----------------|
| `croccante_build_info` | Service and bounded image build identity. |
| `croccante_process_*` | PID 1 CPU, resident memory, and open descriptors. |
| `croccante_session_requested_state` | Explicit started/stopped lifecycle request. |
| `croccante_bus_source` | The one current bus source (`relaying`, `filler`, or `pattern`) per started program; `unknown` only before that feed's first cut. Stopped programs have no sample. |
| `croccante_bus_switches_total` | Completed bus source cuts per program. |
| `croccante_ingest_publisher_*` | Current publisher presence and connect/disconnect totals. |
| `croccante_relay_destinations_*` | Configured, active, stalled, and filler destination totals. |
| `croccante_relay_slot_state` | Bounded per-slot current state; slots above 20 aggregate to `overflow`. |
| `croccante_relay_attempts_total`, `croccante_relay_results_total` | Relay process attempts and bounded transition/failure/interruption results. |
| `croccante_relay_retries_total`, `croccante_relay_backoff_seconds` | Retry pressure and current delay. |
| `croccante_filler_activations_total` | Publisher-gap coverage activations. |
| `croccante_control_request*` | Private lifecycle and scrape request count/result/duration. |
| `croccante_handover_total` | Handover export, import and release outcomes, labelled by operation and bounded outcome. |

The image build injects the Git commit SHA as the build version. Local images
default to `development`. Runtime counters reset with the container, as normal
Prometheus counters do after process restarts.

## Diagnosing

On Helix, run the same commands inside the active pod:
`kubectl exec -n croccante <pod> -- /usr/local/bin/healthcheck.sh`, and
`kubectl logs -f -n croccante <pod>` in place of `docker logs`. The Docker forms
below apply to a local container.

```bash
docker logs -f croccante          # supervisor + publish-callback activity
docker inspect -f '{{.State.Health.Status}}' croccante
docker exec croccante /usr/local/bin/healthcheck.sh    # explains WHY it is unhealthy
```

Supervisor state per destination:

```bash
docker exec croccante sh -c 'for f in /run/croccante/dest-*.state; do echo "$f: $(cat $f)"; done'
```

nginx's own view of connected clients:

```bash
docker exec croccante wget -qO- http://127.0.0.1:8080/stat
```

Logs identify destinations only by their opaque bounded IDs. They do not print
resolved hosts, URLs, secret references, or keys.

| Symptom | Likely cause |
|---------|--------------|
| Stuck showing black on the platform | The publisher is gone and filler is covering it. Check `docker logs` for `publisher gone; filling`. |
| Filler never engages | No publish has happened since the current explicit Start. Filler only covers gaps after live media has appeared in that session. |
| Publisher connected but destinations remain idle | The session is explicitly stopped. Inspect the lifecycle API and have Alana issue Start. |
| API returns `401` | Alana's mounted token does not match Croccante's control-token file. Rotate both sides through the approved secret path. |
| `/metrics` returns `401` | The scraper token is missing or differs from Croccante's control-token file. |
| API returns `409` | The command sequence is stale or reordered. Read state and retry only the intended newer command with a higher sequence. |
| One destination in `backoff`, others fine | Bad or revoked key, or that platform is refusing the connection. Verify the referenced secret version outside Croccante. |
| All destinations `backoff` | Server lost egress, or the publisher is sending something no destination accepts. |
| `nginx reports N publisher(s) but M admitted` | A publish callback is failing, or nginx holds a publisher the control server refused. Check `docker logs` for `publish-auth` and the program's `publisher` marker. |
| Relay retry alerts fire | Inspect `croccante_relay_slot_state`, retry/result totals, and current backoff, then verify the corresponding destination configuration locally. Metrics deliberately omit its URL and key. |
| Relays time out with no data, `nclients` stays 0 | `worker_processes` is not 1. See architecture.md. |
| Healthcheck fine, no bytes at the platform | Publisher connected but the destination silently drops it — verify the key. |

## Verification before shipping a change

```bash
python3 -m coverage run --branch --source=. --omit='test/*' -m unittest discover -s test -p 'test_*.py'
python3 -m coverage report -m   # must show 100% line and branch coverage
./test/smoke.sh
```

More than 50 checks against local RTMP and RTMPS sinks: private authentication,
Prometheus exposition, explicit Start/Stop, idempotency and ordering, fan-out, RTMPS, destination isolation,
filler recovery, restart, control-plane loss, key masking, and health failure
detection. No real platform account is involved.

Manual verification against a real YouTube broadcast is still required before
trusting a change in production — the harness proves the relay mechanics, not
that a given platform accepts the stream.

### Smoke failure signature: publisher visible, destinations waiting

If nginx's `/stat` response shows a publisher with incoming bytes advancing, but the
program's destinations stay `waiting`, check whether the control server admitted
that publisher:

```bash
docker exec croccante sh -c 'ls /run/croccante/programs/*/publisher'
```

No marker means the publish was refused. Check that the publisher uses the
`ingest` (or `live`) application, that the stream name is the stream id, and
that its `key` is a PAT the Authorizer allows `condell:stream:publish` for the
stream's holder. The refusal reason is in the audit line (`[condell] ...`) of the
container log, never with the key. Do not widen the boundary as a workaround.

### Complete filler profile rollout

The exact-profile path is opt-in with `CROCCANTE_EXACT_FILLER_PROFILE=1`; leave it
unset/off for existing sessions. First qualify the effective Alana live profile
and paired consumer contract, then stop the session before changing settings or
selecting a newly prepared contract-2 version. Inspect the private session
capability and the full acknowledged profile, source checksum and artifact
checksum. Invalid profiles return the existing 422 preparation failure; semantic
version conflicts remain 409. Neither failure replaces known-good prepared media.

A contract-2 Start revalidates the local stream; it cannot reuse a legacy profile
as though it carried the missing encoding identity. Pending edits never switch
an active artifact. Reconcile readiness/version after a restart; do not infer
playback from an accepted request. Roll back while stopped by disabling the flag
and reconciling the renderer setting/selected prepared version; retained artifacts
are not deleted. The native owner intent and normal deployment gate still apply.
See the README's complete-profile contract and Alana #29 for the paired source
qualification. No production activation is performed by the source PR.

The exact-profile real-media regression suite decodes every output audio/video
packet with ffmpeg `-xerror -err_detect explode`, in addition to probing stream
metadata. Its damaged-NAL negative control retains readable stream headers while
failing full decode; metadata alone is not playback evidence.
