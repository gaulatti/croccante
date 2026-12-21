# croccante — operations

## First-time server setup

Fedora 42 with Docker. The existing nginx edge proxy handles external TLS;
croccante only needs 1935, bound to loopback.

```bash
# 1. Deployment directory
sudo mkdir -p /opt/croccante
sudo chown $USER /opt/croccante
mkdir -p /opt/croccante/fillers /opt/croccante/as-aired

# 2. Independent machine credential used only by Alana. Transfer it through
# the approved secret channel; do not paste it into shell history.
install -m 600 /secure/input/croccante-control-token /opt/croccante/control-token

# 3. If this host has no workload role, install the dedicated Croccante AWS
# credential. Its IAM principal must have only the policy described below.
install -m 600 /secure/input/croccante-aws-credentials /opt/croccante/aws-credentials

# 4. A personal access token narrowed to condell:stream:admin, minted in Pompeii
# for the deploy gate (croccante#50-4). It lists every stream; it cannot apply,
# stop or publish.
install -m 600 /secure/input/croccante-condell-admin-token /opt/croccante/condell-admin-token
```

No manual `docker login` is needed on the server. The deploy workflow logs in
with its own short-lived token and logs out again when the step ends.

### GitHub secrets

| Secret                   | Description                                 |
|--------------------------|---------------------------------------------|
| `SERVER_HOST`            | Server IP or hostname                       |
| `SERVER_USER`            | SSH user                                    |
| `SERVER_SSH_KEY`         | Private SSH key (no passphrase)             |

The deploy job reads one required repository **variable**, `AWS_REGION`, and
one optional variable, `CONDELL_AUTHORIZER_URL` (the condell Authorizer, Pompeii's
`Authorize`; empty means the image default). No program identifier is involved:
Croccante keeps no list of programs (croccante#50).

Before it touches anything, the deploy's preflight checks the host files and
prints the name of **every** missing one, not only the first:

| Host file | Used for |
|---|---|
| `/opt/croccante/control-token` | the private control API (the `/v1/programs` adapter) |
| `/opt/croccante/aws-credentials` | `keyRef` targets and legacy destinations (Secrets Manager) |
| `/opt/croccante/condell-admin-token` | the on-air gate: a PAT with `condell:stream:admin` |

All three secrets, `AWS_REGION` and the three host files must exist before the
first deploy.
A run that reports `missing server host` stopped before any host operation:
the configuration is absent, nothing on the server changed.

There is deliberately **no `GHCR_PAT`**. The deploy authenticates to GHCR using
the workflow run's own `GITHUB_TOKEN`, so no long-lived registry credential is
ever written to the server.

### Production environment gate

The deploy job declares `environment: production`. Configure that environment in
the repository settings with a required reviewer if you want deploys to pause
for approval. Deploying interrupts a live broadcast for the duration of the
container swap.

## Deploying

Push to `main`, or run the workflow manually. The pipeline is:

```
smoke test → build → push to GHCR → SSH → pull → swap → verify healthy
```

The image is pulled **before** the running container is stopped, so the download
does not count against the interruption. The only downtime is the
stop/rm/run swap, which the workflow measures and reports as a GitHub notice:

```
Stream interruption window: NNN ms
```

The deploy fails if the new container does not reach `healthy`.

> **Open item:** the interruption window has not yet been measured against the
> real server, because croccante has never been deployed. Record the figure from
> the first real deploy here.

### Release evidence and rollback

A source merge, a green CI run, a deploy run and an accepted live relay are
four separate facts. Record each separately for every release.

Evidence to retain per release (never copy stream URLs, keys, tokens or
credentials into it):

1. Deployed `main` SHA, and the `Build & push` job result for that exact SHA.
2. Immutable image digest. `RepoDigests` exists on image objects, not on the
   container, so inspect the image the container runs:
   `docker inspect -f '{{.Image}}' croccante` prints the running image ID, and
   `docker image inspect --format '{{.Id}} {{index .RepoDigests 0}}' ghcr.io/<owner>/croccante:<SHA>`
   prints the same ID with the registry digest. Confirm the two IDs match.
3. The `Stream interruption window` notice from the run.
4. `docker inspect -f '{{.State.Health.Status}}' croccante` is `healthy`, again
   after `docker restart croccante`.
5. Redaction: `docker logs croccante` and `docker inspect --format
   '{{json .Config.Cmd}} {{json .Config.Env}}' croccante` contain no stream key
   or full destination URL. Env values for `AWS_SHARED_CREDENTIALS_FILE` and
   other file paths are expected; credential contents are not.
6. Media continuity, which only a real authorized publisher and destination can
   prove: nginx `/stat` incoming bytes and each destination's
   `croccante_relay_slot_state` and outbound progress advancing through the
   publisher callback. The smoke harness proves the mechanics, not this.

Before a deploy, note the previous image so it can be restored:
`docker inspect --format '{{.Config.Image}}' croccante` (tags are commit SHAs).

Rollback restores that previous SHA without rebuilding anything. Every image
tag is immutable per commit, so on the host:

```bash
docker pull ghcr.io/<owner>/croccante:<previous-sha>
docker stop croccante && docker rm croccante
# re-run the exact `docker run` from .github/workflows/deploy.yml with the
# previous image reference, then wait for the container to report healthy
```

Expect an interruption comparable to a normal deploy (the stop/rm/run swap);
measure and record it. Rolling back is an operator action on the host and is
not automated by the workflow.

Source evidence cannot stand in for the host evidence above: items 2 to 6 need
a deploy to have actually run against the production host.

## Kubernetes Rollout (croccante#51-2)

The Helix production relay is a blue/green Argo Rollout in namespace `croccante`.
Manifests live under `deploy/k8s/`: `base` holds the resources, and the overlays
`helix` (production) and `cumulus-emergency` (cold standby) reuse them.

**Status: manual-only.** The relay refuses to start without a control token
(`entrypoint.sh:16-20`). The control-token and handover-token mounts, the
pre- and post-promotion analysis Jobs and their export orchestration are not in
these manifests. They wait for the class 3 owner ruling. Until that ruling is
implemented, pods exit at start and the Kubernetes target is not green. Keep the
SSH deploy as the default until the first Kubernetes deploy is green.

### Layout

| Object | Purpose |
|--------|---------|
| `Rollout/croccante` | blueGreen: `activeService` `croccante-ingest`, `previewService` `croccante-preview`, `autoPromotionEnabled: false`, `scaleDownDelaySeconds: 120`. One pod per colour. |
| `Service/croccante-ingest` | NodePort `31935` to `1935`. The active colour. Host nginx `stream.d` maps public 1935 to it (owner step). |
| `Service/croccante-preview` | ClusterIP `1935` and `8081`. The preview colour. |
| `NetworkPolicy/croccante-relay` | Ingress `1935` from `192.168.0.0/16` only; no ingress to `8081`; any egress. |
| `ExternalSecret/croccante-aws` | From the `aws-sm` ClusterSecretStore, `k8s/croccante/aws-credentials`, into Secret `croccante-aws-credentials`. |
| `PersistentVolumeClaim/croccante-fillers` | local-path, 5Gi, mounted read-only into both colours. |
| Ephemeral claims | `state` (1Gi) and `as-aired` (10Gi) per pod. They are removed with the pod. |

Quota: two colours up use 1 CPU and 2Gi of requests, and 5 PVCs. That is within
`requests.cpu 4`, `requests.memory 8Gi` and 10 PVCs. Each container limit is
2 CPU and 2Gi. `test/test_k8s_rollout_contract.py` checks these numbers.

Once a colour is scaled down, its `state` and `as-aired` are gone with its pod.
Session state moves between colours only through the handover export, which is
blocked on the class 3 ruling. Copy as-aired off the pod before retiring it if
it must persist. That copy-off is an owner decision.

### Before the first deploy (owner steps)

1. Store the AWS credentials file as the plain string at
   `k8s/croccante/aws-credentials` in Secrets Manager. The `aws-sm` store reads
   `k8s/*`. Confirm the store is Ready.
2. Confirm the renderer address range. The NetworkPolicy assumes `192.168.0.0/16`.
3. Map public 1935 to NodePort `31935` in host nginx `stream.d`.

### Deploy

The `deploy-kubernetes` job in `.github/workflows/deploy.yml` runs on the `helix-deploy`
runner (the Helix API is LAN-only). It pins the image by digest with `kustomize
edit set image`, applies `deploy/k8s/overlays/helix` with the `production`
KUBECONFIG, and then waits for `kubectl argo rollouts status croccante -n
croccante`. It runs only when a manual `workflow_dispatch` sets input
`target=kubernetes`. The default `target=ssh` keeps the SSH path, and push and
`workflow_run` deploys always take it. The SSH path stays selectable until the
first Kubernetes deploy is green. The Kubernetes target is not green until the
class 3 ruling is implemented, because the pods exit at start without the control
token. Promotion is never automatic: run `kubectl argo rollouts promote` yourself.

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

Until the class 3 handover is implemented, promotion moves the publisher and
carries no session state. Check that the new colour shows the programs you
expect before you promote.

### Abort

Abort before promotion, or on a failed preview. The preview colour is scaled
down and the active colour keeps relaying.

```bash
kubectl argo rollouts abort croccante -n croccante
```

### Undo

Undo returns to the previous ReplicaSet. The previous colour is kept for
`scaleDownDelaySeconds` (120 s) after promotion. Undo inside that window is a
switch back. Undo after it scales the previous ReplicaSet up again, as a fresh
pod with empty `state` and `as-aired`.

```bash
kubectl argo rollouts undo croccante -n croccante
```

### Emergency failover to Cumulus

Cumulus is a cold standby. It is started by hand and DNS is switched by hand. It
is never a second live copy, so never run it while Helix is serving.

1. The owner decides that Helix cannot be restored, and records the decision.
2. Start the standby on Cumulus with `deploy/k8s/overlays/cumulus-emergency`
   at the last healthy image digest. That is a manual step.
3. Confirm the pods are Ready. They also need the class 3 ruling in place.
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

`.github/workflows/deploy.yml` still runs the single-container swap
(`croccante` on `127.0.0.1:1935`). Switching it to `deploy/bluegreen.sh` (deploy
only after green CI, drop the on-air wait) is a workflow change that this
runbook does not perform. Until then the sections above describe the procedure
the switched workflow will run, and a host migration (stop the single `croccante`
container, start the front, and deploy the first colour) is a manual step.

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
| `GET /v1/programs/{programId}/on-air` | Read-only on-air state of one adapter program (croccante#39): `onAir`, `safeToReplace`, `mode`. The deploy no longer reads it: its gate is `condell_gate.py`, which calls condell `List` with `all_holders` and defers while any stream is `live`, `standby` or `failed` (croccante#50-4). |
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
`List`, `Stop`) over gRPC on `CONDELL_GRPC_BIND` (default `127.0.0.1:50051`, not
published by the image), as pinned in gaulatti/condell#1. Every call carries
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

`GET /metrics` is served by the existing private listener on port 8081 and uses
the same bearer token as the lifecycle API. There is no additional Croccante
secret or public port. The central `gaulatti/prometheus` deployment is the only
downstream dependency: it must share the private `broadcast-control` network,
mount the matching token, and scrape `http://croccante:8081/metrics`.

An authenticated diagnostic scrape from a container on that network is:

```bash
curl --fail-with-body \
  -H "Authorization: Bearer $(< /run/secrets/croccante-control-token)" \
  http://croccante:8081/metrics
```

Do not publish port 8081 or put the token in a Prometheus label or URL. The
collector omits program IDs, destination URLs, stream keys, credentials,
publisher stream names, and error contents.

| Metric family | Operational use |
|---------------|-----------------|
| `croccante_build_info` | Service and bounded image build identity. |
| `croccante_process_*` | PID 1 CPU, resident memory, and open descriptors. |
| `croccante_session_requested_state` | Explicit started/stopped lifecycle request. |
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
