# Deployment, configuration and security

## Configuration

All settings are environment variables. The most used:

| Variable | Default | Description |
|---|---|---|
| `ZSTRAWBERRIES_PORT` | `8080` | HTTP port |
| `ZSTRAWBERRIES_DATA_DIR` | `./data` (`/data` in Docker) | log segments and snapshots |
| `ZSTRAWBERRIES_API_KEYS` | (none: API open) | comma-separated API keys |
| `ZSTRAWBERRIES_API_KEYS_FILE` | (none) | file with one API key per line, e.g. a mounted secret |
| `ZSTRAWBERRIES_PUBLIC_URL` | `http://localhost:<port>` | how browsers reach the server; `https://...` makes cookies `Secure` |
| `ZSTRAWBERRIES_SSO_ISSUER`, `..._CLIENT_ID`, `..._CLIENT_SECRET`, `..._ROLES` | (none: SSO off) | dashboard login with OpenID Connect; see [security.md](security.md) |
| `ZSTRAWBERRIES_SESSION_SECRET` | generated | session cookie key; the same on every cluster node |
| `ZSTRAWBERRIES_ORG`, `ZSTRAWBERRIES_ORG_TITLE` | `default` | the organization, fixed at build or start |
| `ZSTRAWBERRIES_SCRIPTS` | `off` | `on` allows script workers |
| `ZSTRAWBERRIES_KEEP_FINISHED` | `10000` | finished jobs kept (unfinished jobs are always kept) |
| `ZSTRAWBERRIES_RECORD_CALLS` | `on` | record the calls of jobs for replays ([replay.md](replay.md)); `off` to stop |
| `ZSTRAWBERRIES_MAX_BODY_MB` | `256` | the largest request body; a backup to restore must fit (not uploads, below) |
| `ZSTRAWBERRIES_UPLOAD_MAX_MB` | `2048` | the largest file sent with `POST /files` for stream imports ([stream-imports.md](stream-imports.md)) |
| `ZSTRAWBERRIES_UPLOAD_KEEP_DAYS` | `7` | uploaded files are deleted this many days after they were sent |
| `ZSTRAWBERRIES_CLUSTER`, `ZSTRAWBERRIES_NODE_ID` | (none: single node) | cluster members and this node's id |
| `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` | `25` | on a stop signal, how long running jobs may take to end |
| `ZSTRAWBERRIES_ENCRYPTION`, `ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE` | `off` | encryption at rest; see [encryption.md](encryption.md) |
| `ZSTRAWBERRIES_BACKUP_S3_BUCKET` and the S3 credentials | (none: off) | off-site backups; see [backups.md](backups.md) |
| `ZSTRAWBERRIES_OTEL`, `OTEL_EXPORTER_OTLP_ENDPOINT` | `off` | OpenTelemetry traces and metrics; see [tracing.md](tracing.md) |

The full list, including group commit and log level settings, is in
[docs/operations.md](operations.md#configuration).

## Security

- **API keys.** Without keys (and without SSO) the API is open and the server logs a warning
  at startup. In any shared environment, set `ZSTRAWBERRIES_API_KEYS` (comma separated) or
  `ZSTRAWBERRIES_API_KEYS_FILE`. Every request to the API, `/events` and `/metrics` then needs
  `Authorization: Bearer <key>`; missing or wrong keys get `401`. The dashboard asks for the
  key once and keeps it in a `SameSite=Strict` cookie. The dashboard files, `/docs` and
  `/openapi.json` hold no job data and stay public. The server's own keys are admin keys.
- **Roles and named keys.** Give people and programs their own keys with a role (viewer,
  operator, admin) for the organization or one project: `z-strawberries key create ci
  --grants operator:shop`. Keys are shown once, stored hashed, rotated with a grace period
  and revoked at once. See [security.md](security.md).
- **SSO.** Set `ZSTRAWBERRIES_SSO_ISSUER`, `ZSTRAWBERRIES_SSO_CLIENT_ID`, the client secret
  and `ZSTRAWBERRIES_SSO_ROLES` to sign people in to the dashboard with Google, Okta, Azure
  AD, Keycloak or any OpenID Connect provider. Serve it over https with
  `ZSTRAWBERRIES_PUBLIC_URL=https://...`. In a cluster every node needs the same server key
  and `ZSTRAWBERRIES_SESSION_SECRET`.
- **Audit log.** Every change (and every refused one) is recorded with who, role, what,
  target, project, result, address, time and request id, in a hash chain: `z-strawberries
  audit`, `audit verify`, `audit export`.
- **Rotation.** Named keys rotate without a restart. Several server keys can be active at a
  time: add the new key, move the clients over, then remove the old one.
- **Scripts are off by default.** Script workers run code sent over the API, with the
  server's user, files and environment. Turn them on only with API keys, and treat a key as
  a deploy right.
- **TLS.** The server speaks plain HTTP. Terminate TLS in front of it (a reverse proxy or a
  load balancer).
- **Cluster.** The Raft port has no authentication or encryption. Keep it on a private
  network.
- **Encryption at rest.** `ZSTRAWBERRIES_ENCRYPTION=on` encrypts job data in the log,
  snapshots, Raft logs and off-site backups with AES-256-GCM, with rotatable keys from a
  file, the environment or a KMS command. What it covers and what not:
  [encryption.md](encryption.md).
- **Webhooks.** The `webhook` handler POSTs to URLs given in job payloads. Only let trusted
  clients enqueue jobs.

```bash
export ZSTRAWBERRIES_API_KEYS="$(openssl rand -hex 32)"
curl -s localhost:8080/queues -H "Authorization: Bearer $ZSTRAWBERRIES_API_KEYS"
```

Report vulnerabilities privately as described in [SECURITY.md](../SECURITY.md). More in
[docs/operations.md](operations.md#authentication).

## Deployment

### Docker

```bash
sbt server/stage dashboard/fastLinkJS
docker build -t z-strawberries \
  --build-arg ZSTRAWBERRIES_ORG=acme --build-arg ZSTRAWBERRIES_ORG_TITLE="Acme Inc" .
docker run -d --name zs -p 8080:8080 -v zs-data:/data \
  -e ZSTRAWBERRIES_API_KEYS="$(openssl rand -hex 32)" z-strawberries
docker exec zs z-strawberries jobs    # the CLI picks up the server's own key
```

All state lives in `/data`. **Mount a volume or a host directory there**, or jobs are lost
when the container is removed. One server per data directory. The organization is part of
the image (`--build-arg`), or set per container with `-e ZSTRAWBERRIES_ORG=acme`. The image
runs with `-Xmx512m` and listens on 8080. It has only Java; add `node`, `python3` or `ruby`
in your own image if you use script workers.

### Packaged

```bash
sbt server/stage dashboard/fastLinkJS
server/target/universal/stage/bin/z-strawberries -J-Xmx512m
```

### Cluster

For high availability, run three nodes with the same member list
(`id=host:raftPort:httpPort`) and each its own id and volume:

```bash
CL="n1=10.0.0.1:9090:8080,n2=10.0.0.2:9090:8080,n3=10.0.0.3:9090:8080"
ZSTRAWBERRIES_CLUSTER=$CL ZSTRAWBERRIES_NODE_ID=n1 server/target/universal/stage/bin/z-strawberries
```

Every project is its own Raft group. Each node keeps a full copy of every project's log and
memory, and each project elects its own leader, which alone runs its jobs. Leaders are spread
over the nodes, so every node is the master of some projects and a follower of the others.
The list of projects is replicated in its own group, so a project created on any node appears
on all of them. Call any node: it answers, or forwards to the project's leader. `GET /cluster`
shows this node's role and the leader of every project. Docker Compose, failover, rolling
restarts and limits: [docs/cluster.md](cluster.md).

### Kubernetes

The Helm chart in [deploy/helm/z-strawberries](../deploy/helm/z-strawberries/README.md) runs
a single server or a cluster as a StatefulSet with a volume per pod, the probes below, a
preStop drain, a grace period that matches the shutdown timeout, a PodDisruptionBudget, a
non-root read-only container, and optional Ingress, ServiceMonitor, encryption keys, S3
backups and OpenTelemetry:

```bash
helm install jobs deploy/helm/z-strawberries -n jobs --create-namespace \
  --set mode=cluster --set apiKeys.existingSecret=zs-api-keys
```

### Backups

Copy the data directory off-site with the built-in S3 backups (AWS S3, MinIO, Cloudflare R2):
scheduled, on demand from the dashboard, the API or `z-strawberries backups now`, checked
with SHA-256 checksums, and restored with `z-strawberries backups restore`. Setup and
disaster recovery: [backups.md](backups.md).

### Restarts and rolling updates

A stop signal (SIGTERM, or Ctrl-C) does not cut running jobs off. The server goes **quiet**:
no new job, and no new attempt of a failed job, starts in any project, while the running
jobs go on to their end. New jobs are still accepted (they wait) and the API keeps
answering. When no job runs, or after `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` (25 by
default), the server stops. A job still running then is interrupted (its side effects are
kept) and runs again on the next start, from its last saved step.

Give the process more time than that timeout before it is killed:

| Runs under | Setting |
|---|---|
| Docker | `docker stop -t 40 zs` (the default is 10 s) |
| Kubernetes | `terminationGracePeriodSeconds: 40` in the pod spec (the default is 30 s) |
| systemd | `TimeoutStopSec=40` and `KillSignal=SIGTERM` |

To go quiet without stopping, for example to wait for long jobs before an upgrade:

```bash
z-strawberries quiet --wait     # returns when no job runs (exit 1 after --timeout, 300 s)
# ... restart or upgrade the server ...
z-strawberries resume           # only if the same process keeps running
```

Quiet is the dashboard's **Quiet** button on the Overview and `POST /quiet` in the API; a
banner on every page shows it, with **Resume**. A new process always starts working.

**Rolling update of a cluster.** Restart one node at a time. A stop signal makes the node
**hand over** every project it leads instead of going quiet as a whole: each project goes
quiet on its own, waits only for its own running jobs (up to the timeout above), and is then
handed to another node, which starts it at once (the old leader released its lease, so there
is no 5 s wait). Projects with no running job move within about a second, while busy ones
are still finishing. Followers have nothing to hand over and stop at once. No job runs on
two nodes at once, and a job that ended before the stop does not run again.

Before the next node, wait until `GET /readyz` on the restarted one answers 200 (it has
caught up). The projects it prefers then move back to it by themselves, one at a time and
again by graceful handover, so leadership is spread as before when the update is done. In
0.7.0 and older, leaders did not move back after a restart, and a stop paused every project
of the node; restarting in any order is fine now.

To move the projects off a node without stopping it (before maintenance, or to check that
the others can take the load):

```bash
z-strawberries node drain n1 --wait   # returns when n1 leads nothing
z-strawberries node undrain n1        # n1 may lead projects again
```

### Health probes

Two public endpoints (no API key, no job data) tell a load balancer or Kubernetes what a
server can do:

| Path | Answers |
|---|---|
| `GET /livez` | `200 {"live":true}` while the process serves HTTP. Restart the server when it fails. |
| `GET /readyz` | `200` when the server can take API traffic, else `503`, with the reason: `{"node":"n1","version":1,"ready":false,"reason":"catching up in 2 group(s)","draining":false,"stopping":false}`. A single server is ready once its log is replayed (before that it does not listen) and until a stop signal. A cluster node is also not ready while it starts, catches up after a restart, or is drained. |

Quiet mode does not make a server unready: it still accepts jobs and answers the API, so a
single server behind a load balancer stays reachable while it is quiet.

```yaml
# Kubernetes, in the container spec
livenessProbe:
  httpGet: { path: /livez, port: 8080 }
  periodSeconds: 10
  failureThreshold: 6         # a long GC pause is not a reason to restart
readinessProbe:
  httpGet: { path: /readyz, port: 8080 }
  periodSeconds: 2
  failureThreshold: 2
# terminationGracePeriodSeconds: 40 in the pod spec (see the table above)
```

For a cluster as a StatefulSet, use `podManagementPolicy: Parallel` and the default rolling
update. Parallel only changes how pods are first created (all at once: a new cluster has no
ready node until a majority runs, so `OrderedReady` would wait for the first pod forever);
an update still restarts one pod at a time and waits for its readiness, which is exactly the
rolling update above. Add a preStop hook that runs `z-strawberries node drain $POD --wait`
and give the pod twice the shutdown timeout plus some seconds, as the Helm chart does. Any node can answer any request (it forwards to the
project's leader), so a plain Service over all ready pods is enough. With HAProxy or nginx,
check `/readyz` every 2 s and take a node out after 2 failures.

## Performance

One server on an Apple M1 laptop, load generator on the same machine, every job fsynced
before its response:

| | |
|---|---|
| Enqueued | **1,000,000 jobs** in 101 s (about 9,900 per second), 0 failures |
| Latency | p95 13.8 ms, p99 20.4 ms |
| Memory | `-Xmx512m`; 236 MB RSS idle, 428 MB peak |
| CPU | about 2 of 8 cores |
| Restart | full replay of 1,000,000 jobs in 6.9 s |

Throughput is bound by fsync latency, not CPU or memory. See
[docs/operations.md](operations.md#performance-and-tuning) for tuning and `loadtest/`
for the k6 script.

**Cluster mode**, three nodes on the same laptop (so all three share one disk), 200 clients
sending to the leader, every job on a majority of disks before its response:

| | |
|---|---|
| Enqueued | 60,000 jobs at about **3,600 per second** |
| Latency | median 45 ms, p95 65 ms, p99 110 ms |
| Memory | `-Xmx512m` each; RSS 455 MB on the leader, 230-270 MB on the followers |
| Failover | a running job continues on the new leader after `kill -9` of the old one |

A cluster trades throughput for availability: every change waits for a network round trip
and an fsync on a majority. On separate machines with their own disks the numbers are
expected to be better than on one laptop, but measure on your own hardware.
