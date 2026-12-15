# Deployment, configuration and security

## Configuration

All settings are environment variables. The most used:

| Variable | Default | Description |
|---|---|---|
| `ZSTRAWBERRIES_PORT` | `8080` | HTTP port |
| `ZSTRAWBERRIES_DATA_DIR` | `./data` (`/data` in Docker) | log segments and snapshots |
| `ZSTRAWBERRIES_API_KEYS` | (none: API open) | comma-separated API keys |
| `ZSTRAWBERRIES_API_KEYS_FILE` | (none) | file with one API key per line, e.g. a mounted secret |
| `ZSTRAWBERRIES_ORG`, `ZSTRAWBERRIES_ORG_TITLE` | `default` | the organization, fixed at build or start |
| `ZSTRAWBERRIES_SCRIPTS` | `off` | `on` allows script workers |
| `ZSTRAWBERRIES_KEEP_FINISHED` | `10000` | finished jobs kept (unfinished jobs are always kept) |
| `ZSTRAWBERRIES_MAX_BODY_MB` | `256` | the largest request body; a backup to restore must fit |
| `ZSTRAWBERRIES_CLUSTER`, `ZSTRAWBERRIES_NODE_ID` | (none: single node) | cluster members and this node's id |

The full list, including group commit and log level settings, is in
[docs/operations.md](operations.md#configuration).

## Security

- **API keys.** Without keys the API is open and the server logs a warning at startup. In any
  shared environment, set `ZSTRAWBERRIES_API_KEYS` (comma separated) or
  `ZSTRAWBERRIES_API_KEYS_FILE`. Every request to the API, `/events` and `/metrics` then needs
  `Authorization: Bearer <key>`; missing or wrong keys get `401`. The dashboard asks for the
  key once and keeps it in a `SameSite=Strict` cookie. The dashboard files, `/docs` and
  `/openapi.json` hold no job data and stay public. Keys give full access.
- **Rotation.** Several keys can be active at a time: add the new key, move the clients
  over, then remove the old one.
- **Scripts are off by default.** Script workers run code sent over the API, with the
  server's user, files and environment. Turn them on only with API keys, and treat a key as
  a deploy right.
- **TLS.** The server speaks plain HTTP. Terminate TLS in front of it (a reverse proxy or a
  load balancer).
- **Cluster.** The Raft port has no authentication or encryption. Keep it on a private
  network.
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
