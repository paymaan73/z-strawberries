# Cluster mode (high availability)

By default z-strawberries is one server that keeps its state in an append-only log on its
own disk. If that machine dies, the service is down until it comes back, and a lost disk
loses the jobs.

Cluster mode runs **three or more nodes** that keep the same state through
[Raft](https://raft.github.io/) (Apache Ratis). It is **multi-Raft**: every project of the
organization is its own Raft group, with its own replicated log, its own memory (job state)
on every node, and its own **leader** (master). The leader of a project runs that project's
workers and accepts its changes; the other nodes are its **followers**: they keep a full
copy and take over when the leader goes away. Every project prefers one node (chosen by its
name), so the leaders are spread over the nodes and every node is the master of some
projects (**multi-master**). When a project's preferred node comes back after a restart,
the project moves back to it with a graceful handover (see Rebalancing below).

```
              Rails / Python / Go / dashboard  (any node)
                 |              |              |
             +---v----+     +---v----+     +---v----+
             |   n1   |     |   n2   |     |   n3   |
             | shop   |     | mobile |     | default|   <- projects this node leads
             | LEADER |     | LEADER |     | LEADER |
             +--------+     +--------+     +--------+
               every node keeps a copy of every project's log and memory,
               one Raft group per project, plus one for the list of projects
```

Groups of one node:

- **default**: the built-in project, whose queues come from the server's code (the group a
  cluster always had, so an existing cluster keeps its jobs).
- **meta**: the list of projects and their queues. Creating, changing or removing a project
  is a change to this group, made on its leader (any node forwards it there). Every node
  watches the list and joins or leaves the project groups.
- **one group per project**: the project's jobs, timelines, side effects and topics.

All groups share one Raft port per node. A project's queues change without a restart: its
leader applies the new queues to the running engine (new queues get workers, changed ones
their new settings, removed ones let their workers end after their job); running jobs go
on. See [Live queue changes](api.md#live-queue-changes).

Unique jobs are decided by the project's leader against the project's replicated jobs:
one enqueue of a key at a time, and the key is saved with the job, so a new leader after a
failover sees it held. An enqueue on a follower is forwarded to the leader, as every
enqueue.

## What you get

- **No lost jobs when one node fails.** A change is acknowledged (for example the `200` of
  `POST /jobs`) only after a majority of nodes has written it to disk. With 3 nodes, any one
  node can fail, disk included.
- **Automatic failover.** When the leader stops answering, the other nodes elect a new
  leader within a few seconds. It waits out the old leader's lease (below), then starts the
  workers, re-enqueues the jobs that were running on the old leader (they get a `Recovered`
  event and run again) and carries on with scheduled jobs, flows and races.
- **A job never runs on two nodes at once.** Raft alone does not promise this: a leader
  cut off from the majority still thinks it leads for a while. So a leader runs jobs only
  while it holds a lease, renewed through the majority every lease / 5:
  - when no renewal has been confirmed for 3/5 of the lease, the leader stops its own
    workers (they are interrupted) and writes nothing more;
  - a new leader waits one whole lease after it is elected before it starts any job.

  A new leader is elected only after the old leader's last confirmed renewal was sent, so
  the old leader has stopped before the new one starts. Both sides measure durations with
  a monotonic clock: their clocks need not agree on the time, only run at about the same
  rate (2/5 of the lease is left for drift and pauses).
- **Planned moves without interruption.** A stop signal, a drain and the rebalancer move a
  project with a **graceful handover**: the project goes quiet on its old leader (only that
  project), its running jobs end (up to `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS`), the old
  leader closes its engine and writes a "lease released" marker to the log, and Raft makes
  the new leader at once. The new leader sees the marker and starts within about a second,
  without the lease wait. It skips the wait only when that is provably safe: the marker is
  in the log and nothing from any other leader came after it; otherwise it waits the lease
  as after a crash.
- **Call any node.** A follower forwards API requests to the leader and returns its answer.
  `/events` (live events) is served by every node from its own copy of the log.
- **A job never runs on two leaders at once** in normal operation: only a node that Raft
  confirms as leader runs workers, and a node that loses the leadership stops its workers
  and can no longer write.

## Configuration

Every node gets the same member list and its own id:

| Variable | Example | Description |
|---|---|---|
| `ZSTRAWBERRIES_CLUSTER` | `n1=10.0.0.1:9090:8080,n2=10.0.0.2:9090:8080,n3=10.0.0.3:9090:8080` | all members as `id=host:raftPort:httpPort` |
| `ZSTRAWBERRIES_NODE_ID` | `n1` | this node's id |
| `ZSTRAWBERRIES_PORT` | `8080` | this node's HTTP port (must match its entry) |
| `ZSTRAWBERRIES_DATA_DIR` | `/data` | the Raft log and snapshots live in `<data dir>/raft` |
| `ZSTRAWBERRIES_LEADER_LEASE_MS` | `5000` | a leader runs jobs only while the majority has confirmed it within 3/5 of this; a new leader waits this long before it runs jobs (unless the old leader released its lease in a graceful handover). Same on every node. Longer is safer against long pauses (GC, a stalled VM), shorter fails over faster |
| `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` | `25` | on a stop signal or a drain, how long the running jobs of a project may take to end before it is handed over; jobs still running then are interrupted and run again on the new leader |
| `ZSTRAWBERRIES_REBALANCE` | `auto` | `auto` moves projects back to their preferred node with a graceful handover once it is up and ready; `off` leaves leaders where they are |

All other settings (API keys, retention, batch size) work as in single-node mode and
should be the same on every node. Without `ZSTRAWBERRIES_CLUSTER` the server runs in
single-node mode, exactly as before.

### Local test cluster

```bash
sbt dashboard/fastLinkJS server/stage
CL="n1=127.0.0.1:9101:8081,n2=127.0.0.1:9102:8082,n3=127.0.0.1:9103:8083"
for i in 1 2 3; do
  ZSTRAWBERRIES_NODE_ID=n$i ZSTRAWBERRIES_CLUSTER=$CL ZSTRAWBERRIES_PORT=808$i \
  ZSTRAWBERRIES_DATA_DIR=./data/n$i server/target/universal/stage/bin/z-strawberries &
done

curl -s localhost:8081/cluster
# {"node":"n1","role":"FOLLOWER","leader":"n3","term":1,"appliedIndex":2,"peers":["n1","n2","n3"],
#  "projectListLeader":"n1",
#  "projects":[{"project":"default","role":"FOLLOWER","leader":"n3",...},
#              {"project":"shop","role":"LEADER","leader":"n1",...}]}
```

Kill the leader (`kill -9`), call `/cluster` on another node, and watch a running job
continue there.

### Docker Compose

```yaml
x-node: &node
  image: ghcr.io/paymaan73/z-strawberries:latest
  environment: &env
    ZSTRAWBERRIES_CLUSTER: n1=n1:9090:8080,n2=n2:9090:8080,n3=n3:9090:8080
    ZSTRAWBERRIES_API_KEYS_FILE: /run/secrets/zs-api-keys
  secrets: [zs-api-keys]

services:
  n1: { <<: *node, environment: { <<: *env, ZSTRAWBERRIES_NODE_ID: n1 }, volumes: ["n1:/data"], ports: ["8081:8080"] }
  n2: { <<: *node, environment: { <<: *env, ZSTRAWBERRIES_NODE_ID: n2 }, volumes: ["n2:/data"], ports: ["8082:8080"] }
  n3: { <<: *node, environment: { <<: *env, ZSTRAWBERRIES_NODE_ID: n3 }, volumes: ["n3:/data"], ports: ["8083:8080"] }

volumes: { n1: {}, n2: {}, n3: {} }
secrets: { zs-api-keys: { file: ./zs-api-keys } }
```

Put a load balancer (or a Kubernetes Service) in front of the HTTP ports; any node can
answer. Give every node its own persistent volume.

## Operations

- **`GET /readyz`** and **`GET /livez`** (public, no API key) are the probes for a load
  balancer or Kubernetes. A node is ready once it knows the leader of the project list, has
  joined every project's group and has caught up with each; it is not ready while it starts,
  catches up, drains or stops. The answer says why:
  `{"node":"n1","version":1,"ready":false,"reason":"draining","draining":true,"stopping":false}`.
  See [deployment.md](deployment.md#health-probes).
- **`GET /cluster`** (needs an API key when keys are on) shows the node's role, the current
  leader, the Raft term and the applied log index, and per project the leader and what this
  node does for it (`engine`: `follower`, `starting`, `running` or `handing over`). Also
  `version` (this build's cluster protocol version), `clusterVersion` (the version every
  node has reached), `ready`, `draining` and `unreadableEntries`. Alert when no node reports
  `LEADER`, when a follower's `appliedIndex` stays far behind the leader's, and when
  `unreadableEntries` is above 0.
- **The cluster view.** The dashboard's Cluster page (in the menu only in a cluster) shows
  every node from `GET /cluster/overview`: ready, draining, versions, the projects it leads,
  its running jobs, CPU and memory, with Drain and Undrain buttons (each asks first), and
  which node leads each project and which it prefers. The node that answers asks the others
  (2 s each); a node that does not answer is shown as not reachable.
- **Busy.** `GET /busy`, the Busy page and `z-strawberries busy` list the running jobs of
  every node: the node that answers asks each other node for its own (`?local=true`). A node
  that does not answer is named and the list is marked partial.
- **Paused queues** (`z-strawberries queue pause NAME`) are written to the project's log,
  so every node knows them: a new leader starts no job of a paused queue either.
- **`/metrics`** is per node; scrape every node. `zstrawberries_raft_unreadable_entries_total`
  counts log changes this node could not read (labelled by project, `meta` for the project
  list); it should stay at 0. Job and queue metrics carry a `node` label; only the node that
  runs a project reports its queue gauges (the others 0), and
  `zstrawberries_project_leader{project,node}` is 1 there. See
  [operations.md](operations.md#saturation-and-scaling-hints).
- **Size.** Use 3 nodes (survives 1 failure) or 5 (survives 2). Even numbers add no safety.
- **Snapshots.** Every 2000 log entries each node writes a snapshot and drops the log before
  it. A node that was down for long receives the leader's snapshot and then the newer log.
- **Drain a node** before maintenance: `z-strawberries node drain n1 --wait` (or
  `POST /cluster/nodes/n1/drain`, from any node). The node hands every project it leads to
  other nodes with a graceful handover and then leads nothing; it keeps voting and keeps its
  copy of every log, so the cluster still survives one more failure. `node undrain n1` lets
  it lead again. A restarted node is never drained.
- **Rolling restarts.** Restart one node at a time and wait until its `GET /readyz` answers
  200 before the next one. A stopping node hands its projects over (each waits only for its
  own running jobs) and stops; see
  [Restarts and rolling updates](deployment.md#restarts-and-rolling-updates).
- **Rebalancing.** When a node comes back, every node that leads one of its preferred
  projects hands it back, one project at a time per node, at most one every 5 s, once the
  node has been ready for 30 s and the project has been led where it is for 30 s. An idle
  project moves at once; a busy one waits for a moment with no running job, and after 2
  minutes goes quiet for up to the shutdown timeout so its jobs can end. A rebalancing never
  interrupts a job: if they do not end, the project stays and tries again later. Turn it
  off with `ZSTRAWBERRIES_REBALANCE=off`.
- **Upgrades and mixed versions.** During a rolling upgrade old and new nodes run side by
  side. A new kind of log entry is written only once every node runs a version that
  understands it: the leader of the project list raises the cluster version (`clusterVersion`
  in `/cluster`) when every node reports that version in `/readyz`. Until then the new
  features wait (from 0.7.0 to 0.8.0: no lease release marker, so a new leader waits the
  lease; no rebalancing; until every node runs 0.10.0, cluster version 3, pausing a queue
  answers 409; until every node knows cluster version 4 (0.11.0), a unique enqueue answers
  409 and the `Stuck` and `Killed` timeline events are written as `Log` lines; until cluster
  version 5 (0.11.0), changing alert rules, channels or incidents answers 409; until every
  node reaches cluster version 6 (0.12.0), creating API keys or SSO users answers 409 and
  audit records wait in memory, see [security.md](security.md#in-a-cluster); until cluster
  version 7 (0.12.0), Raft changes and snapshots are written plain even with encryption at
  rest on, see [encryption.md](encryption.md#cluster); until cluster version 11 (0.15.0),
  failed attempts are not grouped and changes of error group statuses and webhook signing
  secrets answer 409, see [errors.md](errors.md#in-a-cluster); until cluster version 12
  (0.15.0), a
  queue with `external: true` and a grant of the `worker` role answer 409, see
  [workers.md](workers.md#cluster-mode)). A node older than the cluster version refuses to start. A node that
  meets a change it can not read skips only that change, logs a warning and counts it in
  `unreadableEntries`.
- **Changing the member list** (adding or replacing nodes) needs a restart of all nodes with
  the new list today; online membership changes are not supported yet.

- **Pull workers.** The worker routes (`/workers/lease`, `/jobs/{id}/heartbeat`,
  `/complete`, `/fail`, `GET /workers`) are answered by the project's leader; other nodes
  forward them like every job route. Leases live in the leader's memory only: after a
  failover the new leader runs the leased jobs again (they were `Running`) and the old
  leases answer `409 lease_lost` ([workers.md](workers.md#cluster-mode)).

## Limits and guarantees

- **Never twice at once, at least once in all.** A job never runs on two nodes at the same
  time (see the lease above). A job that was running when its leader stopped runs again on
  the new leader, from its last saved step (`ctx.step`). What happened between that step and
  the stop may happen again, exactly as after a crash in single-node mode, so side effects
  outside z-strawberries should be idempotent (use `job_id`).
- **Network partitions.** A leader cut off from the majority stops its workers within 3/5
  of the lease, before a new leader on the majority side may start any job. No change from
  the minority side is ever committed.
- **Throughput.** Every change is a network round trip to a majority plus an fsync on each
  of those nodes, so cluster mode handles fewer enqueues per second than one node (see the
  README's Performance section). It does not add capacity: only the leader runs jobs.
- **Leader memory.** The leader holds the replicated state and the engine's working copy,
  so it needs about twice the memory of a follower.
- **Security.** The Raft port has no authentication or encryption. Only the cluster nodes
  may reach it (private network, firewall or security group). API keys protect the HTTP
  port as in single-node mode; forwarded requests keep their `Authorization` header.
  Named API keys, SSO users and the audit log are replicated in the meta group, so they
  are the same on every node; with SSO, every node needs the same
  `ZSTRAWBERRIES_SESSION_SECRET`. See [security.md](security.md).
- **Handover waits for jobs, not for single steps.** A graceful handover moves a project
  once its running jobs have ended; a job still running after the shutdown timeout (on a
  stop or a drain) is interrupted and runs again on the new leader. A project with a job
  that runs for hours is therefore best drained after `quiet --wait`, or accepts that rerun.
- **Downgrades.** Once every node ran 0.8.0 (cluster version 1), going back to 0.7.0 is not
  supported: 0.7.0 does not know the cluster version and logs an error for each lease release
  marker (it skips them; they change no job).
- **The demo services** under `/fake/...` and the demo H2 database are per node.
