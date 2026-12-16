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
projects (**multi-master**).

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
leader stops the engine and starts it with the new queues.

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
| `ZSTRAWBERRIES_LEADER_LEASE_MS` | `5000` | a leader runs jobs only while the majority has confirmed it within 3/5 of this; a new leader waits this long before it runs jobs. Same on every node. Longer is safer against long pauses (GC, a stalled VM), shorter fails over faster |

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

- **`GET /cluster`** (needs an API key when keys are on) shows the node's role, the current
  leader, the Raft term and the applied log index. Alert when no node reports `LEADER`, or
  when a follower's `appliedIndex` stays far behind the leader's.
- **`/metrics`** is per node; scrape every node.
- **Size.** Use 3 nodes (survives 1 failure) or 5 (survives 2). Even numbers add no safety.
- **Snapshots.** Every 2000 log entries each node writes a snapshot and drops the log before
  it. A node that was down for long receives the leader's snapshot and then the newer log.
- **Rolling restarts.** Restart one node at a time and wait until `/cluster` shows it as
  `FOLLOWER` with the leader's `appliedIndex` before the next one. A stopping leader goes
  quiet and lets its running jobs end before it stops, so nothing runs twice; see
  [Restarts and rolling updates](deployment.md#restarts-and-rolling-updates).
- **Changing the member list** (adding or replacing nodes) needs a restart of all nodes with
  the new list today; online membership changes are not supported yet.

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
- **The demo services** under `/fake/...` and the demo H2 database are per node.
