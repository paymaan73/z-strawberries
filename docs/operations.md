# Operations

## Configuration

All settings are environment variables.

| Variable | Default | Description |
|---|---|---|
| `ZSTRAWBERRIES_ORG` | `default` | the organization this server belongs to (lowercase letters, digits and `-`); fixed at build or start, never changed from the API |
| `ZSTRAWBERRIES_ORG_TITLE` | the org name | the organization's name shown in the dashboard |
| `ZSTRAWBERRIES_PROJECT` | `default` | command line tool and clients: the project to use (same as `--project`) |
| `ZSTRAWBERRIES_SCRIPTS` | `off` | `on` lets the dashboard, command line and API create script workers (JavaScript, Python, Ruby) and run them as jobs; see Script workers below |
| `ZSTRAWBERRIES_NODE`, `ZSTRAWBERRIES_PYTHON`, `ZSTRAWBERRIES_RUBY` | `node`, `python3`, `ruby` | the program that runs each language's scripts |
| `ZSTRAWBERRIES_PORT` | `8080` | HTTP port |
| `ZSTRAWBERRIES_DATA_DIR` | `./data` (`/data` in Docker) | directory for log segments and snapshots; every project keeps its log in `projects/<name>` inside it, and the list of projects in `projects.json` |
| `ZSTRAWBERRIES_KEEP_FINISHED` | `10000` | how many finished jobs are kept (unfinished jobs are always kept) |
| `ZSTRAWBERRIES_RECORD_CALLS` | `on` | record every call a job makes through `ctx.tools`, with its answer, for replays ([replay.md](replay.md)); `off` to stop |
| `ZSTRAWBERRIES_MAX_BODY_MB` | `256` | the largest request body; a backup to restore must fit (not uploads, below) |
| `ZSTRAWBERRIES_UPLOAD_MAX_MB` | `2048` | the largest file sent with `POST /files` for stream imports ([stream-imports.md](stream-imports.md)) |
| `ZSTRAWBERRIES_UPLOAD_KEEP_DAYS` | `7` | uploaded files are deleted this many days after they were sent |
| `ZSTRAWBERRIES_BATCH_SIZE` | `2000` | group commit: maximum changes written per fsync |
| `ZSTRAWBERRIES_BATCH_WAIT_MS` | `5` | group commit: maximum wait to fill a batch |
| `ZSTRAWBERRIES_LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `ZSTRAWBERRIES_API_KEYS` | (none: API open) | comma-separated server keys (admin keys, also used between cluster nodes); when set, the API, `/events` and `/metrics` need `Authorization: Bearer <key>` or a named key; see [security.md](security.md) |
| `ZSTRAWBERRIES_API_KEYS_FILE` | (none) | file with one API key per line (`#` starts a comment), e.g. a mounted secret; combined with `ZSTRAWBERRIES_API_KEYS` |
| `ZSTRAWBERRIES_PUBLIC_URL` | `http://localhost:<port>` | how browsers reach the server; `https://...` makes session cookies `Secure`; the default SSO redirect URL is `<public url>/auth/callback` |
| `ZSTRAWBERRIES_SSO_ISSUER` | (none: SSO off) | OpenID Connect issuer for the dashboard login (Google, Okta, Azure AD, Keycloak...); see [security.md](security.md#sso-login-for-the-dashboard) |
| `ZSTRAWBERRIES_SSO_CLIENT_ID`, `ZSTRAWBERRIES_SSO_CLIENT_SECRET` (`_FILE`) | (none) | the application registered at the provider; the secret is never logged |
| `ZSTRAWBERRIES_SSO_REDIRECT_URL` | `<public url>/auth/callback` | the redirect URL registered at the provider |
| `ZSTRAWBERRIES_SSO_ROLES` | (none) | who gets which role: `@example.com=viewer; group:ops=operator; ana@example.com=admin; group:shop=operator:shop` |
| `ZSTRAWBERRIES_SSO_NAME`, `ZSTRAWBERRIES_SSO_SCOPES` | `SSO`, `openid email profile` | the sign-in button's provider name; the scopes asked for |
| `ZSTRAWBERRIES_SSO_GROUPS_CLAIM`, `ZSTRAWBERRIES_SSO_EMAIL_CLAIM` | `groups`, `email` | ID token claims with the groups and the email (Azure AD: `preferred_username`) |
| `ZSTRAWBERRIES_SESSION_SECRET` (`_FILE`) | generated into `<data>/security/session.key` | key of the dashboard's session cookies, at least 32 characters; the same on every cluster node |
| `ZSTRAWBERRIES_SESSION_HOURS` | `8` | how long a dashboard session lasts (1 to 720) |
| `ZSTRAWBERRIES_TRUST_PROXY` | `off` | `on` takes the client address for the audit log from `X-Forwarded-For` |
| `ZSTRAWBERRIES_CLUSTER` | (none: single node) | cluster members `id=host:raftPort:httpPort,...`; see [cluster.md](cluster.md) |
| `ZSTRAWBERRIES_NODE_ID` | (none) | this node's id in `ZSTRAWBERRIES_CLUSTER` |
| `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` | `25` | on a stop signal: the server goes quiet and waits this long for running jobs to end; in a cluster, how long each project this node leads may take to end its running jobs before it is handed over (also on a drain); see [deployment.md](deployment.md#restarts-and-rolling-updates) |
| `ZSTRAWBERRIES_LEADER_LEASE_MS` | `5000` | cluster mode: how long a leader's right to run jobs lasts without the majority; see [cluster.md](cluster.md) |
| `ZSTRAWBERRIES_REBALANCE` | `auto` | cluster mode: `auto` hands projects back to their preferred node (graceful handover) once it is up and ready again; `off` leaves leaders where they are |
| `ZSTRAWBERRIES_ENCRYPTION` | `off` | `on` encrypts new log, snapshot and Raft lines (job payloads, results, steps, errors, timelines) with AES-256-GCM; see [encryption.md](encryption.md) |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS` | (none) | encryption keys `id:base64,...` (32-byte keys: `openssl rand -base64 32`); the first is active. Never logged |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE` | (none) | file with one `id:base64` key per line, e.g. a mounted secret; combined with the others |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND` | (none) | command run once at start that prints `id:base64` lines (a KMS or Vault hook); its output is never logged |
| `ZSTRAWBERRIES_ENCRYPTION_KEY_ID` | the first key | the key new lines are encrypted with; the others stay for reading |
| `ZSTRAWBERRIES_BACKUP_S3_BUCKET` | (none: off) | off-site backups to this S3 bucket; see [backups.md](backups.md) |
| `ZSTRAWBERRIES_BACKUP_S3_ENDPOINT` | `https://s3.<region>.amazonaws.com` | another S3 service, e.g. `http://minio:9000` or `https://<account>.r2.cloudflarestorage.com` |
| `ZSTRAWBERRIES_BACKUP_S3_REGION` | `AWS_REGION`, else `us-east-1` | the signing region (`auto` for R2) |
| `ZSTRAWBERRIES_BACKUP_S3_PREFIX` | `z-strawberries` | keys start with `<prefix>/<org>/<node>/` |
| `ZSTRAWBERRIES_BACKUP_S3_PATH_STYLE` | by endpoint | `true` for `host/bucket/key`; default false for AWS, true for anything else |
| `ZSTRAWBERRIES_BACKUP_S3_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | S3 credentials. Never logged |
| `ZSTRAWBERRIES_BACKUP_EVERY_MINUTES` | `60` | scheduled backups (in a cluster, by the node that leads the project list); `0`: on demand only |
| `ZSTRAWBERRIES_BACKUP_KEEP` | `24` | newest complete backups kept per node |
| `ZSTRAWBERRIES_BACKUP_KEEP_DAYS` | `0` | also delete backups older than this (`0`: no age limit); the newest is always kept |
| `ZSTRAWBERRIES_OTEL` | `off` | `on` exports traces and metrics over OTLP, configured by the standard `OTEL_*` variables (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_SERVICE_NAME`, ...); `OTEL_SDK_DISABLED=true` overrides it; see [tracing.md](tracing.md) |
| `ANTHROPIC_API_KEY` | (none: assistant off) | turns on the built-in assistant (Ask page, `/assistant/chat`, `ask`); see [ai.md](ai.md). Never logged |
| `ZSTRAWBERRIES_AI_MODEL` | `claude-opus-5-5` | the assistant's model |
| `ZSTRAWBERRIES_AI_EFFORT` | `low` | the assistant's effort: `low`, `medium`, `high`, `xhigh` or `max` |
| `ZSTRAWBERRIES_AI_WRITE` | `off` | `on` offers write tools (retry, stop, cancel, quiet, pause and resume a queue) to MCP clients and the assistant, and allows changes from Slack; the assistant's and Slack's changes need a Confirm |
| `ZSTRAWBERRIES_MCP` | `on` | `off` removes the MCP server at `POST /mcp` |
| `ZSTRAWBERRIES_AI_CONTEXT_FILE` | (none) | Markdown file with the business context for the AI; text saved in the dashboard wins over it |
| `ZSTRAWBERRIES_AI_MAX_ROUNDS` | `8` | most tool rounds per question (1 to 30) |
| `ZSTRAWBERRIES_AI_MAX_TOKENS` | `16000` | longest answer of the model, thinking included (1024 to 64000) |
| `ZSTRAWBERRIES_ALERTS` | `on` | `off` stops running alert rules and sending messages; see [alerts.md](alerts.md) |
| `ZSTRAWBERRIES_ALERTS_EVERY_SECONDS` | `10` | how often each project's alert rules run (1 to 300) |
| `ZSTRAWBERRIES_PUBLIC_URL` | the server's address | the dashboard's address, for links in alert and Slack messages |
| `ZSTRAWBERRIES_SMTP_HOST` | (none: no email) | SMTP server for email alert channels |
| `ZSTRAWBERRIES_SMTP_PORT` | `587` (`465` with `ssl`, `25` with `off`) | SMTP port |
| `ZSTRAWBERRIES_SMTP_TLS` | `starttls` | `starttls`, `ssl` or `off` |
| `ZSTRAWBERRIES_SMTP_USER`, `ZSTRAWBERRIES_SMTP_PASSWORD` | (none) | SMTP login (AUTH PLAIN). The password is never logged |
| `ZSTRAWBERRIES_SMTP_FROM` | `z-strawberries@<host>` | sender address of alert emails |
| `ZSTRAWBERRIES_SLACK_SIGNING_SECRET` | (none: Slack app off) | turns on the Slack app (`/zs`, mentions, buttons on alerts); see [slack.md](slack.md). Never logged |
| `ZSTRAWBERRIES_SLACK_BOT_TOKEN` | (none) | `xoxb-...` bot token, to answer mentions and direct messages. Never logged |
| `ZSTRAWBERRIES_SLACK_PROJECT` | `default` | the project Slack commands are about when none is named |
| `ZSTRAWBERRIES_SLACK_CHANNELS` | (none) | Slack channel to project, like `C0123=shop,C0456=billing` |
| `ZSTRAWBERRIES_SLACK_WRITE_USERS` | (everyone) | Slack user ids who may confirm changes from Slack |
| `ZSTRAWBERRIES_DASHBOARD_JS` | `dashboard/target/scala-3.3.7/dashboard-fastopt/main.js` | compiled dashboard served at `/dashboard.js` |

## Authentication

With `ZSTRAWBERRIES_API_KEYS` or `ZSTRAWBERRIES_API_KEYS_FILE` set (or SSO on), every
request to the API, `/events` and `/metrics` must send `Authorization: Bearer <key>` (the
dashboard sends the key in a `SameSite=Strict` cookie instead, or uses its SSO session).
Wrong or missing keys get `401`, a role that is too low `403`. Keys are compared in constant
time. With no keys and no SSO the API is open and a warning is logged at startup.

The server's own keys are admin keys. Named keys with a role (viewer, operator, admin) for
the organization or one project, SSO login, and the audit log of every change are described
in [security.md](security.md).

- **Rotation.** Named keys rotate without a restart (`z-strawberries key rotate ID --grace
  3600`). For the server's own keys: add the new key, restart, move the clients, remove the
  old key, restart.
- **TLS.** The server speaks plain HTTP. Put it behind a reverse proxy or load balancer
  that terminates TLS so keys are never sent in clear text.
- **Prometheus.** Scrape `/metrics` with the key, e.g.
  `authorization: { type: Bearer, credentials_file: /etc/prometheus/zs-key }`.
- **Public routes.** `/`, `/dashboard.js`, the style sheets, the icons, `/docs`,
  `/openapi.json`, `/livez`, `/readyz`, `/auth/config` and the SSO login routes hold no job
  data and stay public. The `/fake/...` routes belong to the demo handlers.

## Command line

`z-strawberries <command>` runs the command line tool instead of the server; see the README
or `z-strawberries help`. It talks to the HTTP API, so it can also manage a remote server
(`--url https://zs.internal`) and, in cluster mode, any node.

## Running

### From source

```bash
sbt dashboard/fastLinkJS
sbt server/run
```

### Packaged

```bash
sbt server/stage dashboard/fastLinkJS
server/target/universal/stage/bin/z-strawberries -J-Xmx512m
```

### Docker

```bash
sbt server/stage dashboard/fastLinkJS
docker build -t z-strawberries .
docker run -d --name z-strawberries -p 8080:8080 \
  -v /srv/z-strawberries:/data \
  -v /srv/secrets/zs-api-keys:/run/secrets/zs-api-keys:ro \
  -e ZSTRAWBERRIES_API_KEYS_FILE=/run/secrets/zs-api-keys z-strawberries
```

The image runs with `-Xmx512m`, listens on 8080 and declares `VOLUME /data`.

## The data directory

```
data/
  segment-000007.log      current segment (JSON lines, append-only)
  segment-000006.log      older segment
  snapshot-000005.jsonl   full state at the time of the last compaction
```

- **Mount it.** Without a volume, jobs are lost when the container is removed.
- **One server per directory.** Two processes writing the same log will corrupt it.
- **Disk usage** is bounded by compaction: at most a snapshot plus a few 64 MB segments.
  One million finished no-op jobs used about 130 MB.
- **Backup.** Turn on off-site backups to S3, MinIO or R2 ([backups.md](backups.md)): the
  server uploads the directory on a schedule with checksums, while it runs. Or stop the
  server and copy the directory, or copy it from a filesystem snapshot. A copy taken while
  the server runs is still readable: the replay skips a half-written last line.
- **Encryption.** With [encryption at rest](encryption.md) on, lines are
  `enc1:<key id>:...` instead of JSON; plain and encrypted lines can be in the same file.
- **Restore.** Put the files back and start the server. It replays the newest snapshot and
  the segments after it.
- **Security state.** On a single server `security/` holds named API keys (as hashes), SSO users, the audit
  settings, the audit log (`state.json` and `changes.log`) and the generated session key.
  Back it up with the rest; the server checks the audit hash chain when it starts. In a
  cluster this state is in the meta group's Raft log and snapshots instead.

## Delivery guarantees

- `POST /jobs` answers after the job is fsynced: an acknowledged job survives a crash.
- Status changes and timeline events are written in order, shortly after they happen. A
  crash can lose the last few milliseconds of events, never an acknowledged job.
- A stop signal (SIGTERM) lets running jobs end first: the server goes quiet and waits up to
  `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` before it stops. A cluster node hands each
  project it leads to another node once that project's running jobs have ended.
- Delivery is **at least once**. A job that was running when the process died (or was still
  running after that timeout) runs again on the next start, from its last saved step. Write
  idempotent handlers.

## Health and monitoring

- `GET /livez` and `GET /readyz` (public, no API key): liveness and readiness probes for
  load balancers and Kubernetes; see [deployment.md](deployment.md#health-probes).
- `GET /metrics` (Prometheus). Job and queue metrics carry `project`, `queue` and `node`
  (`single` on a single server; the node id in a cluster):
  - `zstrawberries_jobs_enqueued_total`, `zstrawberries_jobs_retried_total`
  - `zstrawberries_jobs_finished_total{...,status}`
  - `zstrawberries_jobs_running`
  - `zstrawberries_job_duration_ms` (histogram)
  - `zstrawberries_queue_waiting_bytes`: payload bytes of the waiting jobs
  - Saturation, sampled every 5 s by the engine that runs the project:
    `zstrawberries_queue_workers` (lanes), `zstrawberries_queue_busy_workers` (lanes running
    a job), `zstrawberries_queue_waiting` (jobs waiting, held ones included),
    `zstrawberries_queue_held` (held back by the rate limit),
    `zstrawberries_queue_oldest_wait_seconds`, `zstrawberries_queue_paused` (1 while
    paused), `zstrawberries_queue_saturated_seconds` (how long every lane has been busy while
    jobs wait; 0 otherwise)
  - `zstrawberries_jobs_stuck`: running jobs marked stuck now (per queue);
    `zstrawberries_jobs_stuck_total`: jobs marked stuck
  - `zstrawberries_jobs_killed_total{...,code}`: jobs force killed (`killed` by hand or after
    a stop, `timeout`, `runtime_limit`); `zstrawberries_zombie_fibers`: fibers of killed jobs
    that have not ended yet (they hold threads or connections; alert when it keeps growing)
  - `zstrawberries_project_leader{project,node}`: 1 on the node that runs the project
  - `zstrawberries_replays_total{...,status}`: replays of jobs ([replay.md](replay.md));
    they are never counted in the job metrics above
  - `zstrawberries_store_fsync_ms` (histogram): time to write and fsync one batch; alert on
    its high quantiles to see a slow disk before memory or `503`s do
  - `zstrawberries_store_batch_size` (histogram): changes per fsync
  - `zstrawberries_store_pending_writes`: changes not on disk yet
  - `zstrawberries_raft_unreadable_entries_total{group}` (cluster): Raft log changes this
    node skipped because it could not read them (written by a newer node, or encrypted with
    a key it does not have); alert above 0
  - `zstrawberries_backup_last_success_timestamp_seconds`, `zstrawberries_backup_last_bytes`,
    `zstrawberries_backup_failures_total`: off-site backups ([backups.md](backups.md))
- With `ZSTRAWBERRIES_OTEL=on`, traces of every job (enqueue, wait, attempts, steps, side
  effects) and HTTP request, and the metrics above, go to an OpenTelemetry backend over
  OTLP; see [tracing.md](tracing.md).
- `GET /queues` returns waiting and running counts per queue and per lane, whether a queue
  is paused, and `saturation` with a scaling hint (see below).
- `GET /busy` (dashboard Busy page, `z-strawberries busy`): every running job of every
  project and, in a cluster, every node.
- `GET /events` streams every timeline event (Server-Sent Events).
- Logs go to stdout. Lines written while a job runs carry `job_id`.

In a cluster only the node that runs a project reports its queue gauges; the others report
0 (a node sets them to 0 when it stops running a project). Use `max by (project, queue)` or
`sum by (project, queue)` over nodes. Until 0.10.0 the job metrics had only a `queue` label:
dashboards and alerts that match on it exactly need the new labels.

### Saturation and scaling hints

A queue runs at most one job per lane (`partitions`). The engine samples every queue every
5 s and `GET /queues` (dashboard queue cards, `z-strawberries queues`, the `queue_overview`
AI tool) adds a short hint when one of these lasts 5 minutes or more:

- every lane busy while jobs wait: add lanes, if the work allows it, or split the queue;
- jobs held back by the queue's rate limit: more lanes will not help, a higher limit would;
- the oldest waiting job waits longer and longer (at least a minute, and 50% more than 5
  minutes ago): the queue does not keep up.

A paused queue gets no hint. Example Prometheus alert rules:

```yaml
groups:
  - name: z-strawberries
    rules:
      - alert: QueueSaturated
        expr: max by (project, queue) (zstrawberries_queue_saturated_seconds) > 600
        for: 1m
        annotations:
          summary: "{{ $labels.project }}/{{ $labels.queue }}: every lane busy for 10 min while jobs wait"
      - alert: QueueBacklogOld
        expr: max by (project, queue) (zstrawberries_queue_oldest_wait_seconds) > 900
        for: 5m
        annotations:
          summary: "{{ $labels.project }}/{{ $labels.queue }}: the oldest job waits over 15 min"
      - alert: QueuePausedLong
        expr: max by (project, queue) (zstrawberries_queue_paused) == 1
        for: 1h
        annotations:
          summary: "{{ $labels.project }}/{{ $labels.queue }} has been paused for an hour"
      - alert: JobsStuck
        expr: max by (project, queue) (zstrawberries_jobs_stuck) > 0
        for: 10m
        annotations:
          summary: "{{ $labels.project }}/{{ $labels.queue }}: a job shows no activity; see Busy"
      - alert: ZombieFibers
        expr: max by (project, node) (zstrawberries_zombie_fibers) > 10
        for: 30m
        annotations:
          summary: "{{ $labels.node }}: killed jobs whose work never ended"
      - alert: ProjectWithoutLeader
        expr: sum by (project) (zstrawberries_project_leader) == 0
        for: 2m
        annotations:
          summary: "no node runs project {{ $labels.project }}"
```

`ProjectWithoutLeader` needs a series per project, so it fires only for a project that had
a leader since Prometheus last saw the node.

### Pausing one queue

`z-strawberries queue pause NAME` (or `POST /queues/NAME/pause`, or the Pause button on the
dashboard's queue card) stops one queue of a project from starting jobs: running jobs go on
to their end, new jobs are accepted and wait, other queues go on. A retry of a running job
waits too. The pause is written to the project's log, so it stays after a restart and, in a
cluster, on a new leader, until `queue resume NAME`. `GET /quiet` and `z-strawberries quiet
status` list paused queues, as does the Busy page. Quiet mode (`/quiet`) is the whole
server's switch; a paused queue stays paused when quiet mode ends.

### Stuck jobs and force kill

Give a queue (or a job) `stuckAfterSeconds` to see jobs that hang: a running job with no
timeline line and no heartbeat for that long is marked stuck (a `Stuck` event, a flag and a
pill on the Busy page, a note on the queue card, the metrics above). Nothing is stopped:
the operator decides. Stop or Interrupt first; a job that does not respond to them within
`killAfterSeconds` (queue setting, default 30) is force killed, and the Kill button on the
Busy and job pages (`z-strawberries kill ID`, `POST /jobs/{id}/kill`) kills at once. A
killed job ends `Failed` and is not run again by itself, because its old work may still be
going on: check what it did (its side effects) before running it again. A total runtime
limit (`maxRuntimeSeconds`, over all attempts) ends jobs that run too long; see
[api.md](api.md#stuck-jobs-runtime-limits-and-force-kill).

### Changing queues

Queue settings, new queues and removed queues apply to the running project at once, without
a restart and without interrupting running jobs: `z-strawberries queue update NAME
--partitions 8`, the Projects page, or `PUT /projects/{name}`. A queue with unfinished jobs
is not removed (409): pause it, let it empty, then remove it. The server's built-in project
(`default`) takes its queues from the code and changes with a restart. See
[api.md](api.md#live-queue-changes).

## Performance and tuning

Measured on an Apple M1 laptop, with k6 on the same machine and 100 connections:
1,000,000 enqueues in 101 s (about 9,900 per second), p95 13.8 ms, p99 20.4 ms, 0 failures,
428 MB peak RSS with `-Xmx512m`, about 2 cores.

- **fsync latency is the limit.** Each enqueue waits for its batch's fsync, so throughput
  is roughly `connections / (2 x fsync time)`. Faster disks and more concurrent clients
  raise it; CPU and memory are not the bottleneck.
- **Batch settings.** Larger `ZSTRAWBERRIES_BATCH_WAIT_MS` packs more jobs per fsync at the
  cost of latency.
- **Connections.** On macOS the listen backlog is 128; beyond that, new connections are
  reset. Linux servers usually allow more (`net.core.somaxconn`).
- **Heap.** `-Xmx512m` handled the 1,000,000-job test. Finished jobs kept in memory are
  capped by `ZSTRAWBERRIES_KEEP_FINISHED`.
- **Dashboard.** Each open dashboard tab holds one `/events` connection. Browsers allow six
  HTTP/1.1 connections per host, so many tabs on one browser can stall.

The load test script is `loadtest/enqueue.js` (k6); `loadtest/sample.sh` samples CPU and
memory of the server process.

## Script workers

With `ZSTRAWBERRIES_SCRIPTS=on`, anyone who can call the API can store a script and have the
server run it, with the server's user, files and environment. Treat it like a deploy right:

- Turn on API keys (`ZSTRAWBERRIES_API_KEYS`) and give keys only to people who may deploy.
- Run the server as a user with few rights, in a container, with only the environment
  variables the scripts need (an email service key, not your cloud credentials).
- Each run is a child process in a temporary file that is deleted afterwards; it is killed
  when its job is stopped or interrupted, or after the worker's timeout (default 300 s).
  Output past 200 lines per job is not written to the timeline.

The image in `Dockerfile` has only Java. Add the languages you use in your own image:

```dockerfile
FROM z-strawberries
USER root
RUN apt-get update && apt-get install -y --no-install-recommends python3 nodejs ruby \
    && rm -rf /var/lib/apt/lists/*
ENV ZSTRAWBERRIES_SCRIPTS=on
```

`GET /scripts` (or `z-strawberries scripts`) shows which programs the server found.

