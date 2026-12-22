# z-strawberries

[![CI](https://github.com/paymaan73/z-strawberries/actions/workflows/ci.yml/badge.svg)](https://github.com/paymaan73/z-strawberries/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/paymaan73/z-strawberries?sort=semver)](https://github.com/paymaan73/z-strawberries/releases/latest)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

A background job server for Scala 3 and ZIO, where a running job can be stopped and its
side effects undone. All state lives in an append-only log, so there is no Redis or SQL
database to run.

```
POST /jobs   ->   fsynced to the log   ->   run on a fiber   ->   stop: undo, newest first
```

## Features

- **Stop and revert.** HTTP calls and SQL queries a job makes are recorded with their undo.
  Stopping a running job undoes them in reverse order; interrupting keeps them.
- **Replay a failed job.** Run it again in a sandbox where its recorded HTTP calls and SQL
  queries answer from the recording: nothing reaches your services, the job does not
  change. Edit the payload (or try a new handler version), compare every call and the
  result with the original run, then run it for real with the fix in one click.
- **Resumable jobs.** Finished steps are saved, so a retry or a run after a crash continues
  from the step that failed.
- **Durable by default.** A job is on disk before the API answers, with many jobs per fsync.
  When the disk falls behind, new jobs get `503` with `Retry-After`.
- **Queues with limits.** Lanes by key, rate limits, payload and memory budgets, and a
  back-pressure, dropping or sliding strategy when a queue is full. Settings, new queues
  and removed queues apply at once, without a restart and without interrupting a job.
- **Priorities and unique jobs.** Priority 0 to 9 in a queue, with aging so low jobs are
  never starved. A unique key (given, or built from payload fields) allows one job per key
  while it waits, until it ended, or for a time window; in a cluster too.
- **Scheduling.** Delays, times in any time zone, intervals and cron.
- **Retry rules by error code.** Backoff, fail at once, or run a fix job first.
- **Batches, flows, races and topics.**
- **Stream imports.** One job reads a CSV or JSON Lines file of any size (an upload or a
  presigned URL) and hands its rows to your app in signed chunks; it resumes at the next
  chunk after a failure, a Stop sends every chunk to an undo URL, and rows the app refuses
  are kept and downloadable. `z-strawberries tail` follows a growing file and enqueues each
  new line once. See [docs/stream-imports.md](docs/stream-imports.md).
- **Handlers in any language.** Scala, JavaScript, Python or Ruby, or your own service
  through the `webhook` handler, whose calls carry an HMAC signature (two secrets for
  rotation). Clients for Node.js, Python, Ruby and Go.
- **Rails without code changes.** The `z_strawberries-rails` gem is an ActiveJob adapter:
  `config.active_job.queue_adapter = :z_strawberries` moves an app off Sidekiq. Jobs run in
  the app through a signed endpoint or in `z_strawberries-worker` processes; plain Sidekiq
  workers, `sidekiq-scheduler` and `sidekiq-cron` schedules and the jobs waiting in Redis
  come along. Rails 7.0 to 8.1. See [clients/rails](clients/rails/README.md).
- **Pull workers.** A queue marked external is run by workers outside the server that
  lease jobs over HTTP (long poll, heartbeats, complete, fail, release), with priorities,
  key order, rate limits, circuits, retries, stop and timeouts as for any job.
- **Quiet and graceful restarts.** Like Sidekiq's quiet: no new job starts, running jobs
  end. A stop signal does this by itself, so restarts and rolling updates cut no job off.
- **Worker management.** A Busy page (and `z-strawberries busy`) with every running job of
  every project and node, its newest step, CPU and memory, and Stop, Interrupt or Kill.
  Jobs without activity past a limit are marked stuck; runtime limits over all attempts;
  a job that ignores a stop is force killed. Pause one queue and resume it later; the
  pause survives restarts and failover.
- **High availability.** An optional 3 or 5 node cluster on Apache Ratis, multi-master by
  project. A leader lease makes sure a job never runs on two nodes at once. Restarts, drains
  and rebalancing hand projects over gracefully, and `/readyz` tells the load balancer.
- **Operable.** A live dashboard with a cluster view, a command line tool, an OpenAPI 3.1
  API, Prometheus metrics with project, queue and node labels, saturation gauges with
  scaling hints, and per-job CPU and memory use.
- **Alerts and notifications.** Rules per project (a job failed, a failure rate, a backlog,
  a stuck job, a paused queue, a cluster node or project in trouble) with severity,
  cooldown, grouping and quiet hours. One incident sends one message and one when it is
  resolved, to Slack, a signed webhook, email or Microsoft Teams. In a cluster the project's
  leader alone runs them, with no duplicate message across a failover.
- **Circuit breakers per host or service.** Hosts are learned from the HTTP calls jobs make,
  and a job can name the service it depends on. When one
  keeps failing (a failure rate or failures in a row; 5xx, 429, timeouts and connection
  errors by default), its circuit opens and the jobs that call it are held instead of
  burning retries; after a cool-down a trial job goes through, and on success they all
  resume. Force open, close or reset from the API, CLI or dashboard; `CircuitOpen` alerts
  and Prometheus gauges.
- **Error groups.** Failed attempts are grouped by job class, error class and message with
  ids and numbers taken out, with counts, first and last seen, a 24 hour sparkline, the
  backtrace and the jobs; resolve, ignore or retry a whole group, and `NewError` and
  `ErrorSpike` alerts. Secrets in URLs are masked wherever an error is shown.
- **Learned payload schemas.** The shape of each handler's payload is learned from the jobs
  that arrive (fields, types, how often), versioned, and watched for drift: a bad deploy
  that drops a field or turns a number into a string raises a SchemaDrift alert, and mode
  Enforce refuses such jobs with 422. Pin, edit, import or export as JSON Schema. Only
  paths, types and counts are kept, never a value.
- **Slack app.** `/zs status`, `/zs busy`, `/zs retry <job>`, questions answered by the
  assistant, and Acknowledge, Retry and Pause buttons on alert messages. Changes need write
  mode and a click on Confirm.
- **Access control.** Roles (viewer, operator, admin) per organization or project, named API
  keys that are shown once, stored hashed, rotated and revoked from the dashboard, command
  line or API, and SSO login for the dashboard with Google, Okta, Azure AD, Keycloak or any
  OpenID Connect provider. See [docs/security.md](docs/security.md).
- **Audit log.** Every change, and every refused one, with who, role, what, target,
  project, result, address and request id, in a tamper-evident hash chain that is replicated
  in a cluster, filtered in the dashboard and exported as JSON lines.
- **Traces with OpenTelemetry.** One trace per job, from the request that enqueued it through
  its wait, every attempt and every side effect, joined to the caller's W3C traceparent and
  passed on to webhooks and handlers. OTLP to Tempo, Jaeger, Datadog and others; off by
  default.
- **Backups and encryption.** Scheduled and on-demand backups to S3, MinIO or R2 with SHA-256
  checks and a one-command restore. AES-256-GCM encryption at rest for payloads and results,
  with key rotation.
- **Kubernetes.** A Helm chart for a single server or a cluster: probes, drain on stop,
  disruption budget, non-root read-only pods.
- **Ask in plain language.** A built-in MCP server lets Claude Code or Claude Desktop answer
  "why did payments fail in the last hour?" from your queues, jobs and servers; with an
  Anthropic API key the dashboard's Ask page and `z-strawberries ask` do the same, using a
  business context you write. Read-only unless you turn write mode on.

## Installation

Download `server-<version>.zip` from the
[latest release](https://github.com/paymaan73/z-strawberries/releases/latest) and run it
with Java 21:

```bash
unzip server-*.zip && server-*/bin/z-strawberries
```

Or with Docker:

```bash
docker build -t z-strawberries .
docker run -d -p 8080:8080 -v zs-data:/data z-strawberries
```

The dashboard is at http://localhost:8080 and the API reference at
http://localhost:8080/docs. Set `ZSTRAWBERRIES_API_KEYS` before exposing the port; see
[Deployment](docs/deployment.md).

## Usage

Enqueue a job, then stop it half way. The rows it already wrote are deleted again:

```bash
curl -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400"}}'

curl -X POST localhost:8080/jobs/<id>/stop
```

A handler records each side effect with its undo, and saves finished steps:

```scala
val chargeCard = JobHandler("charge_card", ctx =>
  for
    amount <- ctx.param("amount")
    charge <- ctx.http(s"charge $amount")(payments.charge(amount))(id => payments.refund(id))
    _      <- ctx.step("receipt")(receipts.send(charge))
  yield ()
)
```

The same binary is the command line tool:

```bash
z-strawberries jobs --status Failed
z-strawberries retry --queue emails --code smtp_down --yes
z-strawberries top --by cpu
z-strawberries quiet --wait     # before a restart: no new job starts, returns when none runs
z-strawberries alerts           # open incidents, alert rules and channels
z-strawberries alerts test ops-slack
```

## Performance

On one Apple M1 laptop, with every job fsynced before its response: 1,000,000 jobs in 101 s
(about 9,900 per second, p99 20 ms) and a full replay of them in 6.9 s. A three-node cluster
takes about 3,600 jobs per second. See [Deployment](docs/deployment.md#performance).

## Documentation

- [Guide](docs/guide.md)
- [Handlers](docs/handlers.md) and [Stream imports](docs/stream-imports.md)
- [HTTP API](docs/api.md)
- [Command line](docs/cli.md)
- [Clients](docs/clients.md) and [Pull workers](docs/workers.md) (jobs run by a Rails, Node,
  Python or PHP app)
- [Deployment](docs/deployment.md) and [Operations](docs/operations.md)
- [Cluster mode](docs/cluster.md) and the [Helm chart](deploy/helm/z-strawberries/README.md)
- [Tracing](docs/tracing.md), [Backups](docs/backups.md) and
  [Encryption at rest](docs/encryption.md)
- [Asking in plain language (MCP and assistant)](docs/ai.md)
- [Alerts and notifications](docs/alerts.md) and [Slack](docs/slack.md)
- [Error groups](docs/errors.md), [Circuit breakers per host or service](docs/circuit-breaker.md),
  [Replaying a job](docs/replay.md) and [Payload schemas and drift](docs/schemas.md)
- [Architecture](docs/architecture.md)
- [Migrating from Sidekiq, Bull or Resque](docs/migration.md)

## Contributing

Requires Java 21 and sbt. Run `sbt test` for the tests and
`sbt dashboard/fastLinkJS server/run` to start a local server. See
[CONTRIBUTING.md](CONTRIBUTING.md), the [code of conduct](CODE_OF_CONDUCT.md), and
[SECURITY.md](SECURITY.md) for reporting vulnerabilities.

## License

[Apache License 2.0](LICENSE)
