<p align="center">
  <img src="branding/icon-256.png" width="120" alt="z-strawberries">
</p>

<h1 align="center">z-strawberries</h1>

<p align="center">
  <b>A fast, simple job manager for ZIO. Sidekiq-style background jobs, with stop-and-revert,
  partitions, flows and a live dashboard. No database required.</b>
</p>

<p align="center">
  <a href="../../actions/workflows/ci.yml"><img src="../../actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Scala-3.3_LTS-DC322F" alt="Scala 3.3">
  <img src="https://img.shields.io/badge/ZIO-2.1-0B5FFF" alt="ZIO 2.1">
  <img src="https://img.shields.io/badge/Laminar-17-E8465B" alt="Laminar 17">
  <img src="https://img.shields.io/badge/Java-21-437291" alt="Java 21">
</p>

<p align="center">
  <img src="docs/images/overview.png" width="900" alt="z-strawberries dashboard">
</p>

---

## Why z-strawberries

Background jobs look simple until a job is half done when something goes wrong. A charge
was made but the email was not sent; an import wrote 4,000 of 10,000 rows; a deploy killed
the worker in the middle of a step. z-strawberries is built around that moment:

- **Every side effect is recorded.** HTTP calls and SQL queries made through the job
  context are tracked with their timing, result and an **undo**.
- **Stop means revert.** Stopping a running job interrupts it and runs the undos, newest
  first (Saga style). Interrupt stops without reverting, when you want to keep the work.
- **Nothing is lost on a crash.** Every job is on disk before the API answers `200 OK`,
  and the server rebuilds its state from an append-only log on start.
- **No database to run.** State lives in log segments and snapshots in a data directory,
  like Redis AOF or Kafka. Mount one volume and you are done.

## Features

| Area | What you get |
|---|---|
| **Queues** | Bounded or unbounded queues. When a bounded queue is full: `BackPressure` (the caller waits), `Dropping` (reject the new job with 429) or `Sliding` (drop the oldest waiting job). |
| **Partitions** | Each queue has N lanes. Jobs with the same key (for example `app_id`) run in order, one at a time; different keys run in parallel. A queue can take the key from a payload field automatically. |
| **Stop and revert** | `POST /jobs/{id}/stop` interrupts the job and undoes its recorded side effects in reverse order. Every undo and its result appear in the timeline. |
| **Interrupt** | `POST /jobs/{id}/interrupt` stops the job and keeps its side effects. |
| **Safe delete** | A running job can not be deleted (`409 Conflict`). Stop or interrupt it first. |
| **Side effect tracking** | `ctx.http(...)` and `ctx.sql(...)` record kind, name, start time, duration, result and undo status. |
| **Hub topics** | Publish one event to a topic; every subscriber enqueues its own job (fan-out), each in its own queue with its own handler. |
| **Races** | Start two jobs together. The first to succeed wins; the loser is cancelled and reverted. |
| **Scheduling** | Run after a delay, at a point in time (`runAt`), every N seconds, or on a cron expression (UTC). |
| **Flows** | A parent job with child jobs. The parent runs after all children succeed. If one child fails, the parent fails and the running siblings are stopped and reverted. |
| **Retries and timeouts** | Per-queue max attempts with exponential backoff, and a per-queue timeout. |
| **Monitoring** | A timeline for every job from enqueue to finish, logs annotated with `job_id`, Prometheus metrics at `/metrics`, live events over Server-Sent Events at `/events`. |
| **Dashboard** | A live web UI (Laminar, Scala.js) for queues, lanes, jobs, timelines, side effects, flows, topics and schedules, with Stop, Interrupt and Delete actions. |
| **HTTP API** | JSON API with an OpenAPI document and Swagger UI at `/docs`. |
| **Rails** | A dependency-free Ruby client, and a `webhook` handler that keeps your job logic in Rails. |
| **Durability** | Append-only log, group commit with one fsync per batch, snapshots, compaction, retention, crash recovery. |

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/images/job-running.png" alt="A running job"><br>
      <sub><b>A running job:</b> live progress, every SQL insert with its undo pending.</sub></td>
    <td width="50%"><img src="docs/images/job-stopped-reverted.png" alt="A stopped job"><br>
      <sub><b>After Stop:</b> all side effects undone, newest first.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/images/jobs.png" alt="Jobs"><br>
      <sub><b>Jobs:</b> filter by queue and status, updated live.</sub></td>
    <td><img src="docs/images/flow.png" alt="Flow"><br>
      <sub><b>Flows:</b> a parent job and its children.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/images/topics.png" alt="Topics"><br>
      <sub><b>Hub topics:</b> one event, several subscribers.</sub></td>
    <td><img src="docs/images/scheduled.png" alt="Scheduled"><br>
      <sub><b>Scheduled:</b> delayed, recurring and cron jobs with their next run.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/images/delete-409.png" alt="Delete refused"><br>
      <sub><b>Safe delete:</b> deleting a running job is refused with 409.</sub></td>
    <td><img src="docs/images/enqueue.png" alt="Enqueue"><br>
      <sub><b>Enqueue:</b> the same request your app sends, from the browser.</sub></td>
  </tr>
</table>

## Quick start

Requirements: Java 21 and sbt.

```bash
sbt dashboard/fastLinkJS   # build the dashboard (once)
sbt server/run             # start on http://localhost:8080
```

| URL | |
|---|---|
| http://localhost:8080/ | Dashboard |
| http://localhost:8080/docs | Swagger UI (`/openapi.json` for the raw document) |
| http://localhost:8080/metrics | Prometheus metrics |
| http://localhost:8080/events | Live event stream (SSE) |

Try it:

```bash
# enqueue a job that writes 8 rows, one every 400 ms
curl -s -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400"}}'

# stop it while it runs: the rows it already wrote are deleted again
curl -s -X POST localhost:8080/jobs/<id>/stop

# see what happened, step by step
curl -s localhost:8080/jobs/<id>
```

`scripts/demo.sh` (needs `jq`) walks through every feature: stop and revert, the 409 on
delete, partitions, the hub, a race, a flow and schedules.

### Docker

```bash
sbt server/stage dashboard/fastLinkJS
docker build -t z-strawberries .
docker run -p 8080:8080 -v zs-data:/data z-strawberries
```

All state lives in `/data`. Mount a volume or a host directory there to keep jobs across
container restarts. See [docs/operations.md](docs/operations.md).

## Writing a handler

```scala
val chargeCard = JobHandler("charge_card", ctx =>
  for
    amount <- ctx.param("amount")
    charge <- ctx.http(s"charge $amount")(payments.charge(amount))(id => payments.refund(id))
    _      <- ctx.log(s"charged $amount as $charge")
  yield ()
)
```

`ctx.http(name)(call)(undo)` and `ctx.sql(name)(query)(undo)` run the effect, record it in
the job's timeline and push its undo. If the job is stopped, the undos run newest first.
`ctx.log` and `ctx.progress` write to the timeline and the dashboard. See
[docs/handlers.md](docs/handlers.md).

## Using it from Rails

```ruby
ZS = ZStrawberries::Client.new(ENV.fetch("ZSTRAWBERRIES_URL", "http://localhost:8080"))

ZS.enqueue(queue: "emails", handler: "send_email",
           payload: { to: user.email, app_id: current_app.id })
ZS.publish("user_signed_up", { email: user.email, app_id: current_app.id })
ZS.stop(job_id)   # revert what the job did
```

Keep job logic in Ruby with the built-in `webhook` handler: it POSTs the payload to a URL
in your app and, if the job is stopped, POSTs to an `undo_url`. See
[docs/rails.md](docs/rails.md).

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

Throughput is bound by fsync latency, not CPU or memory. See [docs/operations.md](docs/operations.md)
for tuning and `loadtest/` for the k6 script.

## Documentation

- [Architecture](docs/architecture.md): modules, the engine, the log store, how stop and revert work
- [HTTP API](docs/api.md): every endpoint, request and error
- [Handlers](docs/handlers.md): writing jobs, side effects and undos
- [Rails integration](docs/rails.md): the Ruby client and the webhook handler
- [Operations](docs/operations.md): configuration, Docker, data directory, backups, tuning

## Project layout

```
shared/      model and API types, compiled for the JVM and for JavaScript
server/      log store, engine (queues, workers, revert, hub, race, schedule, flows), HTTP API
dashboard/   Laminar dashboard (Scala.js)
clients/     Ruby client
loadtest/    k6 load test
scripts/     demo script
docs/        documentation
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in
[SECURITY.md](SECURITY.md).
