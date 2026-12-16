<p align="center">
  <img src="branding/icon-256.png" width="112" alt="z-strawberries logo">
</p>

<h1 align="center">z-strawberries</h1>

<p align="center">
  <b>Background jobs you can stop, revert and recover, with no database to run.</b><br>
  A job server for Scala 3 and ZIO, with a live dashboard, a command line tool and an HTTP API.
</p>

<p align="center">
  <a href="https://github.com/paymaan73/z-strawberries/releases/latest"><img alt="Release" src="https://img.shields.io/github/v/release/paymaan73/z-strawberries?sort=semver"></a>
  <a href="https://github.com/paymaan73/z-strawberries/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/paymaan73/z-strawberries/actions/workflows/ci.yml/badge.svg"></a>
  <img alt="Scala 3.3 LTS" src="https://img.shields.io/badge/Scala-3.3_LTS-DC322F">
  <img alt="ZIO 2.1" src="https://img.shields.io/badge/ZIO-2.1-0A6FC2">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-5382A1">
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/License-Apache_2.0-blue"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> &nbsp;|&nbsp;
  <a href="#features">Features</a> &nbsp;|&nbsp;
  <a href="docs/guide.md">Guide</a> &nbsp;|&nbsp;
  <a href="docs/api.md">HTTP API</a> &nbsp;|&nbsp;
  <a href="docs/screenshots.md">Screenshots</a> &nbsp;|&nbsp;
  <a href="CHANGELOG.md">Changelog</a>
</p>

<p align="center">
  <img src="docs/screenshots/overview.png" width="900" alt="The z-strawberries dashboard: jobs, workers and server resources at a glance">
</p>

## Why z-strawberries

Background jobs look simple until one is half done when something goes wrong: the card was
charged but the receipt was not sent, an import wrote 4,000 of 10,000 rows, a deploy killed
the worker in the middle of a step. z-strawberries is built around that moment.

- **Stop means revert.** Every HTTP call and SQL query a job makes is recorded with its
  undo. Stopping a running job undoes them, newest first. Interrupting it keeps them.
- **Resume where it failed.** Finished steps are saved with the job, so a retry, or a run
  after a crash, goes on from the step that failed. A card is never charged twice.
- **Nothing is lost.** A job is on disk before the API answers. After a crash the server
  rebuilds its state from its log and carries on.
- **No database to run.** All state lives in an append-only log in one data directory: no
  Redis, no SQL server. For high availability, three nodes replicate it with Raft.
- **One tool, three ways in.** Everything the dashboard does, the command line and the HTTP
  API do too, with clients for Node.js, Python, Ruby and Go.

## Quick start

Requirements: Java 21 and sbt.

```bash
git clone https://github.com/paymaan73/z-strawberries.git && cd z-strawberries
sbt dashboard/fastLinkJS server/run
```

Open **http://localhost:8080** for the dashboard and **http://localhost:8080/docs** for the
API reference. The server starts with demo queues and handlers, so you can try it at once:

```bash
# A job that writes 8 rows, one every 400 ms...
curl -s -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400"}}'

# ...stopped half way: the rows it wrote are deleted again, newest first.
curl -s -X POST localhost:8080/jobs/<id>/stop
```

The same binary is the command line tool:

```bash
z-strawberries watch               # live timeline of every job
z-strawberries jobs --status Failed
z-strawberries retry --queue emails --code smtp_down --yes
```

Docker, packaged releases and cluster mode are in
[Deployment](docs/deployment.md#deployment); each [release](https://github.com/paymaan73/z-strawberries/releases)
ships a ready-to-run zip. Without API keys the server is open, which is fine on a laptop;
turn them on before you share it ([Security](docs/deployment.md#security)).

## A handler

```scala
val chargeCard = JobHandler("charge_card", ctx =>
  for
    amount <- ctx.param("amount")
    charge <- ctx.http(s"charge $amount")(payments.charge(amount))(id => payments.refund(id))
    _      <- ctx.step("receipt")(receipts.send(charge))
  yield ()
)
```

`ctx.http` and `ctx.sql` run an effect, record it in the job's timeline and keep its undo.
`ctx.step` saves a finished step, so a retry skips it. Handlers can also be written in
JavaScript, Python or Ruby from the dashboard, or stay in your own app behind the built-in
`webhook` handler. See [Handlers](docs/handlers.md).

## Features

**Run jobs**

| | |
|---|---|
| **Queues and partitions** | Bounded or unbounded queues; when full, the caller waits (`BackPressure`), the new job is refused (`Dropping`) or the oldest waiting job goes (`Sliding`). Each queue has N lanes: jobs with the same key run in order, different keys in parallel. |
| **Rate and memory limits** | At most N jobs start in any M seconds, over all lanes. A largest payload, and a memory budget for the waiting jobs, kept with the queue's own strategy. Script workers that use too much memory are stopped. |
| **Scheduling** | After a delay, at a time in any time zone, every N seconds, or on cron, daylight saving included. Reschedule, or run now. |
| **Flows, races and topics** | A parent after its children; two jobs where the first to succeed wins; one published event that becomes a job for every subscriber. |
| **Script workers** | Handlers in JavaScript, Python or Ruby, written and tested in the dashboard and used at once. Off unless `ZSTRAWBERRIES_SCRIPTS=on`. |

**Control and recover**

| | |
|---|---|
| **Stop and revert** | Undo a running job's side effects, newest first, with every undo in its timeline. Or interrupt it and keep them. |
| **Retry rules** | By error code, per queue or per job: retry with backoff, fail at once, or run a fix job first and then retry. Follow-up jobs when a job gives up. |
| **Run again** | One ended job, or every failed job of a queue, handler, error code or batch, after a count of what would run. |
| **Batches** | Every import is a batch: its progress as a whole, its failures run again in one click, and a callback job once every job has ended. |
| **Idempotency** | The same key returns the same job, also under concurrent requests. |
| **Durable writes** | Every new job is fsynced before the API answers, many jobs per fsync (group commit). When the disk falls behind, new jobs get `503` with `Retry-After` instead of piling up in memory; fsync time is a metric. |
| **Backup and restore** | The whole state, or one queue, as one file; restoring makes the server exactly as it was. |

**Operate and integrate**

| | |
|---|---|
| **Dashboard** | Live pages for jobs, timelines, side effects, schedules, batches, resource use, topics, workers, projects, imports and backups; a console that runs the command line tool; an E Ink theme; works on phones. |
| **Projects** | One organization per server, many projects, each with its own queues, workers, memory, jobs and log. |
| **Cluster** | 3 or 5 nodes with Apache Ratis; every project is its own Raft group with its own leader. Failover takes seconds. |
| **Job resource use** | The jobs that used the most CPU, the script workers with the highest peak memory and the Scala handlers that allocated the most, running or ended, in the dashboard, the API and `z-strawberries top`. Scala handlers are measured per job inside the shared JVM; script workers by their process. |
| **Observability** | Prometheus metrics, Server-Sent Events, `job_id` in every log line, and the server's CPU, memory, threads and disk over time. |
| **HTTP API** | OpenAPI 3.1 with a reference page at `/docs` that can try every call; API keys with rotation. |
| **Move in** | Import a CSV or JSON file (one job per row), or copy waiting, scheduled and retrying jobs from Sidekiq, Bull, Resque or any Redis-based system, reading Redis only. |

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/screenshots/job-stopped-reverted.png" alt="A stopped job with its side effects undone"><br>
      <sub><b>Stop and revert.</b> Every side effect undone, newest first, and the timeline of what happened.</sub></td>
    <td width="50%"><img src="docs/screenshots/batch.png" alt="A batch and its progress"><br>
      <sub><b>Batches.</b> An import followed as a whole, with its callback job once it is done.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/screenshots/jobs-failed.png" alt="Failed jobs"><br>
      <sub><b>Failed jobs.</b> Errors in the list, filters in the address, and all of them run again in one click.</sub></td>
    <td width="50%"><img src="docs/screenshots/workers.png" alt="A script worker in the editor"><br>
      <sub><b>Script workers.</b> A Python, JavaScript or Ruby handler with a time and memory limit, tested before it is saved.</sub></td>
  </tr>
</table>

Every page is in the [screenshot gallery](docs/screenshots.md).

## Performance

One server on an Apple M1 laptop, every job fsynced before its response: **1,000,000 jobs
enqueued in 101 s** (about 9,900 a second), p99 latency 20 ms, 236 MB of memory at rest, and
a full replay of the million jobs in 6.9 s after a restart. A three-node cluster on the same
laptop takes about 3,600 jobs a second with every job on a majority of disks. Details and
tuning are in [Deployment](docs/deployment.md#performance).

## How it works

```
   Dashboard (Laminar)    CLI / Console    Node, Python, Ruby, Go clients
            |                   |                       |
            +-------------------+-----------------------+
                                v
   +--------------------------------------------------------+
   |  HTTP API (zio-http, OpenAPI 3.1), /events, /metrics   |
   +--------------------------------------------------------+
   |  Engine: queues, lanes, workers (fibers), side effects |
   |  and undos, retry rules, schedules, flows, races, hub  |
   +--------------------------------------------------------+
   |  Job store: in-memory state + append-only log          |
   |  group commit, snapshots, compaction, replay           |
   +--------------------------------------------------------+
                                |
             one data directory, or a Raft log per project
```

One JVM process: a log store that keeps all state, an engine that runs jobs on ZIO fibers,
and an HTTP API that also serves the dashboard. See [Architecture](docs/architecture.md) and
[Cluster mode](docs/cluster.md).

## Documentation

| | |
|---|---|
| [Guide](docs/guide.md) | handlers, retries and saved steps, script workers, imports, limits, batches, projects, backups |
| [HTTP API](docs/api.md) | every endpoint, request, status and error |
| [Command line](docs/cli.md) | every command of the `z-strawberries` tool |
| [Handlers](docs/handlers.md) | the job context, side effects and undos, built-in handlers |
| [Clients](docs/clients.md) | Node.js, Python, Ruby and Go, and the `webhook` handler |
| [Migration](docs/migration.md) | copying jobs in from Sidekiq, Bull, Resque or any Redis-based system |
| [Rails](docs/rails.md) | using z-strawberries from a Rails app |
| [Deployment](docs/deployment.md) | configuration, security, Docker, packages, performance |
| [Operations](docs/operations.md) | the data directory, monitoring, delivery guarantees, tuning |
| [Cluster mode](docs/cluster.md) | high availability with Raft, setup, failover |
| [Architecture](docs/architecture.md) | modules, the engine, the log store, how stop and revert work |

## Development

```bash
sbt test                  # every test
sbt dashboard/fastLinkJS  # build the dashboard
sbt server/run            # run on :8080
scripts/demo.sh           # walk through every feature against a running server (needs jq)
```

| Directory | |
|---|---|
| `shared/` | model and API types, compiled for the JVM and for JavaScript |
| `server/` | log store, engine, HTTP API, command line tool, cluster mode |
| `dashboard/` | the Laminar (Scala.js) dashboard |
| `clients/` | Node.js, Python, Ruby and Go clients |
| `loadtest/` | k6 load test |

Built with Scala 3.3 LTS, ZIO 2.1, zio-http, Laminar 17 and Apache Ratis, on Java 21.
Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as
described in [SECURITY.md](SECURITY.md).

## License

z-strawberries is licensed under the [Apache License, Version 2.0](LICENSE). You may use,
change and distribute it, also in commercial products, as that license says.
