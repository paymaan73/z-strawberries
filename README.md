<p align="center">
  <img src="branding/icon-256.png" width="120" alt="z-strawberries">
</p>

<h1 align="center">z-strawberries</h1>

<p align="center">
  <b>Background jobs you can stop, revert and recover, with no database to run.</b><br>
  A Sidekiq-style job manager for Scala 3 and ZIO, with a live dashboard, a CLI and an HTTP API.
</p>

<p align="center">
  <img src="docs/screenshots/overview.png" width="900" alt="z-strawberries dashboard overview">
</p>

z-strawberries keeps all of its state in an append-only log on disk, so there is no Redis or
SQL server to operate: mount one volume and you are done. For high availability, run three
nodes and the log is replicated with Raft. Every HTTP call and SQL query a job makes is
recorded with an undo, so a running job can be stopped and its side effects reverted, newest
first; or interrupted, keeping what it did. Everything you can do in the dashboard you can
also do from the command line and the HTTP API, and clients for Node.js, Python, Ruby and Go
are included.

Built with Scala 3.3 LTS, ZIO 2.1, zio-http, Laminar 17 (Scala.js) and Apache Ratis, on Java 21.

## Contents

- [Why z-strawberries](#why-z-strawberries)
- [Quick start](#quick-start)
- [Your first job](#your-first-job)
- [Features](#features)
- [Screenshots](#screenshots)
- [Guides](#guides)
  - [Writing a handler](#writing-a-handler)
  - [Retries, resuming and idempotency](#retries-resuming-and-idempotency)
  - [Script workers and importing jobs](#script-workers-and-importing-jobs)
  - [Rate limits, memory limits, batches and running jobs again](#rate-limits-memory-limits-batches-and-running-jobs-again)
  - [Copying jobs in from Sidekiq, Bull or another system](#copying-jobs-in-from-sidekiq-bull-or-another-system)
  - [Organization and projects](#organization-and-projects)
  - [Backup and restore](#backup-and-restore)
  - [Console in the dashboard](#console-in-the-dashboard)
- [Architecture](#architecture)
- [Configuration](#configuration)
- [Security](#security)
- [Deployment](#deployment)
- [Clients](#clients)
- [Command line](#command-line)
- [Performance](#performance)
- [Documentation](#documentation)
- [Development](#development)

## Why z-strawberries

Background jobs look simple until a job is half done when something goes wrong. A charge was
made but the email was not sent. An import wrote 4,000 of 10,000 rows. A deploy killed the
worker in the middle of a step. z-strawberries is built around that moment:

- **Every side effect is recorded.** HTTP calls and SQL queries made through the job context
  are tracked with their timing, result and an **undo**.
- **Stop means revert.** Stopping a running job interrupts it and runs the undos, newest
  first (Saga style). Interrupt stops it without reverting, when you want to keep the work.
- **Resume where it failed.** Finished steps are saved with the job. A retry, or a run after
  a crash, skips them, so a card is never charged twice.
- **Nothing is lost on a crash.** Every job is on disk before the API answers `200 OK`, and
  the server rebuilds its state from the log on start.
- **No database to run.** State lives in log segments and snapshots in a data directory,
  like Redis AOF or Kafka.

## Quick start

### Docker

```bash
sbt server/stage dashboard/fastLinkJS     # build on the host (Java 21 and sbt)
docker build -t z-strawberries .
docker run -d --name zs -p 8080:8080 -v zs-data:/data z-strawberries
```

Pushing a version tag (`v*`) also publishes the image to `ghcr.io/paymaan73/z-strawberries` through the Docker workflow.

### From source

Requirements: Java 21 and sbt.

```bash
sbt dashboard/fastLinkJS   # build the dashboard (once)
sbt server/run             # start on http://localhost:8080
```

### Open it

| URL | |
|---|---|
| http://localhost:8080/ | Dashboard |
| http://localhost:8080/docs | API reference with "Try it out" (`/openapi.json` for the raw OpenAPI 3.1 document) |
| http://localhost:8080/metrics | Prometheus metrics |
| http://localhost:8080/events | Live event stream (Server-Sent Events) |

Without API keys the server is open, which is fine on a laptop. Turn keys on before you
share it: see [Security](#security).

## Your first job

The server starts with demo queues and handlers. Enqueue a job that writes 8 rows, one every
400 ms:

```bash
curl -s -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400"}}'
```

Stop it while it runs. The rows it already wrote are deleted again:

```bash
curl -s -X POST localhost:8080/jobs/<id>/stop
```

See what happened, step by step (timeline, side effects and their undos):

```bash
curl -s localhost:8080/jobs/<id>
```

The same from the command line, which ships in the same binary
(`docker exec zs z-strawberries ...` in Docker):

```bash
z-strawberries enqueue imports import_users count=8 delay_ms=400
z-strawberries watch            # live timeline of all jobs (Ctrl+C to stop)
z-strawberries stop 1cf0d6ef    # interrupt and revert; shows what was undone
z-strawberries job 1cf0d6ef     # side effects, timeline, children
```

Or open the dashboard, click **New job**, and watch it on the job page.
`scripts/demo.sh` (needs `jq`) walks through every feature: stop and revert, the 409 on
delete, partitions, the hub, a race, a flow and schedules.

## Features

### Run jobs

| Feature | What you get |
|---|---|
| **Queues** | Bounded or unbounded. When a bounded queue is full: `BackPressure` (the caller waits), `Dropping` (reject the new job with 429) or `Sliding` (drop the oldest waiting job). Per-queue timeout. |
| **Rate limits** | At most N jobs of a queue start in any M seconds, over all its lanes (`100` in `60` for an email provider's limit). Jobs wait their turn in the queue; nothing is dropped. [Guide](#rate-limits-memory-limits-batches-and-running-jobs-again) |
| **Memory limits** | Per queue: a largest payload (bigger ones are refused with 400) and a memory budget for the payloads of its waiting jobs, kept with the queue's own `BackPressure`, `Dropping` or `Sliding` strategy. Per script worker: a run that uses more memory is stopped with the error code `memory_limit`. |
| **Partitions** | Each queue has N lanes. Jobs with the same key (for example `app_id`) run in order, one at a time; different keys run in parallel. A queue can take the key from a payload field. |
| **Scheduling** | After a delay, at a time (`runAt`, or `runAtLocal` in a `timeZone` like `Asia/Tehran`), every N seconds, or on a cron line in any time zone, daylight saving included. Reschedule a job, or run it now; a recurring job then gets one extra run and keeps its schedule. [API](docs/api.md#scheduling-and-time-zones) |
| **Flows** | A parent job with child jobs. The parent runs after all children succeed. If one child fails, the parent fails and the running siblings are stopped and reverted. |
| **Races** | Start two jobs together. The first to succeed wins; the loser is cancelled and reverted. |
| **Hub topics** | Publish one event; every subscriber enqueues its own job in its own queue with its own handler. Topics and subscribers are managed at run time and survive restarts. |
| **Script workers** | Handlers written in JavaScript, Python or Ruby from the dashboard, CLI or API, tested with a payload and used by jobs at once. Off unless `ZSTRAWBERRIES_SCRIPTS=on`. [Guide](#script-workers-and-importing-jobs) |

### Control and recover

| Feature | What you get |
|---|---|
| **Stop and revert** | `POST /jobs/{id}/stop` interrupts the job and undoes its recorded side effects in reverse order. Every undo and its result appear in the timeline. |
| **Interrupt** | `POST /jobs/{id}/interrupt` stops the job and keeps its side effects. |
| **Safe delete** | A running job can not be deleted (`409 Conflict`). Stop or interrupt it first. |
| **Side effect tracking** | `ctx.http(...)` and `ctx.sql(...)` record kind, name, start time, duration, result and undo status. [Handlers](docs/handlers.md) |
| **Retry rules** | By error code, on a queue or on one job: `Retry` (fixed or exponential backoff), `Fail` at once, or `FixThenRetry` (run another job first, then try again). Follow-up jobs when a job gives up. [Guide](#retries-resuming-and-idempotency) |
| **Resume where it failed** | `ctx.step(name)` saves each finished step; a retry or a run after a crash goes on from the step that failed. `ctx.checkpoint` saves any value. |
| **Idempotency** | `idempotencyKey` on enqueue returns the same job for the same key, also under concurrent requests. `ctx.idempotencyKey(step)` gives a stable key for outside APIs. |
| **Run again** | Run an ended job again from the dashboard, CLI (`retry ID`) or API, or many at once: every failed job of a queue, of a handler, with an error code, or of a batch, after a count of what would run (`retry --queue emails --code smtp_down`). Saved steps are kept, so each goes on where it stopped. |
| **Backup and restore** | The whole state, or one queue, as one JSON file. Restoring makes the server exactly as it was; unfinished jobs go on by themselves. [Guide](#backup-and-restore) |

### Operate

| Feature | What you get |
|---|---|
| **Dashboard** | A live web UI (Laminar, Scala.js) for queues, lanes, jobs, timelines, side effects, flows, topics, schedules, projects, script workers, imports and backups. An overview with uptime, busy and idle workers, and CPU, memory, threads and disk over the last 10 minutes. Search and shareable filters, every status explained in a sentence, confirmed Stop, Interrupt and Delete, and a form to enqueue or schedule jobs without writing JSON. Works on phones. |
| **E Ink theme** | Paper and ink, high contrast, flat, no motion. Color only where it means something: green succeeded, red failed, blue running, teal scheduled, ochre waiting. |
| **Command line** | Everything the dashboard does, from a terminal, over SSH or in scripts (`--json`). The same commands run in the dashboard's **Console** page. [Reference](#command-line) |
| **Monitoring** | A timeline for every job, logs annotated with `job_id`, Prometheus metrics at `/metrics`, live events over Server-Sent Events at `/events`, and `GET /system` for resource usage. [Operations](docs/operations.md#health-and-monitoring) |
| **Projects** | One organization per server, many projects. Each project has its own queues, workers, memory, jobs, topics, backups and log. [Guide](#organization-and-projects) |
| **Cluster** | 3 or 5 nodes, multi-Raft (Apache Ratis): every project is its own Raft group with its own leader, spread over the nodes. Every change is on a majority before it is acknowledged; failover takes seconds. [Cluster mode](docs/cluster.md) |
| **Durability** | Append-only log, group commit with one fsync per batch, snapshots, compaction, retention, crash recovery. [Operations](docs/operations.md#delivery-guarantees) |

### Integrate

| Feature | What you get |
|---|---|
| **HTTP API** | JSON over HTTP, described by OpenAPI 3.1 at `/openapi.json` with tags, operation ids for client generators, examples, documented errors and the API key scheme. [API reference](docs/api.md) |
| **API reference page** | `/docs`: every call with its parameters, body fields and responses, samples in curl, JavaScript and Python, and a form to try it on the server. It loads no outside scripts. |
| **Clients** | Dependency-free clients for Node.js, Python, Ruby (Rails) and Go. [Clients](#clients) |
| **Webhook handler** | The built-in `webhook` handler POSTs the payload to your app (and to an `undo_url` on stop), so your job logic stays in your own code. [Rails integration](docs/rails.md) |
| **API keys** | `ZSTRAWBERRIES_API_KEYS`: every API, `/events` and `/metrics` request then needs `Authorization: Bearer <key>`. Several keys at a time, for rotation. [Security](#security) |

### Move in

| Feature | What you get |
|---|---|
| **Import from a file** | One job per row of a CSV or JSON file, with an overview of the file first (rows, columns, how full each column is, duplicates, values that do not look like email addresses), a partition key column, a start time and a period to spread the jobs over. [Guide](#script-workers-and-importing-jobs) |
| **Batches** | Every import (every bulk enqueue) is a batch: its progress as a whole ("1840 of 2000 ended, 12 failed"), its failed jobs run again with one click, and a callback job enqueued once when every job has ended. [Guide](#rate-limits-memory-limits-batches-and-running-jobs-again) |
| **Copy jobs from another system** | Read the Redis of Sidekiq, Bull/BullMQ, Resque or any other job system and copy its waiting, scheduled, retrying and, if you choose, running jobs, with their payloads and run times. Redis is only read; copying again adds only new jobs. [Migration](docs/migration.md) |

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/screenshots/job-stopped-reverted.png" alt="A stopped job"><br>
      <sub><b>After Stop:</b> what happened in one sentence, every side effect undone, newest first.</sub></td>
    <td width="50%"><img src="docs/screenshots/jobs.png" alt="Jobs"><br>
      <sub><b>Jobs:</b> search, filter by queue and status, errors in the list, updated live.</sub></td>
  </tr>
  <tr>
    <td width="50%"><img src="docs/screenshots/workers.png" alt="Script workers"><br>
      <sub><b>Script workers:</b> write a job handler in JavaScript, Python or Ruby, start from a template, test it with a payload and see its output, then save it: jobs use it by name at once.</sub></td>
    <td width="50%"><img src="docs/screenshots/import.png" alt="Import jobs from a file"><br>
      <sub><b>Import from a file:</b> drop a CSV or JSON file, read what is in it (columns, empty cells, repeated rows, bad email addresses), then enqueue one job per row now, at a time, or spread over a period.</sub></td>
  </tr>
</table>

More pages (running jobs, flows, schedules, topics, the console, projects, backups, copying jobs
from another system and the API reference) are in [docs/screenshots.md](docs/screenshots.md).

## Guides

Short overviews with one example each. The linked documents have the full detail.

### Writing a handler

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
`ctx.log` and `ctx.progress` write to the timeline and the dashboard. Handlers and queues are
registered in `server/src/main/scala/zstrawberries/examples/DemoSetup.scala`. See
[docs/handlers.md](docs/handlers.md) for the full job context and the built-in handlers.

### Retries, resuming and idempotency

Each failure has an **error code**: the code from `ctx.fail(code, message)`, `timeout`, or the
exception's class name. Retry rules decide what each code means.

```scala
// Three steps. Each finished step is saved with the job.
val billCustomer = JobHandler("bill_customer", ctx =>
  for
    customer <- ctx.param("customer")
    _        <- ctx.step("find customer")(
                  customers.find(customer).someOrElseZIO(
                    ctx.fail("user_not_found", s"customer $customer does not exist")))
    charge   <- ctx.step("charge")(        // never runs twice for one job
                  ctx.http("charge")(payments.charge(amount, key = ctx.idempotencyKey("charge")))(
                    id => payments.refund(id)))
    _        <- ctx.step("receipt")(mailer.receipt(customer, charge)) // may fail: network_error
  yield ()
)

// What each error code means on this queue.
QueueConfig("billing", None, BackPressure, partitions = 2, maxAttempts = 3, backoffMillis = 500,
  timeoutSeconds = 60, retry = List(
    RetryRule("user_not_found", OnError.FixThenRetry, maxAttempts = Some(3),
      followUp = Some(FollowUp("default", "create_customer"))),       // create it, then retry
    RetryRule("card_declined", OnError.Fail,                           // retrying will not help
      followUp = Some(FollowUp("emails", "send_email", Map("template" -> "payment_failed")))),
    RetryRule("network_error", OnError.Retry, maxAttempts = Some(5),   // every 500 ms
      backoffMillis = Some(500), backoff = Backoff.Fixed)
  ))
```

When `sara` does not exist yet and the receipt service fails once:

1. Attempt 1: `find customer` fails with `user_not_found`. The rule runs `create_customer`
   (it gets the job's payload plus `failed_job_id`, `error_code` and `error`), waits for it,
   then tries again.
2. Attempt 2: `find customer` and `charge` work and are saved; `receipt` fails with
   `network_error`. The rule waits 500 ms.
3. Attempt 3: the saved steps are skipped, `receipt` works. The card was charged once.

Rules can also be set on one job (`retry` in `POST /jobs`, the New job form, or `--retry` on
the command line); a job's own rules are checked first. Without a matching rule, the queue's
`maxAttempts` and `backoffMillis` apply. `ctx.idempotencyKey("charge")` is `<job id>:charge`
in every attempt; send it to outside APIs. An `idempotencyKey` on enqueue makes the enqueue
happen at most once:

```bash
z-strawberries enqueue billing bill_customer customer=sara amount=42.00 \
  --idempotency-key order-1001 \
  --retry "user_not_found=fix:default/create_customer:3;card_declined=fail;*=retry:5"
```

Rule fields, follow-up payloads and idempotency keys:
[docs/api.md](docs/api.md#retries-saved-progress-and-idempotency).

### Script workers and importing jobs

A job handler does not have to be in the server's code. Write it as a script in the dashboard
(**Workers**), the command line or the API, in JavaScript (`node`), Python (`python3`) or
Ruby (`ruby`):

```python
# send_welcome.py: one welcome email per job
import json, os, sys
p = json.load(sys.stdin)                    # the job's payload
if not p.get("email"):
    print("error_code: no_email")           # retry rules can match this code
    sys.exit(1)
print(f"sending to {p['email']} with key {os.environ.get('EMAIL_API_KEY', '-')[:4]}...")
print("progress: 100")
```

```bash
z-strawberries script create send-welcome --file send_welcome.py --description "Welcome email"
z-strawberries script test send-welcome name=Sara email=sara@example.com
z-strawberries enqueue emails send-welcome name=Sara email=sara@example.com
```

The script gets the payload as JSON on stdin (and in `$ZS_PAYLOAD`), with `$ZS_JOB_ID`,
`$ZS_QUEUE`, `$ZS_ATTEMPT` and `$ZS_CHECKPOINTS`, and the server's own environment (for API
keys). It talks back with lines on stdout: `progress: N`, `checkpoint: key=value` (a retry
gets them back) and `error_code: CODE`; every other line goes to the job's timeline. Exit
code 0 is success. Stopping the job, or its timeout, kills the process. Scripts are stored in
the project's log, replicated in a cluster and part of a backup.

Scripts run code that API callers send, so the server runs them only with
`ZSTRAWBERRIES_SCRIPTS=on`. The programs are `node`, `python3` and `ruby` on the server's
`PATH` (or `ZSTRAWBERRIES_NODE`, `ZSTRAWBERRIES_PYTHON`, `ZSTRAWBERRIES_RUBY`). See
[docs/operations.md](docs/operations.md#script-workers) for hardening and a Docker image with
the languages.

**Import.** Send a job to everyone in a CSV or JSON file, one job per row. Without `--yes`
the command only shows an overview of the file and what it would do:

```bash
z-strawberries import people.csv --queue emails --handler send-welcome --spread 3600 --once welcome-dec
# CSV file: 2000 rows, 3 columns, 1 duplicate
# COLUMN  FILLED     DISTINCT  SAMPLES
# name    2000/2000  1987      Sara, Ali, Mina
# email   1998/2000  1997      sara@example.com, ali@example.com, ...
# warning: 2 rows have no email
# 2000 jobs into emails, handler send-welcome, starting now, spread over 3600 s (about 33.3 a minute), once (keys welcome-dec-N).
z-strawberries import people.csv --queue emails --handler send-welcome --spread 3600 --once welcome-dec --yes
```

`--at "2026-12-31 09:00"` or `--delay SEC` start later; `--key-field` takes each job's
partition key from a column; `--once PREFIX` makes a repeated import add nothing. The
dashboard's **Import** page does the same with a dropped file, and `POST /jobs/bulk` from the
API. The script and bulk endpoints are in [docs/api.md](docs/api.md#script-workers-and-bulk-enqueue).

### Rate limits, memory limits, batches and running jobs again

A campaign of 2000 emails, sent no faster than the provider allows, followed as a whole, with
the failures run again and a report when it is over:

```bash
# At most 100 jobs a minute; payloads up to 64 KB; waiting jobs use at most 256 MB.
z-strawberries queue add campaign --partitions 8 --rate 100/60 --max-payload-kb 64 --memory-mb 256 \
  --strategy BackPressure

# One batch, with a callback when every job has ended.
z-strawberries import people.csv --queue campaign --handler send-welcome --on-complete reports/campaign_report --yes
# enqueued 2000 jobs
# batch batch-3f9a1c2e; follow it with: z-strawberries batch batch-3f9a1c2e

z-strawberries batch batch-3f9a1c2e
# progress   1840 of 2000 ended (92%): 1828 succeeded, 12 did not
# when done  campaign_report in reports (not yet)

z-strawberries batch retry batch-3f9a1c2e              # the 12 run again
z-strawberries retry --queue campaign --code smtp_down  # counts them; add --yes to run them
```

- **Rate limit.** `rateLimit: {"jobs": 100, "perSeconds": 60}` on a queue. A token bucket
  shared by the queue's lanes: up to `jobs` start at once, then they start evenly. The limit
  is on starts, not on how long jobs run.
- **Memory.** `maxPayloadKb` refuses a bigger payload (`400`, before anything is stored).
  `memoryMb` is a budget for the payloads of the waiting jobs, measured as the size of their
  JSON. When it is used up, the queue's strategy decides: `BackPressure` makes the caller
  wait, `Dropping` drops the new job (`429`), `Sliding` drops the oldest waiting jobs. The
  use is in `GET /queues` (`waitingBytes`), the dashboard and the metric
  `zstrawberries_queue_waiting_bytes`. A script worker's `memoryMb` stops a run whose memory
  (with the programs it started) goes over it, on Linux and macOS alike.
- **Batches.** `POST /jobs/bulk` (and every import) answers with a `batchId`. A batch needs
  no setup and is not stored on its own: every job carries its batch. `onComplete` is enqueued
  once, with `batch_id`, `batch_total`, `batch_succeeded` and `batch_failed` in its payload,
  also when the batch ended while the server was down. The same `idempotencyPrefix` is the
  same batch.
- **Running jobs again.** `POST /jobs/{id}/retry`, `POST /jobs/retry` with filters and
  `dryRun`, or `POST /batches/{id}/retry`. A job runs from its first attempt again and keeps
  its saved steps. Recurring jobs are skipped: they run again by their schedule.

### Copying jobs in from Sidekiq, Bull or another system

Moving from another job system does not mean losing what is in its queues. Read its Redis,
check what would be copied and where, then copy:

```bash
z-strawberries migrate redis://localhost:6379/0 --from sidekiq
# sidekiq layout at localhost:6379/0, Redis 7.2.4: 64 jobs
# SOURCE         TYPE  STATE      KEYS  JOBS  NOT JOBS
# queue:{queue}  list  Waiting    2     48    0
# schedule       zset  Scheduled  1     12    0
# retry          zset  Retry      1     3     0
# *:work         hash  Active     1     1     0
# QUEUE    WAITING  SCHEDULED  RETRY  ACTIVE  GOES TO
# default  8        0          3      0       default
# mailers  40       12         0      1       (not here: map it with --queues)
z-strawberries migrate redis://localhost:6379/0 --from sidekiq --queues mailers=emails --yes
```

Sidekiq (with ActiveJob), Bull/BullMQ and Resque are ready-made layouts. For any other
system, write a short JSON layout and pass `--from my-layout.json`, or use the layout editor
in the dashboard (**New job** > **Copy jobs from Sidekiq, Bull or another system**). Redis is
only read, and each job is copied once (`<layout>:<queue>:<id>` is its idempotency key). Jobs
the old system runs right now are left out unless you choose them. Stop the old system's
workers for the queues you copied. The layout reference, the API and the limits are in
[docs/migration.md](docs/migration.md).

### Organization and projects

A server belongs to one organization, set when the image is built or the server starts
(`ZSTRAWBERRIES_ORG`, `ZSTRAWBERRIES_ORG_TITLE`); it can not be changed from the API or the
dashboard. The organization has projects. Every project has its own queues, workers, memory,
jobs, topics, backups and log (`<data dir>/projects/<name>`). The job handlers are the
server's code and every project can use them. The built-in project `default` has the queues
the code sets up; create the others at run time:

```bash
z-strawberries org                                   # the organization and its projects
z-strawberries project create shop --title "Web shop" --queues "emails:4:3,billing:2:5"
z-strawberries --project shop queue add reports --partitions 2 --timeout 900
z-strawberries --project shop enqueue emails send_email to=a@b.c
z-strawberries project delete shop --yes             # with its jobs, topics and log
```

Every call goes to one project: `GET /projects/shop/jobs`, or `GET /jobs` with the header
`X-Project: shop`; without either, to `default`. `--project` (or `$ZSTRAWBERRIES_PROJECT`)
does it for the command line and `X-Project` for the clients. In the dashboard, the project
picker in the header switches every page, and the **Manage** page creates, changes and
removes projects. API: [docs/api.md](docs/api.md#organization-and-projects).

### Backup and restore

A backup is one JSON file with everything the server knows, or one queue's part of it: every
job in any status (with payload, attempts, retry rules, saved steps and idempotency key), its
timeline and side effects, and for the whole server the hub topics.

```bash
z-strawberries backup --out backup.json                   # the whole server
z-strawberries backup --queue billing --out billing.json
z-strawberries restore backup.json --yes                  # the whole server, as in the file
z-strawberries restore backup.json --queue billing --yes  # one queue of a full backup
curl -o backup.json localhost:8080/backup                 # the same over HTTP
curl -X POST localhost:8080/restore -H 'Content-Type: application/json' --data-binary @backup.json
```

A restore makes the server (or the queue) exactly as it was. The jobs there now are removed
(running ones are interrupted and keep their side effects), the backup's jobs are stored as
they were, and unfinished jobs go on by themselves, as after a restart: running ones after
their last saved step. Nothing changes if the backup does not fit (`400`). Only one restore
runs at a time. A restore does not touch your application's own database, so handlers that
may run twice should be idempotent.

The dashboard's **Backup** page shows every queue as a tile with its jobs by status, lists
the backups downloaded in this browser (only their summary is kept, never the file), and
before a restore compares each queue in the file with the server now and says what the
restore will do. Backup and restore work in single-server mode; a cluster already keeps a
copy on every node. Request bodies are limited to `ZSTRAWBERRIES_MAX_BODY_MB` (default 256).
Details: [docs/api.md](docs/api.md#backup-and-restore). For a file-level copy of the data
directory, see [docs/operations.md](docs/operations.md#the-data-directory).

### Console in the dashboard

The **Console** page runs the command line tool's commands in the browser, on the server:
`jobs --status Failed`, `enqueue billing bill_customer customer=sara amount=42.00`,
`reschedule 1cf0d6ef --cron "0 9 * * *" --tz Asia/Tehran` or `watch`. Quotes work like in a
shell. Up and down walk the history, Tab completes a command, a job id in the output runs
`job ID`, Ctrl+C stops `watch`, and `clear` or Ctrl+L empties the screen. Only the tool's
commands run (there is no shell), they go to the server itself (`--url` is ignored), and the
console is behind the same API key check as the rest of the API. Scripts can use it too:

```bash
curl -X POST localhost:8080/console -H 'Content-Type: application/json' \
  -d '{"line": "jobs --status Failed --limit 5"}'
# {"output": "ID        QUEUE ...", "exitCode": 0}
```

## Architecture

z-strawberries is one JVM process with three parts: a **log store** that keeps all state, an
**engine** that runs jobs, and an **HTTP API** that also serves the dashboard. The command
line tool and the clients talk to the HTTP API.

```
   Dashboard (Laminar)    CLI / Console    Node, Python, Ruby, Go clients
            |                   |                       |
            +-------------------+-----------------------+
                                |
                                v
   +--------------------------------------------------------+
   |  HTTP API (zio-http, OpenAPI 3.1), /events, /metrics    |
   +--------------------------------------------------------+
   |  Engine: queues, lanes, workers (fibers), side effects |
   |  and undos, retry rules, schedules, flows, races, hub  |
   +--------------------------------------------------------+
   |  Job store: in-memory state + append-only log          |
   |  group commit, snapshots, compaction, replay           |
   +--------------------------------------------------------+
                                |
                 data directory (one volume)
                 or Raft log per project (cluster)
```

In a cluster, every project is its own Raft group with its own leader; only the leader runs
that project's jobs, and any node answers or forwards. See
[docs/architecture.md](docs/architecture.md) and [docs/cluster.md](docs/cluster.md).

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
[docs/operations.md](docs/operations.md#configuration).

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

Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md). More in
[docs/operations.md](docs/operations.md#authentication).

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
restarts and limits: [docs/cluster.md](docs/cluster.md).

## Clients

z-strawberries is a plain JSON-over-HTTP service, so any language can enqueue, inspect, stop
and delete jobs. The included clients have no third-party dependencies:

| Language | File | Requires |
|---|---|---|
| Node.js | `clients/node/z-strawberries.mjs` (or `npm install ./clients/node`) | Node.js 18+ (built-in `fetch`); also Deno, Bun and browsers |
| Python | `clients/python/z_strawberries.py` | Python 3.8+, standard library only |
| Ruby | `clients/ruby/z_strawberries.rb` | standard library only; see [docs/rails.md](docs/rails.md) |
| Go | `github.com/paymaan73/z-strawberries/clients/go` | standard library only |

For anything else, call the [HTTP API](docs/api.md) or generate a client from
`/openapi.json`. There are two ways to integrate:

1. **Enqueue and manage jobs over HTTP.** The job logic runs in z-strawberries handlers.
2. **Keep the job logic in your own app.** The built-in `webhook` handler POSTs the payload
   (plus `job_id`) to a URL in your app, and to an `undo_url` if the job is stopped. Any 2xx
   answer means done; anything else fails the attempt and the retry rules decide.

```python
import os
from z_strawberries import Client, Conflict   # clients/python/z_strawberries.py

zs = Client("http://localhost:8080", api_key=os.environ["ZSTRAWBERRIES_API_KEY"])

job = zs.enqueue("emails", "send_email", {"to": user.email, "app_id": app.id})
zs.enqueue("default", "heartbeat", cron="0 9 * * 1", time_zone="Asia/Tehran")  # Mondays 09:00 Tehran
zs.publish("user_signed_up", {"email": user.email, "app_id": app.id})
zs.stop(job["id"])                     # revert what the job did

try:
    zs.delete(job["id"])
except Conflict:
    pass                               # still running: stop or interrupt it first
```

Every client reads the server URL from `ZSTRAWBERRIES_URL`, the API key from
`ZSTRAWBERRIES_API_KEY` and the project from `ZSTRAWBERRIES_PROJECT` (sent as `X-Project`;
without it, `default`), or takes them as arguments: `api_key:` / `project:` in Ruby,
`api_key=` / `project=` in Python, `{ apiKey, project }` in Node.js, `Client.APIKey` /
`Client.Project` in Go. `for_project("shop")` (`forProject` in Node.js, `ForProject` in Go)
gives a client for another project of the same server. Errors are `Unauthorized` (401),
`NotFound` (404), `Conflict` (409) and `Rejected` (429) in Ruby, Python and Node.js (Node.js:
subclasses of `ZsError` with `status` and `serverMessage`); in Go, `zs.IsUnauthorized(err)`,
`IsNotFound`, `IsConflict` and `IsRejected`. Each client folder has a runnable example
(`example.rb`, `example.py`, `example.mjs`, `example/main.go`).

<details>
<summary>Node.js example and methods</summary>

```js
import { Client, Conflict } from "./z-strawberries.mjs"; // or "z-strawberries-client"

const zs = new Client(); // ZSTRAWBERRIES_URL and ZSTRAWBERRIES_API_KEY, or { baseUrl, apiKey }

const job = await zs.enqueue("emails", "send_email", { to: user.email, app_id: app.id });

// Charge an order at most once; a declined card does not retry, the customer gets an email.
await zs.enqueue("billing", "bill_customer", { customer: order.customerId, amount: order.total }, {
  idempotencyKey: `order-${order.id}`,
  retry: [{ error: "card_declined", action: "Fail",
            followUp: { queue: "emails", handler: "send_email", payload: { template: "payment_failed" } } }],
});

await zs.stop(job.id); // revert what the job did
try {
  await zs.delete(job.id);
} catch (e) {
  if (!(e instanceof Conflict)) throw e; // still running: stop or interrupt it first
}

// Live timeline events until aborted.
for await (const event of zs.events({ job: job.id, signal: AbortSignal.timeout(10_000) })) {
  console.log(event.kind, event.message);
}
```

| Method | HTTP |
|---|---|
| `enqueue(queue, handler, payload, { key, delaySeconds, runAt, runAtLocal, everySeconds, cron, timeZone, idempotencyKey, retry })` | `POST /jobs` |
| `reschedule(id, timing)`, `runNow(id)` | `POST /jobs/{id}/reschedule`, `/run-now` |
| `job(id)`, `jobs({ queue, status, limit })` | `GET /jobs/{id}`, `GET /jobs` |
| `stop(id)`, `interrupt(id)`, `delete(id)` | `POST .../stop`, `.../interrupt`, `DELETE` |
| `publish(topic, payload)`, `topics()` | `POST /topics/{name}/publish`, `GET /topics` |
| `race(a, b)`, `flow(parent, children)` | `POST /races`, `POST /flows` |
| `queues()`, `system()`, `console(line)` | `GET /queues`, `GET /system`, `POST /console` |
| `backup({ queue })`, `restore(backup, { queue })` | `GET /backup`, `POST /restore` |
| `events({ job, signal })` | `GET /events` (an async iterator) |

A webhook endpoint that keeps the job logic in a Node.js app:

```js
app.post("/jobs/sync-user", async (req, res) => {
  const { user_id, job_id } = req.body; // the payload plus "job_id"
  try {
    await crm.push(user_id, { idempotencyKey: job_id });
    res.sendStatus(200);
  } catch (e) {
    res.status(502).send(e.message); // non-2xx = the attempt failed, the retry rules decide
  }
});
```

</details>

<details>
<summary>Ruby (Rails) example</summary>

```ruby
require_relative "lib/z_strawberries"   # clients/ruby/z_strawberries.rb
zs = ZStrawberries::Client.new(ENV.fetch("ZSTRAWBERRIES_URL", "http://localhost:8080"),
                               api_key: ENV["ZSTRAWBERRIES_API_KEY"])

job = zs.enqueue(queue: "emails", handler: "send_email",
                 payload: { to: user.email, app_id: current_app.id })
zs.publish("user_signed_up", { email: user.email, app_id: current_app.id })
zs.stop(job["id"])   # revert what the job did

begin
  zs.delete(job["id"])
rescue ZStrawberries::Conflict
  # still running: stop or interrupt it first
end
```

An initializer, controllers and the webhook handler: [docs/rails.md](docs/rails.md).

</details>

<details>
<summary>Go example</summary>

```go
import zs "github.com/paymaan73/z-strawberries/clients/go"

client := zs.New("http://localhost:8080") // or "" for $ZSTRAWBERRIES_URL
client.APIKey = os.Getenv("ZSTRAWBERRIES_API_KEY") // the default; shown for clarity

job, err := client.Enqueue(ctx, zs.EnqueueRequest{
    Queue:   "emails",
    Handler: "send_email",
    Payload: map[string]string{"to": "user@example.com", "app_id": "7"},
})

details, err := client.Job(ctx, job.ID)  // job, timeline, side effects, children
_, err = client.Stop(ctx, job.ID)        // revert what the job did

if err := client.Delete(ctx, job.ID); zs.IsConflict(err) {
    // still running: stop or interrupt it first
}
```

</details>

<details>
<summary>Any other language</summary>

```bash
curl -X POST http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $ZSTRAWBERRIES_API_KEY" \
  -d '{"queue":"emails","handler":"send_email","payload":{"to":"a@b.c","app_id":"7"}}'
```

</details>

## Command line

The server binary is also the command line tool. Without arguments (or with `serve`) it
starts the server; with a command it calls the HTTP API.

```bash
z-strawberries jobs --status Running        # newest jobs, filtered
z-strawberries job 1cf0d6ef                 # one job: side effects, timeline, children
z-strawberries watch 1cf0d6ef               # live timeline (Ctrl+C to stop); no id = all jobs
z-strawberries enqueue reports slow_report --cron "0 9 * * 1" --tz Asia/Tehran
z-strawberries reschedule 3f2a --at "2026-12-31 18:00" --tz Europe/Berlin
z-strawberries run-now 3f2a                 # a recurring job keeps its schedule
z-strawberries stop 1cf0d6ef                # interrupt and revert; shows what was undone
z-strawberries interrupt 1cf0d6ef           # interrupt and keep its side effects
z-strawberries delete 1cf0d6ef              # refused while the job runs (exit code 1)
z-strawberries retry 1cf0d6ef               # run an ended job again
z-strawberries retry --queue emails --code smtp_down --yes   # many at once (without --yes: count)
z-strawberries batches                      # imports and bulk enqueues with their progress
z-strawberries queues                       # lanes, running, waiting, counts
z-strawberries system                       # uptime, workers, CPU, memory, threads, disk
z-strawberries topic create order_paid --description "An order was paid"
z-strawberries subscribe order_paid receipt emails send_email template=receipt
z-strawberries publish order_paid order=1001 email=a@b.c
z-strawberries scheduled
z-strawberries help                         # every command and option
```

```
$ z-strawberries watch
watching all jobs (Ctrl+C to stop)
14:06:23.740  35f94a98  Enqueued           queue emails, key 7
14:06:23.741  35f94a98  Started            send_email in emails
14:06:23.746  35f94a98  SideEffectStarted  #1 http SMTP send to a@b.c
14:06:23.859  35f94a98  SideEffectFinished #1 http SMTP send to a@b.c: ok in 113 ms
14:06:23.860  35f94a98  Succeeded          after 1 attempt
```

- A job id can be shortened to its first characters, as `jobs` shows them.
- `--json` prints the server's raw answer for scripts. Exit codes are 0 (ok), 1 (the server
  refused, e.g. 404 or 409) and 2 (bad command line).
- The server is `ZSTRAWBERRIES_URL` (default `http://localhost:8080`, or `--url`), the key
  `ZSTRAWBERRIES_API_KEY`. On the server itself the tool picks up the server's own API key,
  so `docker exec zs z-strawberries jobs` works as is.
- `--project NAME` (or `ZSTRAWBERRIES_PROJECT`) picks the project.
- `z-strawberries help` prints the full reference, including projects, script workers,
  import, migrate, backup and topics.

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
[docs/operations.md](docs/operations.md#performance-and-tuning) for tuning and `loadtest/`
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

## Documentation

| Document | Contents |
|---|---|
| [Architecture](docs/architecture.md) | modules, the engine, the log store, how stop and revert work |
| [HTTP API](docs/api.md) | every endpoint, request, status and error |
| [Handlers](docs/handlers.md) | writing jobs, the job context, side effects and undos, built-in handlers |
| [Operations](docs/operations.md) | configuration, authentication, Docker, data directory, monitoring, tuning, script workers |
| [Cluster mode](docs/cluster.md) | high availability with Raft, setup, Docker Compose, failover, limits |
| [Screenshots](docs/screenshots.md) | every page of the dashboard |
| [Migration](docs/migration.md) | copying jobs in from Sidekiq, Bull, Resque or any Redis-based system; layout reference |
| [Rails integration](docs/rails.md) | the Ruby client and the webhook handler |
| [Changelog](CHANGELOG.md) | what changed in each release |

## Development

Requirements: Java 21, sbt 1.11.

```bash
sbt test                  # all tests
sbt dashboard/fastLinkJS  # compile the dashboard
sbt server/run            # run locally on :8080
scripts/demo.sh           # exercise every feature against the running server (needs jq)
```

```
shared/      model and API types, compiled for the JVM and for JavaScript
server/      log store, engine (queues, workers, retry policies, saved steps, revert, hub,
             race, schedule, flows), HTTP API, command line tool and console, cluster mode (Raft)
dashboard/   Laminar dashboard (Scala.js), including the Console page
clients/     Ruby, Python, Node.js and Go clients
loadtest/    k6 load test
scripts/     demo script
docs/        documentation
```

Contributions are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines and the pull
request process. Report security issues as described in [SECURITY.md](SECURITY.md).
