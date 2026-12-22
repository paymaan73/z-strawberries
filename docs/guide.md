# Guide

How to use z-strawberries, feature by feature. The [README](../README.md) has the overview
and the quick start; the [HTTP API](api.md) has every endpoint.

## Contents

- [Your first job](#your-first-job)
- [Writing a handler](#writing-a-handler)
- [Retries, resuming and idempotency](#retries-resuming-and-idempotency)
- [Script workers and importing jobs](#script-workers-and-importing-jobs)
- [Rate limits, memory limits, batches and running jobs again](#rate-limits-memory-limits-batches-and-running-jobs-again)
- [Copying jobs in from Sidekiq, Bull or another system](#copying-jobs-in-from-sidekiq-bull-or-another-system)
- [Jobs run by your application: external queues](#jobs-run-by-your-application-external-queues)
- [Organization and projects](#organization-and-projects)
- [Backup and restore](#backup-and-restore)
- [Console in the dashboard](#console-in-the-dashboard)
- [Failed jobs and error groups](#failed-jobs-and-error-groups)

## Your first job

The server starts with demo queues and handlers. Enqueue a job that writes 8 rows, one every
400 ms:

```bash
curl -s -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"queue":"imports","handler":"import_users","payload":{"count":"8","delay_ms":"400"}}'
```

Stop it while it runs. The rows it already wrote are deleted again (and if you run it again,
it writes every row again, because the steps of the stopped run were undone):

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
`ctx.log` and `ctx.progress` write to the timeline and the dashboard. Handlers and queues are
registered in `server/src/main/scala/zstrawberries/examples/DemoSetup.scala`. See
[docs/handlers.md](handlers.md) for the full job context and the built-in handlers.

## Retries, resuming and idempotency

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
[docs/api.md](api.md#retries-saved-progress-and-idempotency).

## Script workers and importing jobs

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
gets them back) and `error_code: CODE`; every other line goes to the job's timeline. Python
and Ruby scripts run unbuffered, so progress shows while the script runs; in JavaScript use
`console.log`, which writes at once. Exit code 0 is success. Stopping the job, or its timeout, kills the process. Scripts are stored in
the project's log, replicated in a cluster and part of a backup.

Scripts run code that API callers send, so the server runs them only with
`ZSTRAWBERRIES_SCRIPTS=on`. The programs are `node`, `python3` and `ruby` on the server's
`PATH` (or `ZSTRAWBERRIES_NODE`, `ZSTRAWBERRIES_PYTHON`, `ZSTRAWBERRIES_RUBY`). See
[docs/operations.md](operations.md#script-workers) for hardening and a Docker image with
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
API. The script and bulk endpoints are in [docs/api.md](api.md#script-workers-and-bulk-enqueue).

## Rate limits, memory limits, batches and running jobs again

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

- **Rate limit.** `rateLimit: {"jobs": 100, "perSeconds": 60}` on a queue, shared by the
  queue's lanes: in any 60 seconds, wherever the window starts, at most 100 jobs start. Up to
  100 start at once; the next one waits until the first of them is 60 seconds old. The limit
  is on starts, not on how long jobs run; a retry is a start too. Jobs held back count as waiting, and the queue
  card (and `heldByRate` in `GET /queues`) says how many the limit holds.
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
  its saved steps, except a stopped job: stopping undid its side effects, so it does those
  steps again. Recurring jobs are skipped: they run again by their schedule.

## Copying jobs in from Sidekiq, Bull or another system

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
[docs/migration.md](migration.md).

## Jobs run by your application: external queues

The handlers above run inside the server. When the job's code lives in your application (a
Rails app's Active Job classes, a Node, Python or PHP app), make its queue external: the
server keeps the jobs and decides when each may start, and your application's workers lease
them over HTTP, run them, and report back.

```bash
z-strawberries --project shop queue update mailers --external true
z-strawberries key create rails-workers --grants worker:shop     # the workers' key
z-strawberries --project shop enqueue mailers SendWelcomeEmailJob user_id=42
z-strawberries --project shop workers                             # who leases, what it holds
```

A worker calls `POST /workers/lease` (it waits up to 30 s for a job), sends a heartbeat while
it runs one, and calls `complete` or `fail`. A leased job is `Running` like any other: it is
on the Busy page with the worker's name, its timeout and retry rules apply, stop and
interrupt reach the worker through its heartbeat, and a worker that dies loses its lease,
so the attempt fails with `LeaseExpired` and is retried. [workers.md](workers.md) has the
protocol and an example worker loop.

## Organization and projects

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
picker in the sidebar switches every page, and the **Manage** page creates, changes and
removes projects. API: [docs/api.md](api.md#organization-and-projects).

## Backup and restore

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
Details: [docs/api.md](api.md#backup-and-restore). For a file-level copy of the data
directory, see [docs/operations.md](operations.md#the-data-directory).

## Console in the dashboard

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

## Failed jobs and error groups

Every failed attempt lands in an error group of its job kind, error class and message
without ids and numbers ([errors.md](errors.md)). Open the Errors page (or run
`z-strawberries errors`) to see what fails most and since when, read the backtrace, and
resolve the group once the fix is deployed: if it fails again it opens again and a
`NewError` alert says so.

A handler gives its failure a class and a message with `JobError(code, message)`. A Rails
app behind the `webhook` handler answers a JSON body with `error_class`, `error`,
`backtrace`, `retry` and `service` ([rails.md](rails.md)); `retry: false` ends the job at
once, and `service` counts the failure for that service's circuit breaker instead of the
app's host ([circuit-breaker.md](circuit-breaker.md)). Sign the webhook calls with a
project secret so the app can check they come from z-strawberries.

