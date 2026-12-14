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
  <img src="docs/screenshots/overview.png" width="900" alt="z-strawberries dashboard">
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
| **Organization and projects** | A server belongs to one organization, fixed when the image is built or the server starts (`ZSTRAWBERRIES_ORG`). The organization has projects, created, changed and removed at run time from the dashboard, the API or the command line. Every project is isolated: its own queues, workers, memory, jobs, topics, backups and log. Pick the project with `/projects/<name>/...`, the `X-Project` header, `--project`, or the dashboard's project picker. |
| **Script workers** | Write a job handler in JavaScript, Python or Ruby in the dashboard, the command line or the API, test it with a payload, and save it: jobs, topics and retry rules use it at once, like handlers in the server's code. The script reads the payload on stdin and reports progress, checkpoints and error codes on stdout; stop and timeouts kill it. Stored in the project's log, replicated in a cluster, part of a backup. Off unless the server runs with `ZSTRAWBERRIES_SCRIPTS=on`. |
| **Import from a file** | Turn a CSV or JSON file into one job per row (send a welcome email to 2,000 people): an overview first (rows, columns, how full each column is, duplicates, values that do not look like email addresses), then pick the queue, the handler, a partition key column, a start time and a period to spread the jobs over. With a key prefix, importing the same file again adds nothing. |
| **Queues** | Bounded or unbounded queues. When a bounded queue is full: `BackPressure` (the caller waits), `Dropping` (reject the new job with 429) or `Sliding` (drop the oldest waiting job). |
| **Partitions** | Each queue has N lanes. Jobs with the same key (for example `app_id`) run in order, one at a time; different keys run in parallel. A queue can take the key from a payload field automatically. |
| **Stop and revert** | `POST /jobs/{id}/stop` interrupts the job and undoes its recorded side effects in reverse order. Every undo and its result appear in the timeline. |
| **Interrupt** | `POST /jobs/{id}/interrupt` stops the job and keeps its side effects. |
| **Safe delete** | A running job can not be deleted (`409 Conflict`). Stop or interrupt it first. |
| **Side effect tracking** | `ctx.http(...)` and `ctx.sql(...)` record kind, name, start time, duration, result and undo status. |
| **Hub topics** | Publish one event to a topic; every subscriber enqueues its own job (fan-out), each in its own queue with its own handler. Create, change and remove topics and subscribers at run time from the dashboard, the API or the command line; changes are stored and survive restarts. |
| **Races** | Start two jobs together. The first to succeed wins; the loser is cancelled and reverted. |
| **Scheduling** | Run after a delay, at a point in time (`runAt`, or `runAtLocal` on the wall clock of a `timeZone` like `Asia/Tehran`), every N seconds, or on a cron expression in any time zone (daylight saving is followed). Reschedule a scheduled job to a new time, or run it now; a recurring job then gets one extra run and keeps its schedule. |
| **Flows** | A parent job with child jobs. The parent runs after all children succeed. If one child fails, the parent fails and the running siblings are stopped and reverted. |
| **Retry policies** | Rules by error code, on a queue or on one job: `Retry` (attempts, fixed or exponential backoff), `Fail` at once, or `FixThenRetry`: run another job first (create the missing user), then try again. A follow-up job can be enqueued when a job gives up (email the customer). Without a rule: the queue's max attempts and backoff. Per-queue timeout. |
| **Resume where it failed** | `ctx.step(name)` saves each finished step with the job. A retry, or a run after a crash or restart, skips the saved steps and goes on from the one that failed, so a card is never charged twice. `ctx.checkpoint` saves any value (rows imported so far). |
| **Idempotency** | `idempotencyKey` on enqueue: the same key returns the same job, also under concurrent requests. `ctx.idempotencyKey(step)` gives a stable key per job and step for outside APIs (an `Idempotency-Key` header). Fix and follow-up jobs are idempotent too. |
| **Monitoring** | A timeline for every job from enqueue to finish, logs annotated with `job_id`, Prometheus metrics at `/metrics`, live events over Server-Sent Events at `/events`. |
| **Command line** | `z-strawberries jobs`, `job`, `watch` (live timeline), `enqueue`, `import` (a CSV or JSON file), `scripts`, `script create/test`, `stop`, `interrupt`, `delete`, `reschedule`, `run-now`, `queues`, `system` (resources and workers), `topics`, `topic`, `subscribe`, `unsubscribe`, `publish`, `scheduled`: everything the dashboard does, from a terminal or a script (`--json`). Enqueue with `--idempotency-key` and `--retry` rules. The same commands run in the dashboard's Console. |
| **Console** | A terminal in the dashboard: type the command line tool's commands (`jobs --status Failed`, `enqueue ...`, `reschedule ...`, `watch`) and get the same output. Only the tool's commands run, never a shell; history, Tab completion, and job ids you can click. Also `POST /console` for scripts. |
| **Dashboard** | An E Ink look: paper and ink, high contrast, flat, no motion; color only where it means something (green succeeded, red failed, blue running, teal scheduled, ochre waiting). A live web UI (Laminar, Scala.js) for queues, lanes, jobs, timelines, side effects, flows, topics and schedules. An overview of the server: uptime, workers busy and idle, and resource usage (CPU, memory, threads, disk) with charts of the last 10 minutes. Search and shareable filters, every status explained in a sentence, confirmed Stop, Interrupt and Delete, a form to enqueue or schedule jobs without writing JSON (with retry rules and an idempotency key). Each job shows its retry rules, the rule that matched its last error and its saved progress. A Console page runs the command line tool in the browser. |
| **HTTP API** | JSON API described by OpenAPI 3.1 (`/openapi.json`): tags, operation ids for client generators, examples, documented errors and the API key scheme. An API reference at `/docs` with no outside scripts: every call with its parameters, body fields and responses, samples in curl, JavaScript and Python, and a form to try it on the server. |
| **API keys** | Set `ZSTRAWBERRIES_API_KEYS` and every API, `/events` and `/metrics` request needs `Authorization: Bearer <key>`. The dashboard asks for the key once. Several keys can be active at a time, for rotation. |
| **Backup and restore** | Download the whole state, or one queue, as one JSON file: every job in any status with its payload, attempts, saved steps, timeline and side effects, and the hub topics. Restoring it makes the server (or the queue) exactly as it was; unfinished jobs go on by themselves (running ones after their last saved step). From the dashboard, the command line or the API. |
| **Any language** | JSON over HTTP. Dependency-free clients for Ruby (Rails), Python, Node.js and Go, and a `webhook` handler that keeps your job logic in your own app. |
| **Cluster (HA, multi-master)** | Run 3 or 5 nodes with `ZSTRAWBERRIES_CLUSTER`. Every project is its own Raft group (Apache Ratis, multi-Raft): its own replicated log and memory, and its own leader (master) with the other nodes as followers. Leaders are spread over the nodes, so every node is the master of some projects. Every change is on a majority before it is acknowledged; if a node dies, its projects get new leaders within seconds that finish their jobs. Call any node. |
| **Durability** | Append-only log, group commit with one fsync per batch, snapshots, compaction, retention, crash recovery. |

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/screenshots/job-running.png" alt="A running job"><br>
      <sub><b>A running job:</b> live progress, every SQL insert with its undo pending, Stop or Interrupt.</sub></td>
    <td width="50%"><img src="docs/screenshots/job-stopped-reverted.png" alt="A stopped job"><br>
      <sub><b>After Stop:</b> what happened in one sentence, every side effect undone, newest first.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/screenshots/jobs.png" alt="Jobs"><br>
      <sub><b>Jobs:</b> search, filter by queue and status, errors in the list, updated live.</sub></td>
    <td><img src="docs/screenshots/jobs-failed.png" alt="Failed jobs"><br>
      <sub><b>Failed jobs:</b> one click from the overview; the filter is in the address, so it can be shared.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/screenshots/flow.png" alt="Flow"><br>
      <sub><b>Flows:</b> a parent job, its children, and why it failed.</sub></td>
    <td><img src="docs/screenshots/scheduled.png" alt="Scheduled"><br>
      <sub><b>Scheduled:</b> delayed, recurring and cron jobs in any time zone; reschedule or run now.</sub></td>
  </tr>
  <tr>
    <td><img src="docs/screenshots/enqueue.png" alt="New job"><br>
      <sub><b>New job:</b> pick queue and handler, fill the payload as fields, run now, later, repeated or on cron.</sub></td>
    <td><img src="docs/screenshots/topics.png" alt="Topics"><br>
      <sub><b>Hub topics:</b> add, change and remove subscribers, publish an event, see the jobs it created.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/projects.png" alt="Organization and projects"><br>
      <sub><b>Organization and projects:</b> the organization set at build or start, every project with its jobs and queues, open a project (the picker in the header switches the whole dashboard), change its queues, remove it, or create a new one with its queues.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/workers.png" alt="Script workers"><br>
      <sub><b>Script workers:</b> write a job handler in JavaScript, Python or Ruby, start from a template, test it with a payload and see its output, then save it: jobs use it by name at once.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/import.png" alt="Import jobs from a file"><br>
      <sub><b>Import from a file:</b> drop a CSV or JSON file, read what is in it (columns, empty cells, repeated rows, bad email addresses), then enqueue one job per row now, at a time, or spread over a period.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/backup.png" alt="Backup"><br>
      <sub><b>Backup and restore:</b> pick everything or one queue as tiles and download; drop a backup file to see its jobs by status and history, compare each queue with the server now, read what the restore will do, then restore all of it or one queue.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/console.png" alt="Console"><br>
      <sub><b>Console:</b> the command line tool in the browser; click a job id to open it, watch live events, Ctrl+C to stop.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/job-retry.png" alt="Retry rules and saved progress"><br>
      <sub><b>Retry rules and saved progress:</b> user_not_found ran create_customer and tried again; network_error was retried and resumed at the receipt step, so the card was charged once.</sub></td>
  </tr>
  <tr>
    <td colspan="2"><img src="docs/screenshots/api-docs.png" alt="API reference"><br>
      <sub><b>API reference at /docs:</b> every call with its parameters, body fields and responses, samples in curl, JavaScript and Python, and a form to try it on the server (with an API key and a project). No outside scripts.</sub></td>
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
| http://localhost:8080/docs | API reference, with "Try it out" (`/openapi.json` for the raw OpenAPI 3.1 document) |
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

### Command line

The same binary is also a command line tool. Everything the dashboard does works from a
terminal on the server, over SSH, or in scripts:

```bash
z-strawberries jobs --status Running        # newest jobs, filtered
z-strawberries job 1cf0d6ef                 # one job: side effects, timeline, children
z-strawberries watch 1cf0d6ef               # live timeline (Ctrl+C to stop); no id = all jobs
z-strawberries enqueue imports import_users count=8 delay_ms=400
z-strawberries enqueue reports slow_report --cron "0 9 * * 1" --tz Asia/Tehran
z-strawberries enqueue billing bill_customer customer=sara amount=42.00 \
  --idempotency-key order-1001 --retry "card_declined=fail;network_error=retry:5"
z-strawberries reschedule 3f2a --at "2026-12-31 18:00" --tz Europe/Berlin
z-strawberries run-now 3f2a                 # a recurring job keeps its schedule
z-strawberries stop 1cf0d6ef                # interrupt and revert; shows what was undone
z-strawberries delete 1cf0d6ef              # refused while the job runs (exit code 1)
z-strawberries queues                       # lanes, running, waiting, counts
z-strawberries system                       # uptime, workers, CPU, memory, threads, disk
z-strawberries topics                       # hub topics and their subscribers
z-strawberries topic create order_paid --description "An order was paid"
z-strawberries subscribe order_paid receipt emails send_email template=receipt
z-strawberries unsubscribe order_paid receipt
z-strawberries topic order_paid             # subscribers and the jobs its events created
z-strawberries publish order_paid order=1001 email=a@b.c
z-strawberries scheduled
z-strawberries backup --out backup.json      # everything; --queue billing for one queue
z-strawberries restore backup.json --yes    # exactly as in the backup
z-strawberries help
```

```
$ z-strawberries jobs --status Running
ID        QUEUE    HANDLER       STATUS   PROGRESS  KEY  UPDATED
c1128076  imports  import_users  Running  35%       -    2026-12-14 14:06:05

$ z-strawberries watch
watching all jobs (Ctrl+C to stop)
14:06:23.740  35f94a98  Enqueued           queue emails, key 7
14:06:23.741  35f94a98  Started            send_email in emails
14:06:23.746  35f94a98  SideEffectStarted  #1 http SMTP send to a@b.c
14:06:23.859  35f94a98  SideEffectFinished #1 http SMTP send to a@b.c: ok in 113 ms
14:06:23.860  35f94a98  Succeeded          after 1 attempt(s)
```

- A job id can be shortened to its first characters, as `jobs` shows them.
- `--json` prints the server's raw answer for scripts; exit codes are 0 (ok), 1 (the server
  refused, e.g. 404 or 409) and 2 (bad command line).
- The tool calls the HTTP API: `ZSTRAWBERRIES_URL` (default `http://localhost:8080`) and
  `ZSTRAWBERRIES_API_KEY`. On the server itself it picks up the server's own API key, so in
  Docker it works as is: `docker exec zs z-strawberries jobs`.
- Without arguments (or with `serve`) the binary starts the server, as before.
- The same commands run in the browser on the dashboard's Console page (see below).

### Organization and projects

A server belongs to one organization, set when it is built or started:

```bash
ZSTRAWBERRIES_ORG=acme ZSTRAWBERRIES_ORG_TITLE="Acme Inc" server/target/universal/stage/bin/z-strawberries
```

The organization has projects. Every project has its own queues, workers, memory, jobs,
topics, backups and log (`<data dir>/projects/<name>`); the job handlers are the server's
code and every project can use them. The built-in project `default` has the queues the
code sets up. Create the others at run time:

```bash
z-strawberries org                                   # the organization and its projects
z-strawberries project create shop --title "Web shop" --queues "emails:4:3,billing:2:5"
z-strawberries --project shop queue add reports --partitions 2 --timeout 900
z-strawberries --project shop enqueue emails send_email to=a@b.c
z-strawberries --project shop jobs
z-strawberries project delete shop --yes             # with its jobs, topics and log
```

Every call goes to one project: `GET /projects/shop/jobs`, or `GET /jobs` with the header
`X-Project: shop`; without either, to `default`. `--project` (or `$ZSTRAWBERRIES_PROJECT`)
does it for the command line and `X-Project` for the clients. In the dashboard, the
project picker in the header switches every page; the **Manage** page lists the projects,
creates them with their queues, changes their queues and removes them.

| Call | What it does |
|---|---|
| `GET /org` | the organization, its projects, their queues and job counts (and leaders in a cluster) |
| `GET /projects`, `GET /projects/{name}` | the projects, one project |
| `POST /projects` | create a project with its queues |
| `PUT /projects/{name}` | new title and/or replace its queues (a queue with unfinished jobs stays) |
| `DELETE /projects/{name}?confirm={name}` | remove a project with its jobs, topics and log |

### Script workers and importing jobs

A job handler does not have to be in the server's code. Write it as a script in the
dashboard (**Workers**), the command line or the API, in JavaScript (`node`), Python
(`python3`) or Ruby (`ruby`):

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

The script gets the payload as JSON on stdin (and in `$ZS_PAYLOAD`), with `$ZS_JOB_ID`,
`$ZS_QUEUE`, `$ZS_ATTEMPT` and `$ZS_CHECKPOINTS`, and the server's own environment (for API
keys). It talks back with lines on stdout: `progress: N`, `checkpoint: key=value` (a retry
gets them back) and `error_code: CODE`; every other line goes to the job's timeline. Exit
code 0 is success. Stopping the job, or its timeout, kills the process.

```bash
z-strawberries script create send-welcome --file send_welcome.py --description "Welcome email"
z-strawberries script test send-welcome name=Sara email=sara@example.com
z-strawberries enqueue emails send-welcome name=Sara email=sara@example.com
```

Then send it to everyone in a file, one job per row. Without `--yes` the command shows an
overview of the file and what it would do:

```bash
z-strawberries import people.csv --queue emails --handler send-welcome --spread 3600 --once welcome-dec
# CSV file: 2000 row(s), 3 column(s), 1 duplicate(s)
# COLUMN  FILLED     DISTINCT  SAMPLES
# name    2000/2000  1987      Sara, Ali, Mina
# email   1998/2000  1997      sara@example.com, ali@example.com, ...
# warning: 2 row(s) have no email
# 2000 job(s) into emails, handler send-welcome, starting now, spread over 3600 s (about 33.3 a minute), once (keys welcome-dec-N).
z-strawberries import people.csv --queue emails --handler send-welcome --spread 3600 --once welcome-dec --yes
```

The dashboard's **Import** page does the same with a dropped file: the overview, the first
rows, then the queue, handler, key column, start time and spread. `--at "2026-12-31 09:00"`
or `--delay SEC` start later; `--key-field` takes each job's partition key from a column;
`--once PREFIX` makes a repeated import add nothing.

Scripts run code that API callers send, so the server runs them only with
`ZSTRAWBERRIES_SCRIPTS=on`; turn on API keys too. The programs are `node`, `python3` and `ruby`
on the server's `PATH` (or `ZSTRAWBERRIES_NODE`, `_PYTHON`, `_RUBY`). See
[docs/operations.md](docs/operations.md).

| Call | What it does |
|---|---|
| `GET /scripts` | script workers, whether scripts are on, the languages found |
| `POST /scripts`, `GET/PUT/DELETE /scripts/{name}` | create, read, change, remove a script worker |
| `POST /scripts/{name}/test` | run it once with a payload (or unsaved code) and get its output |
| `POST /jobs/bulk` | one job per payload: now, at a time, or spread over a period |

### Backup and restore

A backup is one JSON file with everything the server knows, or one queue's part of it:
every job in any status (with payload, attempts, retry rules, saved steps and idempotency
key), its timeline and its side effects, and for the whole server the hub topics.

```bash
z-strawberries backup --out backup.json                 # the whole server
z-strawberries backup --queue billing --out billing.json
z-strawberries restore backup.json --yes                # the whole server, as in the file
z-strawberries restore backup.json --queue billing --yes  # only one queue of a full backup
curl -o backup.json localhost:8080/backup               # the same over HTTP
curl -X POST localhost:8080/restore -H 'Content-Type: application/json' --data-binary @backup.json
```

Or use the **Backup** page of the dashboard:

- **Create a backup.** Every queue is a tile with its job count, a bar of its jobs by
  status and its state now (running, unfinished, failed). Pick one, or Everything; the
  summary shows what the file will contain and its name. Backups downloaded in this browser
  are listed (only their summary is kept, never the file).
- **Restore from a backup.** Drop a file (or click to choose one). The page shows the file
  (size, when it was made, server version, whole server or one queue), its jobs, unfinished
  jobs, events, side effects and topics, and a bar of its jobs by status. A table compares
  every queue in the backup with the server now; pick the whole backup or one queue. A
  notice says what the restore will do with the numbers of now (jobs removed, running jobs
  interrupted, jobs brought back, run again and scheduled, topics replaced or kept). Tick
  that you understand, restore, and see the result.

A restore makes the server (or the queue) exactly as it was in the backup:

1. The jobs there now go: waiting ones leave their lanes, scheduled ones stop waiting,
   running ones are interrupted (their side effects stay), and all of them are deleted.
2. The backup's jobs, timelines and side effects are stored as they were; a whole-server
   backup also replaces the topics. Idempotency keys come back too.
3. Unfinished jobs go on by themselves, as after a restart: enqueued ones are back in their
   queue, scheduled ones wait for their time (recurring ones keep their schedule), flow
   parents wait for their children, and jobs that were running are enqueued again and go
   on after their last saved step (`ctx.step`).

Nothing changes if the backup does not fit: jobs of queues this server does not have, or
unfinished jobs of unknown handlers, are refused with `400`. Only one restore runs at a
time. A restore does not touch your application's own database: handlers that may run twice
should be idempotent (see [Retries, resuming and idempotency](#retries-resuming-and-idempotency)).
Backup and restore work in single-server mode; a cluster already keeps a copy on every node.
Request bodies are limited to `ZSTRAWBERRIES_MAX_BODY_MB` (default 256 MB).

### Console in the dashboard

The **Console** page runs the same commands in the browser, on the server: type
`jobs --status Failed`, `enqueue billing bill_customer customer=sara amount=42.00`,
`reschedule 1cf0d6ef --cron "0 9 * * *" --tz Asia/Tehran` or `watch`, without installing
anything. Quotes work like in a shell. Up and down walk the history, Tab completes a
command, a job id in the output runs `job ID`, Ctrl+C stops `watch`, `clear` or Ctrl+L
empties the screen.

Only the tool's commands run (an unknown word is an error, there is no shell) and they go
to the server itself (`--url` is ignored). The console is behind the same API key check as
the rest of the API. Scripts can use it too:

```bash
curl -X POST localhost:8080/console -H 'Content-Type: application/json' \
  -d '{"line": "jobs --status Failed --limit 5"}'
# {"output": "ID        QUEUE ...", "exitCode": 0}
```

### API keys

Without keys the API is open, which is convenient on a laptop; the server logs a warning at
startup. In any shared environment, turn keys on:

```bash
export ZSTRAWBERRIES_API_KEYS="$(openssl rand -hex 32)"   # comma separated; several allowed
sbt server/run
```

Then every request to the API, `/events` and `/metrics` must carry a key:

```bash
curl -s localhost:8080/queues -H "Authorization: Bearer $ZSTRAWBERRIES_API_KEYS"
```

| What | Needs a key |
|---|---|
| `/jobs`, `/queues`, `/handlers`, `/topics`, `/races`, `/flows` | yes |
| `/events` (SSE) and `/metrics` | yes |
| Dashboard files (`/`, `/dashboard.js`, icons) | no; the dashboard asks for the key and keeps it in a `SameSite=Strict` cookie |
| `/docs`, `/openapi.json` | no; the reference page's Try it form sends the key typed in its API key box |

Missing or wrong keys get `401 {"message":"missing or invalid API key"}`. To rotate, add the
new key next to the old one, move the clients over, then remove the old key. Keys can also
come from a file, one per line (`ZSTRAWBERRIES_API_KEYS_FILE`), for example a Docker or
Kubernetes secret. Always serve keys over TLS (for example behind a reverse proxy).

### Cluster

For high availability, run three nodes with the same member list:

```bash
CL="n1=10.0.0.1:9090:8080,n2=10.0.0.2:9090:8080,n3=10.0.0.3:9090:8080"
ZSTRAWBERRIES_CLUSTER=$CL ZSTRAWBERRIES_NODE_ID=n1 server/target/universal/stage/bin/z-strawberries
```

Every project is its own Raft group: each node keeps a full copy of every project's log and
memory, and each project elects its own leader, which alone runs that project's jobs. A
project prefers one node (by its name), so the leaders are spread over the nodes: every node
is the master of some projects and a follower of the others. A list of the projects is
replicated in its own group too, so a project created on any node appears on all of them.
Call any node: it answers, or forwards to the project's leader. `GET /cluster` shows this
node's role and the leader of every project. See [docs/cluster.md](docs/cluster.md).

### Docker

```bash
sbt server/stage dashboard/fastLinkJS
docker build -t z-strawberries \
  --build-arg ZSTRAWBERRIES_ORG=acme --build-arg ZSTRAWBERRIES_ORG_TITLE="Acme Inc" .
docker run -p 8080:8080 -v zs-data:/data \
  -e ZSTRAWBERRIES_API_KEYS="$(openssl rand -hex 32)" z-strawberries
```

The organization is part of the image (`--build-arg`), or set per container with
`-e ZSTRAWBERRIES_ORG=acme`. It can not be changed from the API or the dashboard.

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

## Retries, resuming and idempotency

A job that fails is not just "tried again N times". Each failure has an **error code**, and
rules decide what that code means.

```scala
// The handler: three steps. Each finished step is saved with the job.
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

// The queue: what each error code means.
QueueConfig("billing", None, BackPressure, partitions = 2, maxAttempts = 3, backoffMillis = 500,
  timeoutSeconds = 60, retry = List(
    RetryRule("user_not_found", OnError.FixThenRetry, maxAttempts = Some(3),
      followUp = Some(FollowUp("default", "create_customer"))),       // create it, then retry
    RetryRule("card_declined", OnError.Fail,                           // retrying will not help
      followUp = Some(FollowUp("emails", "send_email", Map("template" -> "payment_failed")))),
    RetryRule("network_error", OnError.Retry, maxAttempts = Some(5),   // try again, every 500 ms
      backoffMillis = Some(500), backoff = Backoff.Fixed)
  ))
```

What happens to `bill_customer customer=sara` when sara does not exist yet and the receipt
service fails once:

1. Attempt 1: `find customer` fails with `user_not_found`. The rule runs `create_customer`
   (it gets the job's payload plus `failed_job_id`, `error_code` and `error`), waits for it,
   then tries again.
2. Attempt 2: `find customer` and `charge` work and are saved; `receipt` fails with
   `network_error`. The rule waits 500 ms.
3. Attempt 3: `find customer` and `charge` are **skipped** (their saved results are used),
   `receipt` works. The card was charged once.

| Rule part | Meaning |
|---|---|
| `error` | The error code to match: the code from `ctx.fail(code, message)`, `timeout`, or the exception's class name (`ConnectException`). `"*"` matches every error. `messageContains` also requires a text in the message. |
| `action` | `Retry`, `Fail` (give up at once) or `FixThenRetry` (run `followUp`, wait for it, then try again). |
| `maxAttempts` | Attempts in total, the first included. Default: the queue's `maxAttempts`. |
| `backoffMillis`, `backoff` | The wait before the next attempt: `Exponential` (doubled each time, at most 1 hour) or `Fixed`. |
| `followUp` | A job (`queue`, `handler`, extra `payload`). For `FixThenRetry` it runs before the next attempt and must use another queue; for `Retry` and `Fail` it is enqueued when the job gives up. |

Rules can be set on a queue (for every job in it) and on one job (`retry` in `POST /jobs`,
the "Retry rules" rows on the New job page, or `--retry` on the command line); a job's own
rules are checked first. Without a matching rule, the queue's `maxAttempts` and
`backoffMillis` apply to every error, as before.

**Saved progress.** `ctx.step(name)(work)` runs `work` once per job and saves its result
(JSON) on the job. `ctx.checkpoint(key, value)` and `ctx.checkpointed(key)` save and read any
value, for example the last imported row. Saved progress is part of the job in the log (and
replicated in a cluster), so after a crash the job is run again from its last saved step;
attempts go on counting. The job page shows the saved steps and the rules that apply, with
the one that matched the last error highlighted.

**Idempotency.** An `idempotencyKey` on `POST /jobs` (or `--idempotency-key`) makes the
enqueue happen at most once: the same key returns the existing job, also when many requests
arrive at the same time. Inside a handler, `ctx.idempotencyKey("charge")` is the same in
every attempt (`<job id>:charge`): send it to outside APIs that support idempotency keys, so
even a crash between a call and its saved step can not repeat the call. Fix and follow-up
jobs get idempotency keys too, so a job run again after a crash does not create them twice.

```bash
curl -X POST localhost:8080/jobs -H 'Content-Type: application/json' -d '{
  "queue": "billing", "handler": "bill_customer",
  "payload": {"customer": "sara", "amount": "42.00", "to": "sara@example.com"},
  "idempotencyKey": "order-1001",
  "retry": [{"error": "network_error", "action": "Retry", "maxAttempts": 5,
             "backoffMillis": 500, "backoff": "Fixed"}]
}'

z-strawberries enqueue billing bill_customer customer=sara amount=42.00 \
  --idempotency-key order-1001 \
  --retry "user_not_found=fix:default/create_customer:3;card_declined=fail;*=retry:5"
```

## Use it from any language

z-strawberries is a plain JSON-over-HTTP service, so any language or framework can enqueue,
inspect, stop and delete jobs: Rails, Django, FastAPI, Go, Node.js, PHP, Java and so on.
Ready-made clients with no third-party dependencies are included for Ruby, Python, Node.js
and Go;
for anything else, call the [HTTP API](docs/api.md) directly (`/openapi.json` can also
generate a client).

There are two ways to integrate:

1. **Enqueue and manage jobs over HTTP.** The job logic runs in z-strawberries handlers.
2. **Keep the job logic in your own app.** The built-in `webhook` handler POSTs the payload
   to a URL in your app (and to an `undo_url` if the job is stopped). z-strawberries handles
   queuing, ordering, retries, scheduling and monitoring.

### Ruby / Rails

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

See [docs/rails.md](docs/rails.md) for an initializer, controllers and the webhook handler.

### Python

```python
import os
from z_strawberries import Client, Conflict   # clients/python/z_strawberries.py

zs = Client("http://localhost:8080", api_key=os.environ["ZSTRAWBERRIES_API_KEY"])

job = zs.enqueue("emails", "send_email", {"to": user.email, "app_id": app.id})
zs.enqueue("reports", "slow_report", delay_seconds=600)
zs.enqueue("default", "heartbeat", cron="0 9 * * 1", time_zone="Asia/Tehran")  # Mondays 09:00 Tehran
zs.reschedule(job["id"], run_at_local="2026-12-31 18:00", time_zone="Europe/Berlin")
zs.publish("user_signed_up", {"email": user.email, "app_id": app.id})

details = zs.job(job["id"])            # job, timeline, side effects, children
zs.stop(job["id"])                     # revert what the job did

try:
    zs.delete(job["id"])
except Conflict:
    pass                               # still running
```

Python 3.8+, standard library only. Works the same from Django, Flask, FastAPI or a script.
A webhook endpoint for job logic in Python (Flask shown; any framework works):

```python
@app.post("/jobs/sync-user")
def sync_user():
    body = request.get_json()            # the payload plus "job_id"
    crm.push(body["user_id"], idempotency_key=body["job_id"])
    return "", 200                       # any 2xx = done; anything else = retry
```

### Node.js

`clients/node/z-strawberries.mjs` is one file with no dependencies: it uses the `fetch`
built into Node.js 18 and later (it also works in Deno, Bun and browsers). Copy it into
your project, or add the folder as a local package (`npm install ./clients/node`).

```js
import { Client, Conflict } from "./z-strawberries.mjs"; // or "z-strawberries-client"

const zs = new Client(); // ZSTRAWBERRIES_URL and ZSTRAWBERRIES_API_KEY, or { baseUrl, apiKey }

const job = await zs.enqueue("emails", "send_email", { to: user.email, app_id: app.id });
await zs.publish("user_signed_up", { email: user.email, app_id: app.id });

// Charge an order at most once; a declined card does not retry, the customer gets an email.
await zs.enqueue("billing", "bill_customer", { customer: order.customerId, amount: order.total }, {
  idempotencyKey: `order-${order.id}`,
  retry: [{ error: "card_declined", action: "Fail",
            followUp: { queue: "emails", handler: "send_email", payload: { template: "payment_failed" } } }],
});

// Every Monday 09:00 in Tehran; later moved to a time in Berlin.
const report = await zs.enqueue("reports", "slow_report", {}, { cron: "0 9 * * 1", timeZone: "Asia/Tehran" });
await zs.reschedule(report.id, { runAtLocal: "2027-01-04 08:00", timeZone: "Europe/Berlin" });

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

// A backup kept as a file, and brought back.
import { writeFile, readFile } from "node:fs/promises";
await writeFile("backup.json", JSON.stringify(await zs.backup()));
await zs.restore(await readFile("backup.json", "utf8"));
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

Errors are thrown as `ZsError` with `status` and `serverMessage`, or as one of its
subclasses `Unauthorized` (401), `NotFound` (404), `Conflict` (409) and `Rejected` (429).

Job logic can also stay in a Node.js app: the `webhook` handler POSTs the payload to it.

```js
import express from "express";
const app = express().use(express.json());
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

### Go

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

Standard library only. A webhook endpoint for job logic in Go:

```go
http.HandleFunc("POST /jobs/sync-user", func(w http.ResponseWriter, r *http.Request) {
    var body map[string]string // the payload plus "job_id"
    json.NewDecoder(r.Body).Decode(&body)
    if err := crm.Push(body["user_id"], body["job_id"]); err != nil {
        http.Error(w, err.Error(), http.StatusBadGateway) // non-2xx = retry
        return
    }
    w.WriteHeader(http.StatusOK)
})
```

### Any other language

```bash
curl -X POST http://localhost:8080/jobs -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $ZSTRAWBERRIES_API_KEY" \
  -d '{"queue":"emails","handler":"send_email","payload":{"to":"a@b.c","app_id":"7"}}'
```

Every client reads the server URL from `ZSTRAWBERRIES_URL` and the API key from
`ZSTRAWBERRIES_API_KEY`, or takes them as arguments (`api_key:` in Ruby, `api_key=` in
Python, `{ apiKey }` in Node.js, `Client.APIKey` in Go). A missing or wrong key raises
`Unauthorized` (Ruby, Python, Node.js) or matches `zs.IsUnauthorized(err)` (Go).

Every client works on one project of the organization: `ZSTRAWBERRIES_PROJECT`, or the
`project` argument (`project:` in Ruby, `project=` in Python, `{ project }` in Node.js,
`Client.Project` in Go); without it, the `default` project. It is sent as the `X-Project`
header. `for_project("shop")` (`forProject` in Node.js, `ForProject` in Go) gives a client
for another project of the same server.

```python
shop = Client(project="shop")
shop.enqueue("emails", "send_email", {"to": "a@b.c"})
```

Each client folder has a runnable example (`example.rb`, `example.py`, `example.mjs`,
`example/main.go`)
that exercises enqueue, the 409 on delete, stop with revert and the hub.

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

- [Architecture](docs/architecture.md): modules, the engine, the log store, how stop and revert work
- [HTTP API](docs/api.md): every endpoint, request and error
- [Handlers](docs/handlers.md): writing jobs, side effects and undos
- [Rails integration](docs/rails.md): the Ruby client and the webhook handler
- [Operations](docs/operations.md): configuration, Docker, data directory, backups, tuning
- [Cluster mode](docs/cluster.md): high availability with Raft, setup, failover, limits

## Project layout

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

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues as described in
[SECURITY.md](SECURITY.md).
