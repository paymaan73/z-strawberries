# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.4.0] - 2026-12-15

### Added
- Resource use per job: which jobs used the most CPU and the most memory. Scala handlers are
  measured per job inside the shared JVM by a ZIO supervisor (CPU time and allocated bytes
  of the threads the job's fibers ran on); script workers by sampling their process tree
  (CPU time and peak resident memory). Running jobs show what they used so far; an ended
  job keeps it as `usage`. In the API (`GET /usage`), the command line (`z-strawberries
  top`) and a new Usage page in the dashboard; the job page shows a job's CPU and memory.
- The project is licensed under the Apache License, Version 2.0 (`LICENSE`), also stated in
  the build, the Node.js client package and the Docker image labels.

### Changed
- The README is shorter: what the project is, a quick start, the features and where to read
  more. The guides moved to `docs/guide.md`, the command line to `docs/cli.md`, the clients
  to `docs/clients.md`, and configuration, security, deployment and performance to
  `docs/deployment.md`. Every screenshot was taken again, with the new Batches pages.
- The queue editor shows a queue's limits (rate, largest payload, memory) on their own line.
- The server's host name is `HOSTNAME` when it is set (a container's or pod's name).

### Fixed
- The Scheduled page shows every recurring job, also when many jobs run once later; it shows
  the next 200 of those.
- In the E Ink theme, Failed, Running and undone badges were light words on a light color.

## [0.3.0] - 2026-12-15

### Added
- Rate limits per queue: at most N jobs start in any M seconds, over all lanes
  (`rateLimit`, `queue add --rate 100/60`, a field in the dashboard's queue editor). Jobs
  wait their turn; nothing is dropped.
- Memory limits. Per queue, a largest payload (`maxPayloadKb`, refused with 400) and a
  memory budget for the payloads of the waiting jobs (`memoryMb`), kept with the queue's
  BackPressure, Dropping or Sliding strategy; the use is shown in `GET /queues`
  (`waitingBytes`), the dashboard, the CLI and the metric `zstrawberries_queue_waiting_bytes`.
  Per script worker, `memoryMb`: a run that uses more memory is stopped with the error code
  `memory_limit`.
- Batches: every bulk enqueue and import is a batch with its progress as a whole, a
  callback job enqueued once when every job has ended (`onComplete`), and its unsuccessful
  jobs run again with one call. Dashboard (Batches page), CLI (`batches`, `batch ID`,
  `batch retry ID`, `import --name --on-complete`) and API (`/batches`, `GET /jobs?batch=`).
- Running jobs again: one ended job (`POST /jobs/{id}/retry`, `retry ID`, a button on the job
  page), or many at once by queue, handler, error code, status or batch, with a count first
  (`POST /jobs/retry` with `dryRun`, `retry --queue Q --code C [--yes]`, a button on the Jobs
  page). Saved steps are kept, so each job goes on where it stopped.
- The metric `zstrawberries_jobs_retried_total`.

### Changed
- Messages say "1 job" and "2 jobs" instead of "job(s)".
- The worker editor has its own address (`#/workers/NAME`, `#/workers/new`) and keeps unsaved
  code when you leave it.
- A dashboard whose project no longer exists opens the default project instead of showing
  itself as offline.

## [0.2.0] - 2026-12-15

### Added
- Copy jobs in from another job system: point the server at the Redis of Sidekiq (with
  ActiveJob), Bull/BullMQ, Resque or any other system and copy its waiting, scheduled,
  retrying and, if chosen, running jobs with their payloads and run times. A layout says where
  the system keeps its jobs; three come with the server and any other is a JSON file or a form
  in the dashboard. Redis is only read, and copying again adds only new jobs. Dashboard,
  command line (`migrate`) and API (`/migrate`). See docs/migration.md.
- Script workers: job handlers written in JavaScript, Python or Ruby from the dashboard
  (Workers page), the command line (`scripts`, `script create/update/delete/test`) or the
  API (`/scripts`). A script reads the payload on stdin and reports progress, checkpoints
  and error codes on stdout; stopping a job kills it. Stored in the project's log,
  replicated in a cluster and part of whole-server backups. Off unless
  `ZSTRAWBERRIES_SCRIPTS=on`.
- Import from a file: one job per row of a CSV or JSON file, from the dashboard (Import
  page), the command line (`import FILE`) or the API (`POST /jobs/bulk`), with an overview of
  the file first, a partition key column, a start time, a period to spread the jobs over and
  an idempotency key prefix.
- Organization and projects: a server belongs to one organization, set when the image is
  built or the server starts (`ZSTRAWBERRIES_ORG`, `ZSTRAWBERRIES_ORG_TITLE`, Docker build
  args). Projects are created, changed and removed at run time (`/org`, `/projects`, the
  `org` and `project` commands, `queue add` and `queue remove`, and the dashboard's Manage
  page). Every project has its own queues, workers, memory, jobs, topics, backups and log.
  Calls pick their project with `/projects/<name>/...`, the `X-Project` header, `--project`,
  or the dashboard's project picker.
- Clients (Ruby, Python, Node.js, Go): a `project` option (or `ZSTRAWBERRIES_PROJECT`),
  sent as `X-Project`, and `for_project` for another project of the same server.
- Cluster: multi-Raft. Every project is its own Raft group with its own leader; leaders are
  spread over the nodes (multi-master). The list of projects is replicated in its own group.
  `GET /cluster` shows the leader of every project.
- Backup and restore: `GET /backup` (the whole server or `?queue=`) and `POST /restore`
  bring back the exact state: every job in any status with its timeline, side effects and
  saved steps, and the hub topics. Unfinished jobs go on by themselves; running ones after
  their last saved step. A Backup page in the dashboard, `backup` and `restore --yes` on
  the command line, and `ZSTRAWBERRIES_MAX_BODY_MB` for large backups.
- Node.js client (`clients/node`): one file, no dependencies, with an example; the Ruby,
  Python and Go clients can back up and restore too.
- Console page in the dashboard: run the command line tool's commands in the browser, with
  history, Tab completion, clickable job ids and live `watch`. `POST /console` runs one
  command on the server (only the tool's commands, never a shell).
- Retry policies by error code, on a queue or on one job: `Retry` (attempts, fixed or
  exponential backoff), `Fail` at once, or `FixThenRetry` (run another job, then try
  again), with follow-up jobs when a job gives up. Handlers fail with a code via
  `ctx.fail(code, message)`; the last code is kept on the job (`errorCode`).
- Resume where a job failed: `ctx.step(name)` saves each finished step with the job, and a
  retry or a run after a crash skips the saved steps; `ctx.checkpoint` saves any value.
  Attempts are counted across restarts.
- Idempotency: `idempotencyKey` on enqueue returns the existing job for a repeated key (also
  under concurrent requests); `ctx.idempotencyKey(step)` for outside APIs; fix and
  follow-up jobs are idempotent.
- Dashboard: retry rules on queue cards, a "Retries and saved progress" section on the job
  page, and idempotency key and retry rule rows on the New job form. Command line:
  `--idempotency-key` and `--retry`; `job` shows error code, rules and saved steps.
- Demo: a `billing` queue with `bill_customer` and `create_customer` showing every rule.

### Changed
- Dashboard usability: works on phones (header, tables as cards, timeline), every control
  has a label and a focus ring, errors appear under the field they are about and stay until
  closed, danger actions look the same everywhere, times say their zone, readable not-found
  and offline pages, the Backup drop zone works with the keyboard, the console's Tab only
  completes commands, and loading placeholders keep the layout still.
- The API reference at `/docs` is our own page instead of Swagger UI: every call with its
  parameters, body fields and responses, samples in curl, JavaScript and Python, a form to
  try it with an API key and a project, and the objects. It loads nothing from outside.
- The dashboard has an E Ink look: paper and ink, high contrast, flat, no motion; color
  only for job states. The live icon slowly fades out and in.
- The Backup page is redesigned: queue tiles with status bars, a summary of what a backup
  will contain, a list of backups downloaded in the browser, a drop zone, a preview of the
  file with a per-queue comparison to the server now, a notice of what the restore will do,
  and a confirmation before restoring.
- The `import_users` demo handler saves each row as a step and writes with an upsert, so a
  job that runs again (after a crash or a restore) does not insert a row twice.
- Retries are driven by retry rules; without a rule a queue retries every error with its
  `maxAttempts` and `backoffMillis`, as before.
- Time zones for schedules: `timeZone` (IANA name) for cron lines and the new
  `runAtLocal` wall-clock time, with daylight saving followed. Reschedule a scheduled job
  (`POST /jobs/{id}/reschedule`) or run it now (`POST /jobs/{id}/run-now`; a recurring job
  gets one extra run and keeps its schedule), from the dashboard (Scheduled page and the
  job page, with a time zone picker), the command line (`reschedule`, `run-now`, `--tz`)
  and the Ruby, Python and Go clients.
- Overview page rebuilt: server status (uptime, version, host, Java, system, data),
  workers (total, busy, idle, per queue with load), resource usage with 10-minute charts
  (CPU of the server and the machine, heap memory, threads and garbage collection, log
  size and disk), and the newest jobs in place with a status filter. New `GET /system`
  endpoint and `z-strawberries system` command.
- The strawberry icon in the dashboard header shows the live connection: in color with a
  soft glow while live updates arrive, grey when the server can not be reached (it
  replaces the "Live" label). On stop the server gives open requests 2 s instead of 10,
  so dashboards see the stop at once.
- Topics managed at run time: create, describe and delete topics, and add, change and
  remove subscribers (with extra payload values) from the dashboard (Topics page and a
  page per topic with its recent jobs), the API (`POST /topics`, `GET|PUT|DELETE
  /topics/{name}`, `POST /topics/{name}/subscribers`, `PUT|DELETE
  /topics/{name}/subscribers/{subscriber}`) and the command line (`topic`, `subscribe`,
  `resubscribe`, `unsubscribe`). Changes are stored in the log and survive restarts.
- Dashboard: search on the Jobs page; queue and status filters kept in the address; every
  number on the Overview links to its jobs; a notice when jobs failed; each job's status
  explained in a sentence; only the actions that apply are shown, each confirmed; results
  as notices; a "New job" form with payload fields and Now / delay / time / repeat / cron;
  relative times; a live connection indicator; works on narrow screens.
- API reference: OpenAPI 3.1 document with an introduction, tags, summaries, operation ids,
  parameter and field descriptions, examples, shared error responses, the Bearer security
  scheme, and `/events` and `/metrics`; a branded reference page at `/docs`.
- Command line tool in the same binary: `z-strawberries jobs`, `job`, `watch` (live
  timeline), `enqueue` (with `--delay`, `--at`, `--every`, `--cron`), `stop`, `interrupt`,
  `delete`, `queues`, `topics`, `publish`, `scheduled`, `handlers`, `cluster`; `--json` for
  scripts. Job ids can be shortened.
- Library logs that use SLF4J now go to the server's log output.
- Cluster mode for high availability (`ZSTRAWBERRIES_CLUSTER`, `ZSTRAWBERRIES_NODE_ID`):
  Raft via Apache Ratis replicates every change to a majority; only the leader runs jobs;
  a new leader recovers the old leader's running jobs; followers forward the API and serve
  `/events` from their own copy; `GET /cluster` shows the node's role.
- API keys: `ZSTRAWBERRIES_API_KEYS` / `ZSTRAWBERRIES_API_KEYS_FILE`. The API, `/events` and
  `/metrics` then require `Authorization: Bearer <key>`; the dashboard has a sign-in form.
  The Ruby, Python and Go clients send `ZSTRAWBERRIES_API_KEY`.
- Python client (`clients/python`) and Go client (`clients/go`), standard library only.

### Fixed
- Browsers kept an old copy of the dashboard's stylesheet after an upgrade: files from
  the jar all carried a date from 2009. They are now sent with `Cache-Control: no-store`,
  and `dashboard.js` with `no-cache`.

## [0.1.0] - 2026-12-14

### Added
- Bounded and unbounded queues with `BackPressure`, `Dropping` and `Sliding` strategies.
- Partitioned queues: ordered per key, parallel across keys, optional key from payload.
- Side effect tracking for HTTP calls and SQL queries with undo.
- Stop (with revert), interrupt and protected delete for running jobs.
- Retries with exponential backoff and per-queue timeouts.
- Hub topics with fan-out to several subscribers.
- Races between two jobs.
- Delayed, `runAt`, interval and cron schedules.
- Parent and child job flows.
- Append-only log store with group commit, snapshots, compaction, retention and crash
  recovery.
- HTTP API with OpenAPI and Swagger UI.
- Job timelines, Prometheus metrics and Server-Sent Events.
- Laminar dashboard.
- Ruby client and `webhook` handler for Rails applications.
- Dockerfile and k6 load test.
