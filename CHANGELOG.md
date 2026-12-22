# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.16.0] - 2026-12-22

### Added
- Stream imports: the built-in `stream_import` handler reads a CSV (RFC 4180) or JSON Lines
  file of any size, from an upload or an http(s) URL read with a streaming GET (a presigned
  S3, R2 or MinIO URL works), and POSTs its rows to the app in chunks (`chunk_rows`,
  default 500), each signed like a webhook call with `chunk`, `first_row`, `row_numbers`
  and `chunk_key`. Progress is saved after every chunk, so a retry or a run after a crash
  goes on with the next chunk; a Stop POSTs every chunk sent to `undo_url`, newest first.
  Rows the app answers as `rejected`, and rows that can not be read, are counted and the
  first 1000 (at most about 256 KB) kept. Errors `source_missing` (not retried), `source_unreadable` and
  `bad_payload`. See docs/stream-imports.md.
- Uploads: `POST /files` streams a file to disk under `<data dir>/files`
  (`ZSTRAWBERRIES_UPLOAD_MAX_MB`, default 2048, 413 above it), `GET /files` and
  `DELETE /files/{id}`; files are deleted after `ZSTRAWBERRIES_UPLOAD_KEEP_DAYS` (7). In a
  cluster a file stays on the node that received it.
- `GET /jobs/{id}/rejects`: a stream_import job's rejected rows as CSV.
- Dashboard: the Import page can start one job that reads the whole file (upload with the
  bytes sent shown, then app URL, undo URL, queue and chunk rows); the page of a
  stream_import job shows rows done, chunks, rejected rows and the part of the file read,
  with a download of the rejected rows.
- Command line: `z-strawberries tail FILE` follows a file that grows and enqueues one job
  per new line (JSON Lines) or row (CSV) with `POST /jobs/bulk`, in batches of up to 500
  lines or one second. The offset is kept in `FILE.zs-offset` and every line's job has an
  idempotency key with the line's byte offset, so a restart never enqueues a line twice;
  rotated or truncated files are read again from their start.
- `POST /jobs/bulk` takes `idempotencyKeys`, one key per payload.
- Handlers can fail permanently (`ctx.failPermanently`): no further attempt, whatever the
  retry rules say.
- Ruby client: `upload`, `stream_import`, `files`, `delete_file` and `rejects`. The Rails
  README shows a controller that receives chunks.

### Changed
- Request bodies are streamed by the server: an upload goes to disk as it arrives. Every
  other request still reads its body whole, up to `ZSTRAWBERRIES_MAX_BODY_MB`, and answers
  413 above it.

## [0.15.1] - 2026-12-22

### Fixed
- A webhook failure the app answered in the failure format (`error_class` and `error` in a
  JSON body, as the Rails adapter answers) no longer counts against the circuit of the
  URL's host. One kind of job that keeps failing, or a payload the app refuses with
  `retry: false`, opened the circuit of the whole app and held every other job of it. Such
  a failure now counts for the service it names or the job's payload `service`; a plain
  5xx, a timeout or a refused connection still counts for the host.

## [0.15.0] - 2026-12-22

### Added
- Error groups: every failed attempt is grouped by job kind (the payload's `job_class` or
  the handler), error class and message with ids, numbers, quoted strings, emails, UUIDs
  and query strings left out. A group counts failed attempts and distinct jobs, keeps 24
  hourly counts, its recent jobs and the newest backtrace, and is open, resolved or
  ignored; a resolved group that fails again opens again as a regression. API
  `GET /errors`, `GET /errors/{errorId}`, `POST /errors/{errorId}/resolve|ignore|reopen|retry`;
  `GET /jobs/{id}` has the job's last failed attempts in `failures`; command line
  `errors` and `error`. See docs/errors.md.
- Dashboard: an Errors page (groups by status with a 24 hour chart, counts and last seen; a
  group's page with the message, backtrace, hourly counts, recent jobs and Resolve, Ignore,
  Reopen and Retry), the number of open groups in the sidebar, failed attempts with their
  backtraces on the job page, and Webhook signing on the Projects page for admins.
- Alert kinds `NewError` (a new or regressed group) and `ErrorSpike` (an open group failed
  `minFailures` times in `windowMinutes`), with the `error` label.
- Webhook v2: the `webhook` handler sends `Content-Type: application/json; charset=utf-8`,
  `User-Agent: z-strawberries/<version>`, `X-ZS-Job-Id`, `X-ZS-Attempt`, `X-ZS-Project`,
  `X-ZS-Timestamp` and, with a signing secret, `X-ZS-Signature: v1=<HMAC-SHA256 of
  "timestamp.body">`. The body has `attempt` and `queue` next to `job_id`. Signing secrets
  per project (`GET/POST /webhooks/secrets`, `DELETE /webhooks/secrets/{secretId}`, admins;
  `webhook-secret add|remove`), at most two at a time so a rotation signs with both;
  `ZSTRAWBERRIES_WEBHOOK_SECRET` signs the projects without one. docs/rails.md shows how
  to verify a signature in Rails.
- Failure answers: a non-2xx webhook answer with a JSON body (`error_class`, `error`,
  `backtrace`, `retry`, `service`) becomes the attempt's error and error code, keeps the
  backtrace, and with `retry: false` fails the job without further attempts.
- Circuit breakers per service: a payload `service`, a failure answer's `service` or an
  `X-ZS-Service` header count calls for the circuit `service:<name>` instead of the URL's
  host, so one failing downstream service does not hold every job of the same app.
  Queues can list `service:<name>` in `hosts`.
- Pull workers and external queues (docs/workers.md). A queue with `external: true` (API,
  `queue add|update --external true`, the dashboard's queue editor; it changes live) is run
  by workers outside the server, such as a Rails, Node, Python or PHP app: they lease its
  jobs with `POST /workers/lease` (a long-poll of up to 30 s for up to 100 jobs of the
  queues named, in order), extend the lease with `POST /jobs/{id}/heartbeat` (with
  progress), and report with `POST /jobs/{id}/complete` (any JSON result, kept as the
  checkpoint `result`) or `POST /jobs/{id}/fail` (`error_class`, `error`, `backtrace`,
  `retry`, `service`). A leased job is `Running` like any other: priorities, key order,
  pause, quiet mode, rate limits, circuits, schedules, retry rules, timeouts and the runtime
  limit apply, and it is on the Busy page with its worker. A lease that is not renewed in
  time fails the attempt with `LeaseExpired`; a stop, interrupt, kill or timeout answers the
  worker's next heartbeat with `stop: true`; a lease that is no longer the caller's answers
  `409 {"error":"lease_lost"}`. `fail` takes the same path as a webhook's failure answer:
  it is grouped on the Errors page, its backtrace is kept with the attempt (job page),
  `retry: false` fails the job without further attempts, `service` counts for the circuit
  `service:<name>`, the error class is the error code retry rules match, and the job's
  error reads `ErrorClass: message`. An expired lease is grouped as `LeaseExpired`.
  `POST /jobs/{id}/release` hands a leased job back (a worker that shuts down): the attempt
  does not count and the job is `Enqueued` in its queue again. A lease call whose
  connection closes before it answers hands its jobs back the same way. A job of an
  external queue may name any handler (the worker's job class, or `activejob`).
- `GET /workers`, `z-strawberries workers` and a Pull workers card on the dashboard's
  Workers page: the workers that called lately, their queues, whether they wait in a lease
  call, and the jobs they hold. External queues are marked in the queue table and the
  command line's queue list.
- The `worker` role: lease, heartbeat, complete, fail and release jobs, list the pull
  workers and enqueue jobs (a job often enqueues follow-ups), in its project (or every
  project), and nothing else. Operators and admins may do the same; viewers may list the
  pull workers. These calls, except enqueue, are not written to the audit log.
- Metrics `zstrawberries_jobs_leased`, `zstrawberries_leases_total`,
  `zstrawberries_lease_expired_total` and `zstrawberries_pull_workers`.
- The Ruby client: `lease`, `heartbeat`, `complete`, `fail_job`, `release` and `workers`,
  and the `LeaseLost` error.

- `clients/rails`: the `z_strawberries-rails` gem 0.1.0 (Ruby 3.1+, Rails 7.0 to 8.1), an
  ActiveJob adapter for z-strawberries. `config.active_job.queue_adapter = :z_strawberries`
  enqueues each job on the queue of the same name with its job id as idempotency key,
  its priority mapped to 0..9 and `provider_job_id` set to the server's job id
  (`enqueue`, `enqueue_at`, `enqueue_all`, `enqueue_after_transaction_commit?`,
  `stopping?`). Push queues use the `webhook` handler and a perform endpoint mounted at
  `/z_strawberries/perform` that verifies `X-ZS-Signature` (several secrets for rotation,
  300 s tolerance) and answers a failure with its class, message, backtrace (app frames
  first), service and `retry` flag. Pull queues (`external: true`) are run by
  `z_strawberries-worker` (also `rake z_strawberries:work`): long-poll leases, a thread
  per job up to the concurrency, heartbeats, `stop: true`, lost leases and graceful
  shutdown that hands back unfinished jobs.
- `zs_service "name"` for the circuit of an upstream service and `zs_permanent` /
  `config.permanent_exceptions` / `ZStrawberries::Rails::PermanentError` for errors that
  are not retried.
- Optional Sidekiq compatibility: plain Sidekiq workers (`perform_async`, `perform_in`,
  `perform_at`, `set`, `perform_bulk`) enqueue on z-strawberries and run in the endpoint or
  the worker.
- Rake tasks `z_strawberries:queues:sync` (adds the app's queues to the project, never
  removes), `z_strawberries:schedules:sync` (sidekiq-scheduler and sidekiq-cron schedules
  as recurring jobs with the key `schedule:<name>`, rescheduled or replaced when they
  change, dry run and prune), `z_strawberries:sidekiq:migrate` (copies the jobs waiting in
  Sidekiq's queues, scheduled and retry sets) and `z_strawberries:check`.

### Changed
- Cluster protocol version 11: failures, error group statuses and webhook secrets are
  replicated (`AttemptFailed`, `FailureKept`, `ErrorChanged`, `WebhookChanged`). Until
  every node runs this version nothing is grouped and changes answer 409.
- A replay runs as the job's last attempt (`ctx.attempt`), so a webhook body with
  `attempt` matches its recording.
- The calls of jobs (`ctx.http`, the `webhook` handler) have no idle timeout of their own
  any more: the queue's `timeoutSeconds` bounds them (before, a receiver that sent nothing
  for 50 s cut the call whatever the timeout); connecting gives up after 10 s.
- Cluster protocol version 12: until every node runs this release, a queue with
  `external: true` and a grant of the `worker` role answer 409. Leases are kept on the
  project's leader only; after a failover the new leader runs leased jobs again and their
  old leases answer `409 lease_lost`.

### Fixed
- The `webhook` handler sent its JSON body without a Content-Type, so Rails parsed it as a
  form and `params` missed the fields.
- Secrets in URLs (query parameters such as `token`, `key`, `secret`, `signature`, and user
  info) appeared in job errors, timelines, side effects, recorded calls, circuit
  `lastError`, alert messages and the audit log. They are shown as `***` now; recordings
  made before are matched after the same redaction.

## [0.14.1] - 2026-12-22

### Fixed
- The Usage page no longer falls apart. Its three lists sat in a grid where an empty list
  stood as a short card next to a long one and the third list dropped below, leaving a
  large gap; the "so far" mark pushed running rows taller than the others. The page now
  has four tiles (jobs measured, and the heaviest job by CPU, peak memory and allocation,
  which also choose the list), one card with the measure switch (with a count each), the
  queue and size filters and Running only, and one full-width table whose value column has
  a fixed width, so every bar has the same track. An empty measure shows an empty state
  that says what is measured. On a phone each row is a card.

## [0.14.0] - 2026-12-22

### Changed
- The dashboard is redesigned. The 18 links of the top bar, which overflowed and wrapped,
  are a sidebar in groups (Monitor, Reliability, Operate, Assistant, Admin) with icons,
  the project picker, New job, API docs and the live state; it folds to its icons and is a
  drawer behind a menu button on narrow screens. One design system (color, spacing, type,
  focus rings, a dark scheme that follows the system, reduced motion) replaces the E Ink
  stylesheet on every page.
- The Overview page: number tiles with a sparkline and the change while the page is open,
  each opening its jobs; a Needs attention list (firing alerts, open circuits, a nearly
  full disk or heap, failed and stuck jobs, payload drift, paused queues with Resume,
  queues that can not keep up); one sortable queue table with load bars next to the
  workers' capacity and a short server card; resource charts of one height with a scale,
  a time axis and a value per reading; recent jobs with an empty state. It fits from 390
  px to wide screens without scrolling sideways.

## [0.13.0] - 2026-12-22

### Added
- Circuit breakers per downstream host (docs/circuit-breaker.md). Every `ctx.http` side
  effect with a URL in its name (and every `webhook` job) counts for its host. A circuit
  opens on a failure rate over a sliding window with a minimum of calls, or on failures in
  a row; by default 5xx, 429, timeouts and connection errors count, other 4xx do not. While
  it is open, the jobs that call the host (their queue lists it in the new `hosts` setting,
  a webhook's `url` is on it, or an earlier attempt failed on it) are held: they stay
  `Enqueued`, no attempt is counted, and they hold no worker. After `openSeconds` (doubled
  on every open in a row, up to `maxOpenSeconds`) up to `trialCalls` held jobs go through
  as trials; when they work the circuit closes and every held job goes back to its queue.
  Settings per project and per host.
- `GET /circuits`, `GET /circuits/{host}`, `PUT /circuits/settings`,
  `PUT|DELETE /circuits/{host}/settings` and `POST /circuits/{host}/open|close|reset`
  (viewer reads, operator changes, audited), `z-strawberries circuits` and
  `circuit open|close|reset|settings`, `queue add|update --hosts`, and a Circuits page in
  the dashboard. `GET /queues` counts held jobs in `heldByCircuit`.
- A `CircuitOpen` alert rule kind (with a `hosts` filter): a message when a host's circuit
  opens and one when it closes.
- Metrics `zstrawberries_circuit_state` (0 closed, 1 half-open, 2 open),
  `zstrawberries_circuit_trips_total` and `zstrawberries_circuit_held_jobs`.
- Replay a job for debugging (docs/replay.md). Every HTTP call and SQL query a handler makes
  through `ctx.tools` is now recorded with its answer (per attempt, with limits; in the log,
  so encrypted at rest when that is on; `ZSTRAWBERRIES_RECORD_CALLS=off` turns it off).
  `POST /jobs/{id}/replays` (`z-strawberries replay ID`, the Replay section of the job page)
  runs an ended job's handler once in a sandbox: calls that match a recorded call (kind,
  method, target and body; in order, then out of order, then from an earlier attempt) get
  the recorded answer, others fail with `replay_blocked` or, with `allowLive`, really run.
  Nothing is written to the job, its log or the app database, it is no attempt, fires no
  alert, and is counted in `zstrawberries_replays_total` and traced as `replay <handler>`
  with `zs.replay=true`. Replay with an edited payload (`--payload FILE`), another handler
  (`--handler`) or without saved steps (`--fresh`); the result compares every call with the
  recorded one and the result with the original run, and is kept for an hour on the node
  that ran it (`GET /jobs/{id}/replays[/{replayId}]`, `replays ID`). A replay that worked
  with an edited payload can be promoted: `POST /jobs/{id}/replays/{replayId}/promote`
  (`replay promote ID REPLAY`) runs the job again for real with it. `GET /jobs/{id}/calls`
  (`calls ID`) lists the recorded calls. Replay and promote need operator (also for
  `allowLive`), reading viewer; both are audited.
- Learned payload schemas: for each handler, the server learns which payload fields come
  with which JSON type and how often (over the newest 1000 payloads by default), and makes
  a versioned schema of them. A path goes from observed to candidate to learned (in 80% of
  the payloads with one type in 95% of its values, after 100 payloads) and to deprecated
  when it has not been seen for 1000 payloads; it is never removed silently. Every version
  is kept with what changed. See docs/schemas.md.
- Drift detection on enqueue: a required field missing, a field of another type or null, an
  unexpected field (information only). Mode per handler or project: `Off`, `Observe` (the
  default: record it) or `Enforce`: refuse the enqueue with the new status 422 and the
  problems, once a schema is learned, pinned or imported. A bulk enqueue with one bad row
  enqueues nothing.
- Pin, unpin, edit, and export or import a schema as JSON Schema (draft 2020-12), so a
  schema can be enforced from the first job: `/schemas` in the API, `z-strawberries schema
  show|history|pin|unpin|mode|export|import|edit`, and a Schemas page in the dashboard with
  fields, types, presence, stage, drift and the version history.
- The `SchemaDrift` alert rule: "Payload for send_email changed: field `to` missing in 37%
  of the last 200 jobs since 10:42 UTC", resolved when the drift is gone.
- Permissions: reading schemas needs viewer; pin, edit, import and the mode need operator.
  Changes are in the audit log.
- Replays, circuit breakers and schemas together: a replay (also its live calls) never
  counts for a circuit and is never held by one; a recorded non-2xx answer replays with
  its status. Promoting a replay checks the payload against the handler's schema like an
  enqueue (422 in mode `Enforce`); neither a replay nor a promote is learned from.

### Changed
- Cluster protocol version 8: circuit settings and forced states (`CircuitChanged`) in
  project logs and the `CircuitOpen` alert kind, written only once every node runs 0.13.0.
- The built-in HTTP client fails a non-2xx answer with `HttpStatusError` (same message as
  before), so the circuit breakers see the status.
- Cluster protocol version 9: the new `CallRecorded` log entry. Calls are recorded only
  once every node runs a version that knows it.
- `AppDb` is now a trait (`JdbcAppDb` is the JDBC one), so handlers' database calls can be
  recorded and answered by a replay.
- Cluster protocol version 10: schema settings, pins and versions are kept in the project's
  log (a new `SchemaChanged` entry), and `SchemaDrift` is a new alert kind. They are written,
  and `SchemaDrift` rules accepted, once every node runs this version; until then schemas
  are learned and checked in memory only and changes answer 409.

## [0.12.0] - 2026-12-16

### Added
- Roles: viewer (reads everything it can see), operator (also enqueues, retries, stops,
  interrupts, deletes and reschedules jobs, pauses queues, quiets the server, drains nodes)
  and admin (also manages projects, scripts, topics, backups, the console, API keys, SSO
  users and settings). A grant is for the whole organization or one project. Every route is
  in one permission table; the server refuses to start if a route has none, and an unknown
  route answers 404. A too low role answers 403 with the role needed. See docs/security.md.
- Named API keys with a name, grants and an optional expiry: created, rotated (with a grace
  period of up to 7 days) and revoked from the dashboard's new Admin page,
  `z-strawberries key create|rotate|revoke`, `keys`, or `/auth/keys`. The token
  (`zsk_...`, 256 random bits) is shown once and only its SHA-256 hash is stored.
  `GET /auth/me` and `z-strawberries whoami` show who a key is.
- Audit log: every change, and every refused one, with actor, role, action, target,
  project, result, status, client address, time, node and request id (`X-Request-Id`, now
  sent back with every answer). Records are hash chained; `GET /audit/verify`, the new Audit
  page and `z-strawberries audit verify [--file]` find a changed, removed or reordered
  record. Query with filters (`GET /audit`, `z-strawberries audit`), export as JSON lines
  (`GET /audit/export`, `audit export`). Retention by days and count (default 90 days,
  100000 records) and auditing reads (off by default) are admin settings.
- SSO login for the dashboard with OpenID Connect (authorization code with PKCE, discovery,
  signature, issuer, audience, expiry and nonce checks): Google, Okta, Azure AD / Entra ID,
  Keycloak and others. Roles from `ZSTRAWBERRIES_SSO_ROLES` by email, email domain or
  group, plus grants given on the Admin page; users can be disabled and their sessions
  ended. Sessions are encrypted `HttpOnly`, `SameSite=Lax` cookies (`Secure` behind https),
  with a CSRF token for every change. New settings `ZSTRAWBERRIES_PUBLIC_URL`,
  `ZSTRAWBERRIES_SSO_*`, `ZSTRAWBERRIES_SESSION_SECRET`, `ZSTRAWBERRIES_SESSION_HOURS` and
  `ZSTRAWBERRIES_TRUST_PROXY`.
- In a cluster, keys, SSO users, settings, ended sessions and the audit log are replicated
  in the meta Raft group (cluster protocol version 6): a key made on one node works on every
  node, and every node holds the same audit chain.
- OpenTelemetry tracing and metrics export (docs/tracing.md). With `ZSTRAWBERRIES_OTEL=on`
  every job gets one trace: `enqueue <queue>` (producer), `job <handler>` (consumer) with a
  `wait` span for its queue time, `attempt N`, `step <name>` and a client span per side
  effect, plus a server span per HTTP request. A W3C `traceparent` from the request header or
  the new `traceparent` field of `POST /jobs` is joined; the job keeps its trace context in a
  new `trace` field, so its spans join the same trace after restarts and failover. Webhooks
  and `ctx.http` calls send `traceparent`, Scala handlers read `ctx.traceparent`, script
  workers get `TRACEPARENT`. OTLP over gRPC or HTTP, configured by the standard `OTEL_*`
  variables; the `/metrics` metrics are exported too. Off by default, near zero cost when off.
- Helm chart in `deploy/helm/z-strawberries`: single server or a 3 or 5 node cluster as a
  StatefulSet with stable network ids, a volume per pod and a headless service; probes on
  `/livez` and `/readyz`, a preStop `node drain`, a grace period derived from the shutdown
  timeout, a PodDisruptionBudget, non-root read-only pods, Secrets for API keys, encryption
  keys and S3 credentials, and optional Ingress, ServiceMonitor and OpenTelemetry settings.
- Off-site backups to S3, MinIO, Cloudflare R2 and other S3-compatible stores
  (docs/backups.md). Scheduled (`ZSTRAWBERRIES_BACKUP_EVERY_MINUTES`) and on demand
  (`POST /backups`, `z-strawberries backups now`, a Back up now button on the Backup page),
  with retention by count and age. Every file is uploaded with its SHA-256 in a manifest
  written last. `z-strawberries backups verify` checks a backup and `backups restore ID --to
  DIR` rebuilds a data directory, refusing damaged backups. Metrics
  `zstrawberries_backup_last_success_timestamp_seconds`, `_last_bytes` and `_failures_total`.
- Encryption at rest (docs/encryption.md). `ZSTRAWBERRIES_ENCRYPTION=on` encrypts every new
  line of the log and snapshots, and in a cluster every Raft change and snapshot, with
  AES-256-GCM, so off-site backups are encrypted too. Keys come from the environment, a file
  or a command (a KMS or Vault hook); each line names its key, so keys rotate without
  rewriting data. Turning it on for an existing data directory keeps old lines readable. Off
  by default.
- Access control covers the routes of alerts, force kill and off-site backups: reading alerts
  and the backup status needs a viewer, acknowledging incidents, `POST /jobs/{id}/kill` and
  `POST /backups` an operator, alert rules and channels an admin; all of them are audited.
  The Slack routes are in the permission table as signature-checked public routes, and
  changes made from Slack are audited with the Slack user as actor.
- Encryption at rest also covers the access control state: `<data dir>/security` on a single
  server, and the access control changes and snapshot part of the meta group in a cluster.
- Traces show force kills (a `killed` span and `zs.killed` on the job span) and stuck jobs
  (a `stuck` span).
- The Helm chart takes the settings of alerts (SMTP), the Slack app, SSO and the assistant,
  with their secrets from a Secret of yours or the chart's.

### Changed
- The console (`POST /console`) needs an admin; MCP and the assistant need an organization
  role (viewer to read, operator for write tools and Confirm, admin for the business
  context). With only the server's own keys, as before, nothing changes: they are admin
  keys. Without keys and SSO the server stays open, as before.
- Cluster protocol version 6. Until every node runs it, creating keys or users answers 409
  and audit records wait in memory. Old logs, snapshots and settings are read as before.
- Cluster protocol version 7: encrypted Raft changes are written only once every node runs a
  version that reads them.
- Job JSON has a new optional `trace` field, and `POST /jobs` a new optional `traceparent`.
- With access control on, an empty `ZSTRAWBERRIES_SLACK_WRITE_USERS` lets nobody make
  changes from Slack (before: everybody), and acknowledging an incident from Slack needs the
  list too.

## [0.11.0] - 2026-12-16

### Added
- Unique jobs: `uniqueKey`, or `unique.fields` to build the key from the handler and
  payload fields, with a scope (`Queued`: while it waits, `Active`: until it ended,
  `Window`: for `windowSeconds`) and `onConflict` (`Reject`: 409 with the holder's `jobId`,
  `ReturnExisting`: the holder). The key is saved with the job, so it holds after a restart
  and on a new cluster leader, which decides it against the replicated jobs. Recurring
  runs skip while the last run holds the key; bulk rows with a taken key count as
  existing; running an ended job again is a 409 while another job holds its key. The job
  page shows the key; `z-strawberries enqueue --unique KEY | --unique-fields F,G
  [--unique-scope] [--unique-window] [--on-conflict]`.
- Job priority 0 to 9 (`low` 0, `normal` 5, `high` 7, `critical` 9) inside a queue: higher
  starts first, arrival order within a priority, and aging (queue `agingSeconds`, default
  60, one level per wait) so a low job is never starved. `GET /jobs?priority=`, a Priority
  column and filter on the Jobs page, `--priority` on `enqueue` and `jobs`.
- Stuck jobs: `stuckAfterSeconds` (queue or job) marks a running job with no timeline line
  and no heartbeat (`ctx.heartbeat`; a script's output lines count) for that long: a
  `Stuck` event, `stuck` and `idleSeconds` in `GET /busy`, a stuck count per queue, the
  metrics `zstrawberries_jobs_stuck` and `_stuck_total`, and a mark on the Busy page and
  queue cards. It is only marked, never stopped.
- Runtime limit over all attempts (`maxRuntimeSeconds`, queue or job): a job past it fails
  with the code `runtime_limit` and is not retried.
- Force kill: `POST /jobs/{id}/kill`, `z-strawberries kill ID` and a Kill button on the Busy
  and job pages end a running job at once as `Failed` (code `killed`), not run again,
  without waiting for a handler that ignores interruption. A stop, interrupt, timeout or
  runtime limit the handler ignores for `killAfterSeconds` (queue, default 30) becomes a
  kill. A `Killed` event warns that a side effect it had started may still finish; metrics
  `zstrawberries_jobs_killed_total{code}` and `zstrawberries_zombie_fibers`.
- `z-strawberries queue update NAME [options]` changes only the options given. The queue
  editor on the Projects page takes the runtime and stuck limits.
- The `busy_jobs` and `get_job` assistant and MCP tools show stuck jobs, idle time,
  priority, unique key and limits. The clients take the new enqueue fields, give a 409's
  holder (`job_id`, `jobId`, `JobID`) and have `kill`.
- Alerts and notifications. Alert rules per project: a job failed (some queues, handlers or
  error codes, or only after its last attempt), a failure rate over a window, a backlog
  (oldest wait, or the saturation hint), a stuck or silent job, a queue paused too long, and
  in a cluster a node not ready or a project without a leader. Each rule has a severity, a
  cooldown, grouping (one incident sends one message, later occurrences only count, and a
  "resolved" message follows), reminders and quiet hours. Channels: Slack (incoming webhook
  or bot token), a generic webhook (JSON signed with HMAC-SHA256, retries with backoff and a
  stable delivery id), email over SMTP and Microsoft Teams. Secrets are masked in every
  answer and log. An Alerts page in the dashboard (rules, channels with Send test,
  incidents with Acknowledge), `GET/POST/PUT/DELETE /alerts...`, and `z-strawberries alerts`
  commands. Kept in the project's log; in a cluster only the project's leader runs the
  rules, and a new leader sends exactly the messages the old one did not. See
  docs/alerts.md.
- A Slack app: `/zs status`, `/zs busy`, `/zs alerts`, `/zs retry <job>`, `/zs pause` and
  `/zs resume`, mentions and direct messages answered in a thread, questions answered by the
  assistant with its tools and business context (setup help without an API key), and
  Open, Acknowledge, Retry failed and Pause queue buttons on alert messages. Every request
  is checked with Slack's signing secret; changes need `ZSTRAWBERRIES_AI_WRITE=on` and a
  click on Confirm. See docs/slack.md for the app manifest, scopes and settings.
- The assistant and MCP server have an `alert_incidents` tool.
- A `JobStuck` alert rule also fires for a job the engine marked stuck (`stuckAfterSeconds`),
  and counts heartbeats as activity; `/zs busy` marks and counts stuck jobs.

### Changed
- A project's queue changes (settings, new and removed queues) apply in the running
  engine: no restart, no running job interrupted, waiting jobs keep their place. A queue
  removed while paused and added again with the same name is no longer paused, and an
  engine that starts forgets pauses of queues it does not have. Removing a queue with
  unfinished jobs is still refused with 409.
- A queue's workers take from one shared list instead of one lane each: a free worker
  takes the best job whose key is not busy, so one slow key no longer holds up other keys
  that hashed to its lane. Jobs of one key still run one at a time and in order. `capacity`
  now limits the waiting jobs of the whole queue (before: of each lane); `lanes` in
  `GET /queues` counts waiting jobs per worker as before.
- Cluster protocol version 4: unique jobs and the `Stuck` and `Killed` events are written
  once every node runs it; until then a unique enqueue is a 409 and the events are `Log`
  lines.
- A stop or interrupt of a job that does not respond now ends after `killAfterSeconds`
  (force kill) instead of waiting for the handler forever.
- Cluster protocol version 5: alert rules, channels and incidents are new log entries. They
  are written only once every node runs this version; until then changing alerts answers
  409.

## [0.10.0] - 2026-12-16

### Added
- Busy: what runs right now, like Sidekiq's Busy tab. `GET /busy`, a Busy page in the
  dashboard (updates every 2 s) and `z-strawberries busy [--project P]` list every running
  job of every project, longest running first: project, queue, handler, node, start, how
  long it runs, attempt, progress, its newest timeline line, CPU and memory, with Stop and
  Interrupt buttons. In a cluster the node that answers asks every other node; a node that
  does not answer is named and the list is marked partial.
- Pause and resume one queue of a project: `POST /queues/{name}/pause` and `.../resume`,
  `z-strawberries queue pause NAME` and `queue resume NAME`, a Pause button on the
  dashboard's queue cards. A paused queue accepts jobs and starts none; running jobs end.
  The pause is kept in the project's log, so it survives restarts and failover. Paused
  queues show on the Busy page, in `GET /quiet` (`pausedQueues`) and `quiet status`.
- Saturation metrics, sampled every 5 s: `zstrawberries_queue_workers`, `_busy_workers`,
  `_waiting`, `_held`, `_oldest_wait_seconds`, `_paused`, `_saturated_seconds` and
  `zstrawberries_project_leader`, with `project`, `queue` and `node` labels. `GET /queues`
  answers `saturation` with a scaling hint (all lanes busy for 5 minutes, held by the rate
  limit, or a growing wait), shown on the queue cards and by `z-strawberries queues`.
  Example Prometheus alerts in docs/operations.md.
- Cluster page in the dashboard: every node (ready, draining, versions, projects it leads,
  running jobs, CPU, memory) with Drain and Undrain buttons, and where each project runs.
  `GET /cluster/overview`; `GET /cluster` answers `appVersion`, `running`, `cpu`,
  `heapUsed`, `heapMax`, `startedAt` and `leading` too.
- AI tools: `busy_jobs` (read), `pause_queue` and `resume_queue` (write mode only).
- Cluster protocol version 3: a pause is written to the log only once every node runs
  0.10.0 (until then pausing answers 409). Older logs replay unchanged.

### Changed
- Job metrics (`zstrawberries_jobs_*`, `zstrawberries_job_duration_ms`,
  `zstrawberries_queue_waiting_bytes`) carry `project` and `node` labels besides `queue`.
  Before, queues of the same name in different projects shared one series. Queries and
  alerts that match labels exactly need updating.

## [0.9.0] - 2026-12-16

### Added
- Ask questions about the job system in plain language. A built-in MCP server at `POST /mcp`
  (Streamable HTTP, JSON-RPC, protected by the API keys, works in a cluster) gives Claude
  Code, Claude Desktop and other MCP clients tools to list projects, see queues, search jobs,
  read a job with its timeline, group recent failures, list scheduled jobs, check server and
  cluster health, sum up metrics and list batches. Read-only by default;
  `ZSTRAWBERRIES_AI_WRITE=on` adds retry, retry many, stop, cancel and quiet.
- A built-in assistant on the same tools, using the Claude API (official Anthropic Java SDK):
  the dashboard's Ask page (chat, job links, the tools each answer used, starter questions),
  `POST /assistant/chat` and `z-strawberries ask "..."`. On with `ANTHROPIC_API_KEY`; model
  and effort set by `ZSTRAWBERRIES_AI_MODEL` and `ZSTRAWBERRIES_AI_EFFORT`. In write mode it
  proposes changes and runs them only after a Confirm (`POST /assistant/confirm`).
- The business context: Markdown about what projects, queues and handlers mean, who owns them
  and which runbook applies, from `ZSTRAWBERRIES_AI_CONTEXT_FILE` or edited in the Ask page's
  settings (`GET`/`PUT /assistant/context`). Text saved in the dashboard is kept in the log
  and replicated to every cluster node; older logs replay unchanged. See docs/ai.md.
- Cluster protocol version 2: the business context is saved in the log only once every node
  runs 0.9.0 (until then saving it answers 409).

## [0.8.0] - 2026-12-16

### Added
- Cluster mode: graceful handover. A stop signal, a drain and the rebalancer move each
  project a node leads on its own: the project goes quiet, its running jobs end (up to
  `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS`), the old leader releases its lease in the log and
  Raft makes the new leader at once. The new leader starts within about a second instead of
  after an election timeout plus the 5 s lease wait; it skips the wait only when no other
  leader can have run a job since the release, and waits as before in every other case.
- Cluster mode: drain a node before maintenance. `z-strawberries node drain n1 [--wait]`,
  `node undrain n1` and `node n1`; `POST /cluster/nodes/{id}/drain`, `.../undrain` and
  `GET /cluster/nodes/{id}`, callable on any node. A drained node leads nothing but still
  votes and keeps a full copy.
- Cluster mode: rebalancing. When a node comes back, the projects it prefers are handed back
  to it gracefully, one at a time per node, once it has been ready for 30 s. A rebalancing
  never interrupts a job. `ZSTRAWBERRIES_REBALANCE=off` turns it off.
- `GET /livez` and `GET /readyz`, public probes for load balancers and Kubernetes. A cluster
  node is not ready while it starts, catches up, drains or stops; a single server while it
  stops. Probe settings for Kubernetes and load balancers in docs/deployment.md.
- Cluster mode: safe rolling upgrades from now on. Every node reports its cluster protocol
  version; the cluster version (in `GET /cluster`) rises only when every node runs the new
  version, and new kinds of log entries are written only after that. A node older than the
  cluster version refuses to start.
- `GET /cluster` shows `version`, `clusterVersion`, `ready`, `draining`, each project's
  `engine` on this node and `unreadableEntries`; the metric
  `zstrawberries_raft_unreadable_entries_total{group}` counts the same. Alert above 0.

### Changed
- Cluster mode: a stop signal no longer quiets every project of the node for up to the
  shutdown timeout. Each project waits only for its own running jobs; idle ones move at once.
- Cluster mode: all nodes have the same Raft priority (an existing group is changed by the
  first 0.8.0 node that leads it). Leaders move only by graceful handover, never by Ratis' own
  priority hand-back, which would have cut off the old leader's running jobs.
- The upgrade from 0.7.0 is a normal rolling restart. Until the last node runs 0.8.0, new
  leaders still wait out the lease and nothing is rebalanced. Going back to 0.7.0 after
  that is not supported.

### Fixed
- Cluster mode: a node that comes back after a restart gets the projects it prefers back.
  Before, they stayed on the nodes that took them over, so after a rolling restart a few
  nodes led everything (the docs said otherwise).
- Cluster mode: one Raft log change that a node can not read (for example one written by a
  newer node) no longer makes it skip the whole batch around it silently. It skips only that
  change, logs a warning and counts it.
- docs/deployment.md said that restarting the followers first moves each project's
  leadership only once; leadership did not move back at all.

## [0.7.0] - 2026-12-16

### Added
- Quiet mode, like Sidekiq's: no new job and no new attempt of a failed job starts, in any
  project, while running jobs go on to their end. New jobs are still accepted and wait.
  `POST /quiet`, `POST /resume` and `GET /quiet`; `z-strawberries quiet [--wait]`,
  `quiet status` and `resume`; a Quiet button on the dashboard's server card and a banner
  on every page while it is on.
- Graceful stop: a stop signal (SIGTERM, Ctrl-C) makes the server quiet and waits up to
  `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS` (25 by default) for running jobs, answering the
  API meanwhile. Restarts and rolling updates of a cluster no longer cut jobs off; a job
  still running after the timeout runs again on the next start, from its last saved step.

### Fixed
- Two timing tests (rate limit gaps, per-job CPU) no longer fail now and then on a busy
  machine.

## [0.6.0] - 2026-12-16

### Added
- Cluster mode: a job never runs on two nodes at once. A leader runs jobs only while it
  holds a lease renewed through the majority; cut off from it, the leader stops its workers
  within 3/5 of the lease, and a new leader waits one whole lease before it starts jobs.
  `ZSTRAWBERRIES_LEADER_LEASE_MS` sets the lease (5000 by default).

### Changed
- Cluster mode: failover takes one lease longer (5 s by default), the time a new leader
  waits before it runs jobs.
- A shorter README: what it is, features, installation, usage and links to the docs.
  Screenshots stay in [docs/screenshots.md](docs/screenshots.md).

## [0.5.1] - 2026-12-16

### Added
- Back pressure at the door: when the store's write queue is full (fsync is slower than the
  jobs coming in), requests that add jobs get `503` with `Retry-After: 1` at once instead of
  waiting in memory. Reads, stops and cancels still go through.
- Store metrics: `zstrawberries_store_fsync_ms` (time per batch write and fsync),
  `zstrawberries_store_batch_size` and `zstrawberries_store_pending_writes`, so a slow disk
  shows up before memory does.

## [0.5.0] - 2026-12-15

### Fixed
- Running a stopped job again does every step again. Stopping undoes a run's side effects,
  so the steps that run saved are now cleared too (the timeline says so); before, the run
  again skipped them and the rows the stop had deleted were never written again.
  Interrupting still keeps both.
- A job's side effects are numbered across all its runs. A run again no longer overwrites
  the side effects (and undos) of the run before it.
- A request the server can not read (not JSON, a missing field, a number in `payload`, a
  query parameter that is not a number, a missing `confirm`) gets the documented JSON error
  with a reason, like `{"message":"handler is missing"}`, not an HTML "Codec Error" page.
- Dashboard: live updates no longer take the keyboard focus away or make the page jump.
  Tables and cards on Overview, Jobs, Scheduled, Usage, Projects and the recent jobs are
  updated in place, row by row, and the last answer stays on screen while a new one loads.
  Scheduled reloads only for events that change schedules.
- Python and Ruby script workers report progress while they run (their output is no longer
  buffered), and the lines printed before a run was stopped are kept.
- A queue's rate limit holds in any window of its length, also across a window's edge
  (before, up to twice the limit could start around it).
- Jobs held back by a rate limit are counted as waiting; the queue card says how many the
  limit holds (`heldByRate` in `GET /queues`).
- The Jobs page and `GET /jobs` page through all jobs: "Show 500 older jobs" in the
  dashboard, `offset` in the API and `--offset` in the command line. The dashboard's search
  looks through all jobs of the project, not only the newest 500.
- Dashboard links carry the project (`?project=shop`), so a shared link opens the job in
  the right project. A job that is not found is looked up in the other projects, with a link
  to it.
- Usage: the Handler column is shown on tablets and phones, and every bar has the same
  width.
- The New project form fits a phone screen again.
- Unknown filter values are errors, not an empty list: `GET /jobs` and `GET /usage` answer
  400 for an unknown status or a bad number and 404 for an unknown queue; so does the
  command line.
- A script worker's test run shows the error code a job would fail with (like
  `memory_limit`), and its peak memory and CPU time. A saved worker's test starts from the
  payload of its last test, not from the template's example.
- Command line: a command with missing or extra arguments prints its own usage, not the
  whole help.
- The worker name hint states the real rule (lowercase letters, digits, `_` and `-`) and the
  form checks it before saving. The language of a script worker may be written in any case
  (`python`).
- Every attempt starts with its own Started event ("attempt 2"), and Failed names the error
  code.
- Saved progress is listed in number order (row 2 before row 10); the command line leaves
  the section out when nothing is saved.
- The command line uses the dashboard's words: "-" for a job without progress, "kept" for
  side effects that were not undone.
- An unknown dashboard address shows "No page at ..." with links to the pages, not the
  Overview.
- Publishing to a topic without subscribers says that no job was created. Adding a
  subscriber with an unknown handler is a 400, like enqueueing one.
- The Projects page is titled "Projects", with the organization under it.
- An address with a project name that is not valid (like `?project=a%2Fb`) no longer reloads
  the page without end: the dashboard says the project does not exist and shows the current
  one, switches at most once per address, and forgets a bad saved project.
- A running job's page and the Batches pages keep the keyboard focus (also on "Stop and
  revert") while they update: buttons, facts and rows are updated in place.
- Retries wait for the queue's rate limit like first attempts, so a failing campaign does
  not start more jobs than the limit allows.
- `POST /projects` and `PUT /projects/{name}` take the short queue form from the docs: a
  queue needs only its name, the rest has the command line's defaults.
- A body sent without `Content-Type: application/json` (curl `-d`) gets "send the body as
  JSON with Content-Type: application/json" instead of an internal text.
- A worker's test run that was stopped for memory says so, not "stopped (timeout)".

### Changed
- **Behavior change:** a time more than 60 s in the past (`runAt`, `runAtLocal`, `--at`, the
  dashboard's "At a time") is refused with 400 and a message that says how to run the job
  now. Before, it ran the job at once without a word. Send no time (or `delaySeconds: 0`) to
  run a job now.
- Usage ranks two memory measures apart: "Most memory" lists script workers by peak
  resident memory, and "Most allocated" lists Scala handlers by the bytes they allocated.
  `GET /usage` answers a new `allocated` list next to `memory`; `z-strawberries top --by
  allocated` shows it.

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
