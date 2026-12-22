# HTTP API

Base URL: `http://localhost:8080` by default. Request and response bodies are JSON; send
`Content-Type: application/json` with every request body. The full OpenAPI document is
served at `/openapi.json` (OpenAPI 3.1) with an interactive reference at `/docs`. The
document groups operations by tag (Jobs, Queues, Topics, Workflows, Monitoring, Alerts), gives each
an `operationId` for client generators, and describes every error response and the
`apiKey` (HTTP Bearer) security scheme. Generate a client with any OpenAPI generator, for
example `openapi-generator-cli generate -i http://localhost:8080/openapi.json -g kotlin`.

When the server has API keys (`ZSTRAWBERRIES_API_KEYS`) or SSO, send a key with every
request: `Authorization: Bearer <key>`. Without a valid key the API, `/events` and
`/metrics` answer `401`; a key whose role is too low for the call answers `403` with the
role it needs (`jobs.retry needs role operator in project shop; ci has viewer there`).
Every answer carries `X-Request-Id` (the one sent, or a new one), which the audit log
records. Roles, named keys (`/auth/keys`), SSO users (`/auth/users`), the audit log
(`/audit`) and their endpoints are described in [security.md](security.md); they are in
`/openapi.json` under the Access tag.

## Organization and projects

A server belongs to one organization (`ZSTRAWBERRIES_ORG`, set at build or start). The
organization has projects; each has its own queues, workers, jobs, topics, backups and log.
Every call below goes to one project:

- the path prefix `/projects/<name>/...`, for example `GET /projects/shop/jobs`, or
- the header `X-Project: shop` on the plain path (`GET /jobs`), or
- without either, the built-in project `default`.

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/org` | The organization, its projects with their queues and job counts, and in a cluster each project's leader | |
| GET | `/projects` | The projects | |
| POST | `/projects` | Create a project: `{"name":"shop","title":"Web shop","queues":[{"name":"emails","partitions":4}]}`. A queue needs only its `name`; the rest default as in the command line: `partitions` 1, `maxAttempts` 3, `backoffMillis` 1000, `timeoutSeconds` 300, `strategy` `BackPressure`, no `capacity` (unbounded) | 400 bad name or queues, 409 the name is taken |
| GET | `/projects/{name}` | One project | 404 |
| PUT | `/projects/{name}` | `{"title":...}` and/or `{"queues":[...]}`: replaces the queues, applied at once in the running project without a restart (see [Live queue changes](#live-queue-changes)); a removed queue must have no unfinished jobs | 400, 404, 409 for `default` or a removed queue with unfinished jobs |
| DELETE | `/projects/{name}?confirm={name}` | Remove a project with its jobs, topics and log | 400 without `confirm`, 404 |

The project `default` can not be changed or removed (`409`): its queues come from the server's code.

## Script workers and bulk enqueue

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/scripts` | Script workers, `enabled` (`ZSTRAWBERRIES_SCRIPTS`), and the languages the server found | |
| POST | `/scripts` | Create: `{"name":"send-welcome","language":"Python","code":"...","description":"","timeoutSeconds":300,"memoryMb":256}`. A name is lowercase letters, digits, `_` and `-`; the language may be written in any case (`python`) | 400 bad name, empty code, language not found; 409 name taken, a handler in the code, or scripts off |
| GET | `/scripts/{name}` | One script worker with its code | 404 |
| PUT | `/scripts/{name}` | Change `language`, `code`, `description`, `timeoutSeconds` or `memoryMb` (0: no limit) | 400, 404, 409 scripts off |
| DELETE | `/scripts/{name}` | Remove it | 404, 409 while unfinished jobs use it |
| POST | `/scripts/{name}/test` | Run once: `{"payload":{...}}`, or with `code` and `language` for unsaved code. Answers `ok`, `exitCode`, `millis`, `output`, `progress`, `errorCode` (the code a job would fail with, like `memory_limit` or `timeout`), `error`, `peakRssBytes` and `cpuMillis` (what the run used, to choose `memoryMb`) | 400, 404, 409 scripts off |
| POST | `/jobs/bulk` | One job per payload: `{"queue":"emails","handler":"send-welcome","payloads":[{...}],"keyField":"app_id","runAt":1767171600000,"spreadSeconds":3600,"idempotencyPrefix":"welcome-dec"}`. Answers `enqueued`, `existing` (rows whose key already had a job), first and last id and run time. At most 100,000 | 400, 404 unknown queue |

A script reads the payload as JSON on stdin (also `$ZS_PAYLOAD`; and `$ZS_JOB_ID`,
`$ZS_QUEUE`, `$ZS_HANDLER`, `$ZS_ATTEMPT`, `$ZS_CHECKPOINTS`). Lines it prints on stdout:
`progress: N`, `checkpoint: key=value`, `error_code: CODE`; other lines go to the timeline.
Exit code 0 is success; any other ends the attempt with the error code (default
`script_failed`) for the retry rules. Python and Ruby scripts run with their output
unbuffered, so `progress:` lines arrive while the script runs; in other languages flush
stdout after each such line.

## Batches and running jobs again

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/batches` | Every batch (the jobs of one bulk enqueue) with its progress, newest first | |
| GET | `/batches/{id}` | One batch: `total`, `finished`, `succeeded`, `failed`, `counts` by status, `done`, `endedAt`, `onComplete` and `callbackJobId` | 404 |
| POST | `/batches/{id}/retry` | Run the batch's jobs that ended without success again. The callback is not enqueued a second time | 404 |
| POST | `/jobs/{id}/retry` | Run an ended job (`Failed`, `Stopped`, `Interrupted`, `Cancelled`, `Dropped`) again from its first attempt. Its saved steps are kept, except those of a run that was stopped (its side effects were undone, so those steps run again) | 404, 409 not ended, succeeded or recurring |
| POST | `/jobs/retry` | Run many ended jobs again: `{"queue":"emails","handler":"send-welcome","errorCode":"smtp_down","batch":"batch-3f9a1c2e","statuses":["Failed"],"ids":[],"dryRun":true}`; every filter is optional and `statuses` is `Failed` unless given. Answers `retried`, `dropped` (found a full queue), `skipped` (recurring), the first 100 `ids` and a `message` | 400 a status that can not be run again |

`POST /jobs/bulk` also takes `idempotencyKeys`, one key per payload (instead of
`idempotencyPrefix`; the tail command uses it), and `batchName` and `onComplete` (`{"queue":"reports","handler":"campaign_report","payload":{}}`)
and answers with `batchId`. The callback job gets `batch_id`, `batch_total`,
`batch_succeeded` and `batch_failed` added to its payload and is enqueued once (idempotency
key `batch:<id>:done`). `GET /jobs?batch=ID` lists the jobs of a batch.

## Files

Files for the `stream_import` handler ([stream-imports.md](stream-imports.md)). A file
belongs to the project and is kept on the node that received it.

| Method | Path | Description | Errors |
|---|---|---|---|
| POST | `/files?name=users.csv` | The request body is the raw file, written to disk as it arrives. Answers 201 with `id`, `name`, `bytes`, `sha256`, `createdAt`; the job's source is then `upload:<id>`. Deleted `ZSTRAWBERRIES_UPLOAD_KEEP_DAYS` (7) days later | 413 larger than `ZSTRAWBERRIES_UPLOAD_MAX_MB` (2048) |
| GET | `/files` | The project's files on this node, newest first | |
| DELETE | `/files/{id}` | Remove a file | 404 |

## Resource use

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/usage?limit=10&running=false&queue=emails` | The jobs that used the most CPU (`cpu`), the script workers with the highest peak memory (`memory`) and the Scala handlers that allocated the most (`allocated`), biggest first. Each row: `id`, `queue`, `handler`, `status`, `running`, `cpuMillis`, `allocatedBytes`, `peakRssBytes`, `memoryBytes`, `updatedAt`. Also `running` (jobs measured now), `measured` and `jvmMeasured`. `limit` is 1 to 1000 | 400 bad `limit` or `running`, 404 unknown queue |

How it is measured:

- **Scala handlers** share the server's JVM, so the operating system can not tell them
  apart. A ZIO supervisor reads the thread's CPU time and allocated bytes each time a fiber
  of the job starts running on a thread, and adds the difference when it leaves. Fibers the
  handler forks count for the same job. `memoryBytes` is the memory the job **allocated**
  (the garbage collector frees it again): a job that allocates much is the one that makes
  the heap and the GC busy. These jobs are listed in `allocated`.
- **Script workers** are processes: their CPU time and resident memory (with the programs
  they start) are sampled five times a second, and `memoryBytes` is the **peak**. These
  jobs are listed in `memory`. Peak memory and allocated bytes are different measures, so
  they are never ranked in one list.
- A running job shows what it used so far. When it ends, its numbers are saved on the job
  as `usage` (`cpuMillis`, `allocatedBytes`, `peakRssBytes`) and stay in the list.

## Queue limits

A queue (in a project's `queues`, or the server's setup) takes three optional limits:

| Field | Example | Meaning |
|---|---|---|
| `rateLimit` | `{"jobs":100,"perSeconds":60}` | At most `jobs` jobs start in any `perSeconds` seconds (a sliding window, so also across a window's edge), over all lanes; the others wait in the queue. A retry is a start too and waits its turn |
| `maxPayloadKb` | `64` | A job whose payload JSON is bigger is refused with 400 (a bulk enqueue names the row) |
| `memoryMb` | `256` | The payloads of the waiting jobs use at most this much. When it is used up the queue's `strategy` decides: wait (`BackPressure`), drop the new job with 429 (`Dropping`) or drop the oldest waiting jobs (`Sliding`) |

`external: true` makes a queue external: pull workers outside the server lease its jobs and
the server runs none of them ([Pull workers](#pull-workers)).

The runtime, stuck and kill settings are in [Stuck jobs, runtime limits and force
kill](#stuck-jobs-runtime-limits-and-force-kill), `agingSeconds` in [Priority and order in a
queue](#priority-and-order-in-a-queue).

`GET /queues` answers `waitingBytes` for each queue, and `heldByRate`: the jobs held back by
the rate limit. They are counted in `waiting` too, as they have not started. A script worker takes `memoryMb` too
(16 or more; in a change, 0 removes it): a run that uses more is stopped and the job fails
with the error code `memory_limit`.

## Live queue changes

A change of a project's queues (`PUT /projects/{name}`, `queue add|update|remove` in the
command line, the Projects page) applies in the running project, without restarting it and
without interrupting a running job:

- A changed queue takes its new settings at once. Running jobs keep the settings they
  started with (timeout, attempts); the next job that starts uses the new ones. A new rate
  limit applies to the next start, also for a job that already waits for the old one. More
  `partitions` start more workers at once; fewer let the extra workers end after their
  current job. Waiting jobs stay where they are and keep their order.
- A new queue gets its workers at once. A pause left over from an earlier queue of the
  same name is cleared: a queue removed while paused and added again starts unpaused.
- A queue is removed only when it has no unfinished job (scheduled, waiting or running):
  otherwise the change is refused with `409` and names the queues. The server does not wait
  for those jobs within the request: a job may run for hours, and in a cluster the change
  must be valid on whichever node leads next. To remove a busy queue, pause it, let its jobs
  finish (or delete them), then remove it. A job that comes in during the removal fails with
  a message that says so.

- `external` switches a queue between the server's workers and pull workers: internal to
  external lets the server's workers end after their current job, and the waiting jobs wait
  for a lease; external to internal starts the server's workers for the waiting jobs. A
  leased job finishes under its lease ([workers.md](workers.md#external-queues)).

In a cluster the change is committed to the project list and the project's leader applies
it the same way, within a quarter of a second.

## Pull workers

A queue with `external: true` is run by workers outside the server (a Rails, Node, Python or
PHP app) that lease its jobs; [workers.md](workers.md) has the protocol, the lease semantics
and an example worker loop.

| Method | Path | Description | Errors |
|---|---|---|---|
| POST | `/workers/lease` | `{"worker":"host-1:4242","queues":["default","mailers"],"max":5,"leaseSeconds":60,"waitSeconds":20}`: long-poll for up to `max` jobs of these external queues; answers as soon as one is leased, or after `waitSeconds` (at most 30) with `{"jobs":[]}`. Each job has `id`, `queue`, `handler`, `payload`, `attempt`, `maxAttempts`, `leaseToken`, `leaseExpiresAt` and `timeoutSeconds`; it is `Running` | 400 a queue that is not external or a bad value, 404 unknown queue |
| POST | `/jobs/{id}/heartbeat` | `{"leaseToken":"...","leaseSeconds":60,"progress":42}`: extends the lease; answers `{"ok":true,"stop":false,"leaseExpiresAt":...}`, `stop` true when the job was stopped (abort it and fail it) | 400, 409 `lease_lost` |
| POST | `/jobs/{id}/complete` | `{"leaseToken":"...","result":{...}}`: the attempt succeeded; `result` is kept as the checkpoint `result` | 409 `lease_lost` (also when the job was stopped meanwhile) |
| POST | `/jobs/{id}/fail` | `{"leaseToken":"...","error_class":"RuntimeError","error":"boom","backtrace":[...],"retry":true,"service":"urmcore"}`: the attempt failed with `RuntimeError: boom` (code `RuntimeError` for retry rules); grouped like a webhook's failure answer, with the backtrace kept in the job's `failures`; `retry: false` fails the job now; `service` counts for the circuit `service:<name>` | 409 `lease_lost` |
| POST | `/jobs/{id}/release` | `{"leaseToken":"..."}`: hands the job back (a worker that shuts down): the attempt does not count and the job is `Enqueued` in its queue again | 409 `lease_lost` |
| GET | `/workers` | The pull workers that called lately: `name`, `queues`, `firstSeenAt`, `lastSeenAt`, `polling`, and the `jobs` each holds | |

A lease that is not extended in time fails the attempt with the error class `LeaseExpired`.
The 409 of these calls is `{"error":"lease_lost","message":"..."}`.

## Priority and order in a queue

A job has a `priority` from 0 (lowest) to 9 (highest); the default is 5. The command line
and the dashboard also take the names `low` (0), `normal` (5), `high` (7) and `critical`
(9). In a queue a higher priority starts first; jobs of one priority start in the order
they came in. Waiting raises a job's rank: every `agingSeconds` (a queue setting, default
60) it waited counts as one priority level, so a low job is never starved: it is passed
only by higher jobs that came in less than `agingSeconds` per level after it, and waits at
most `9 x agingSeconds` longer than it would without priorities.

Jobs with the same partition `key` never run at the same time and start in the order they
came in, whatever their priority: a later job of a key is never ranked before an earlier
one. `partitions` is the number of workers of a queue; they all take from one list, so a
free worker takes the best job whose key is not busy. `lanes` in `GET /queues` counts the
waiting jobs per worker as before (a key always counts in one), for the dashboard's bars.
`capacity` limits the waiting jobs of the whole queue.

## Unique jobs

A unique job has a key that no other job of the project may hold at the same time. Give
the key with `uniqueKey`, or let the server build it from the handler and payload fields
with `unique.fields` (`["user"]` gives `send_report:{"user":"7"}`; an empty list uses the
whole payload). Not both.

```json
POST /jobs
{"queue": "reports", "handler": "send_report", "payload": {"user": "7"},
 "unique": {"fields": ["user"], "scope": "Active", "onConflict": "Reject"}}
```

| Field | Default | Meaning |
|---|---|---|
| `uniqueKey` | | the key, at most 500 characters |
| `unique.fields` | | build the key from these payload fields (they must be in the payload) |
| `unique.scope` | `Active` | how long a job holds its key: `Queued` while it waits (scheduled or enqueued), `Active` until it has ended, `Window` for `windowSeconds` after it was enqueued, also after it ended |
| `unique.windowSeconds` | | the window, 1 or more; only with `Window` |
| `unique.onConflict` | `Reject` | `Reject`: `409` with the holder's id in `jobId`; `ReturnExisting`: answer `200` with the job that holds the key, nothing new is enqueued |

```json
409 {"message": "job 1cf0d6ef-... holds the unique key 'send_report:{\"user\":\"7\"}' (Running; it holds it until it has ended)",
     "jobId": "1cf0d6ef-..."}
```

The job saves its key and scope (`unique` on the job), so the key is held across a restart
and, in a cluster, on a new leader: the project's leader decides against the project's
replicated jobs, one enqueue of a key at a time. A recurring job holds its key itself, and
each run copies it: a run whose key is still held (the last run has not ended) is skipped,
and the template's timeline says so. Running an ended job again by hand is a `409` while
another job holds its key. In a bulk enqueue with `unique` each row gets its own key; a row
whose key is held counts as `existing`. Flow and race steps can not be unique. Until every
cluster node runs 0.11.0 or later (cluster protocol 4), a unique enqueue is a `409`.

## Stuck jobs, runtime limits and force kill

| Setting | On | Default | Meaning |
|---|---|---|---|
| `stuckAfterSeconds` | job, queue | none | a running job with no activity this long is marked stuck |
| `maxRuntimeSeconds` | job, queue | none | the job may run this long over all its attempts, the waits between them included |
| `killAfterSeconds` | queue | 30 | a stop, interrupt, timeout or runtime limit waits this long for the handler to end, then force kills the job |
| `agingSeconds` | queue | 60 | waiting this long counts as one priority level (see above) |

The job's own value wins over its queue's. Activity is a timeline line (`ctx.log`, a step,
an HTTP call, SQL) or `ctx.heartbeat`; a script worker's every output line counts too. A
stuck job gets a `Stuck` event, the flag `stuck` (with `idleSeconds`) in `GET /busy`, the
count `stuck` in `GET /queues` and the metrics `zstrawberries_jobs_stuck` (gauge, per queue)
and `zstrawberries_jobs_stuck_total`. It is not stopped: a long call without output may be
fine. When it shows activity again, its timeline says so and the mark goes.

A job past its `maxRuntimeSeconds` is interrupted and ends `Failed` with the error code
`runtime_limit`; it is not retried. A job that already used up its time before a restart
fails without starting again.

`POST /jobs/{id}/kill` ends a running job at once: it is closed `Failed` with the error code
`killed` and not run again, without waiting for its handler. Use it for a job that does not
respond to stop or interrupt (a call that ignores interruption). A stop, interrupt, timeout
or runtime limit the handler ignores for `killAfterSeconds` turns into the same kill (error
codes `killed`, `timeout`, `runtime_limit`). The handler's fiber is left behind and may
still finish a side effect it had started (an HTTP call, a query): check that before you
run the job again. The job's timeline gets a `Killed` event; the metrics
`zstrawberries_jobs_killed_total{code}` and `zstrawberries_zombie_fibers` (fibers of killed
jobs that have not ended yet) count them. Until every cluster node runs protocol 4, the
`Stuck` and `Killed` events are written as `Log` lines starting with `stuck:` and
`killed:`.

## Copying jobs in from another job system

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/migrate/layouts` | Layouts that come with the server: sidekiq, bull, resque | |
| POST | `/migrate/scan` | `{"redisUrl":"redis://host:6379/0","layout":{...}}`: what each source holds, queues and handlers with their match here, samples, notes. Redis is only read | 400 bad URL, bad layout, cannot connect |
| POST | `/migrate` | `{"redisUrl":"...","layout":{...},"queues":{"old":"new"},"handlers":{"OldJob":"new_handler"},"states":["Waiting","Scheduled","Retry"],"dryRun":false}`: copies the jobs (idempotency key `<layout>:<queue>:<id>`). Answers `imported`, `existing`, `skipped`, `skippedWhy` | 400, 404 unknown queue |

The layout format is in [migration.md](migration.md).

## Alerts

Alert rules, channels and incidents of a project; see [alerts.md](alerts.md). Secrets
(`url`, `token`, `secret` of a channel) come back masked; sending the masked value back
keeps the saved one. Changes answer 409 while a cluster is being upgraded (not every node
knows alerts yet).

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/alerts` | `rules`, `channels` (masked), the newest 100 `incidents`, `emailReady` (SMTP set up), `slackInteractive` (Slack app set up) and `cluster` | |
| GET | `/alerts/incidents?open=true&limit=100` | Incidents, newest first; `open=true` only open ones | 400 `limit` below 1 |
| GET | `/alerts/incidents/{incidentId}` | One incident with its messages and deliveries | 404 |
| POST | `/alerts/incidents/{incidentId}/ack` | Acknowledge: `{"by":"sara"}`; no more messages for it | 404, 409 resolved |
| POST | `/alerts/rules` | Add a rule (`AlertRule`, see alerts.md); answers it with its `id` | 400 bad rule, unknown queue or channel; 409 upgrading |
| PUT | `/alerts/rules/{ruleId}` | Change a rule | 400, 404, 409 |
| DELETE | `/alerts/rules/{ruleId}` | Remove a rule; its open incidents are resolved | 404, 409 |
| PUT | `/alerts/channels/{channelName}` | Add or change a channel (`AlertChannel`): `{"name":"ops","kind":"Slack","url":"https://hooks.slack.com/..."}` | 400 bad channel, 409 |
| DELETE | `/alerts/channels/{channelName}` | Remove a channel | 404, 409 a rule uses it |
| POST | `/alerts/channels/{channelName}/test` | Send a test message now; answers `{"ok":true,"message":"sent to ops"}` or what the receiver answered | 404 |
| POST | `/slack/commands`, `/slack/events`, `/slack/interactions` | The Slack app ([slack.md](slack.md)). No API key: Slack signs each request with the signing secret | 401 bad signature, 404 Slack not set up |

## Circuit breakers

One circuit breaker per host the project's jobs call, or per named service; see
[circuit-breaker.md](circuit-breaker.md). `{host}` is a host name like `api.stripe.com` or a
service key like `service:billing`.
Changing settings and forcing a state answer 409 while a cluster is being upgraded (not
every node runs 0.13.0 yet).

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/circuits` | `circuits` (every known host: `state` `Closed`, `Open` or `HalfOpen`, `since`, `openSince`, `forced`, `retryAt`, `calls` and `failures` in the window, `consecutiveFailures`, `trips`, `held` jobs, `trials`, `lastError`, `settings`, `custom`), the project's `defaults` and `held` (all held jobs) | |
| GET | `/circuits/{host}` | One host's circuit | 400 not a host name, 404 no job called it yet |
| PUT | `/circuits/settings` | The project's default settings (`CircuitSettings`: `enabled`, `failureRatePercent`, `minCalls`, `windowSeconds`, `consecutiveFailures`, `openSeconds`, `maxOpenSeconds`, `trialCalls`, `failOn`) | 400 bad settings, 409 |
| PUT | `/circuits/{host}/settings` | Settings for one host instead of the defaults; answers the circuit | 400, 409 |
| DELETE | `/circuits/{host}/settings` | The host uses the project's defaults again | 400, 404 no settings of its own, 409 |
| POST | `/circuits/{host}/open` | Force it open: jobs that call the host are held until it is closed or reset | 400, 409 |
| POST | `/circuits/{host}/close` | Force it closed: held jobs go on, failures no longer open it | 400, 409 |
| POST | `/circuits/{host}/reset` | Back to automatic and closed, with fresh counts; held jobs go on | 400, 409 when a forced state must be removed during an upgrade |

A queue's `hosts` (in `QueueConfig`) names hosts its jobs call: they are held while one of
those circuits is open. `GET /queues` counts held jobs in `waiting` and `heldByCircuit`.

## Error groups

Every failed attempt is grouped by job kind, error class and normalized message (ids,
numbers and quoted strings left out); see [errors.md](errors.md). Reading needs viewer,
changing a status and retrying need operator. Changes answer 409 while a cluster is being
upgraded (not every node runs 0.15.0 yet).

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/errors?status=open&limit=100` | Error groups, newest `lastSeen` first. `status`: `open` (default), `resolved`, `ignored` or `all`; `limit` 1 to 1000. Each `ErrorGroup`: `id`, `project`, `jobKind`, `errorClass`, `message` (the latest), `normalized`, `count` (failed attempts), `jobs` (distinct jobs), `firstSeen`, `lastSeen`, `lastJobId`, `recentJobs`, `status`, `hourly` (24 counts, the current hour last), `queue`, `handler`, `service`, `statusAt`, `statusBy`, `regressedAt`, `regressions` | 400 bad status or limit |
| GET | `/errors/{errorId}` | `ErrorGroupDetails`: `group`, the recent `jobs` still kept, the `latest` failure and its `backtrace` | 404 |
| POST | `/errors/{errorId}/resolve` | Mark it resolved (body `{"by":"ann"}` optional; the caller's name otherwise). A new failure in the group opens it again and counts a regression | 404, 409 |
| POST | `/errors/{errorId}/ignore` | Ignore it: it stays ignored when it fails again and raises no alert | 404, 409 |
| POST | `/errors/{errorId}/reopen` | Open it again | 404, 409 |
| POST | `/errors/{errorId}/retry` | Run again the group's jobs that ended `Failed` with their last failure in the group; answers a `RetryResult` | 404 |

`GET /jobs/{id}` has the job's last failed attempts in `failures` (at most 10): `attempt`,
`at`, `errorClass`, `message`, `group`, `backtrace`, `service` and `retry`.

## Webhook signing secrets

The secrets that sign the project's webhook calls (`X-ZS-Signature`, see
[rails.md](rails.md)). Admins only. The secret itself is answered once, when it is added;
afterwards only its last 4 characters are shown. Stored encrypted like other secrets when
`ZSTRAWBERRIES_ENCRYPTION_KEY` is set ([encryption.md](encryption.md)).

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/webhooks/secrets` | `secrets` (each `id`, `last4`, `createdAt`, `primary` for the newest), `fromEnvironment` (no secret of its own, `ZSTRAWBERRIES_WEBHOOK_SECRET` signs), `max` (2) | |
| POST | `/webhooks/secrets` | Add one: body `{"secret":"..."}` (16 to 256 printable ASCII characters) or `{}` for a random one. Answers `info` and `secret` | 400 bad secret, 409 two secrets already, the same secret, or an upgrade |
| DELETE | `/webhooks/secrets/{secretId}` | Remove one; answers the list | 404, 409 |

## Replays

Replay an ended job in a sandbox: its HTTP calls and SQL queries are answered from the
calls it recorded, nothing reaches your services or database and the job does not change;
see [replay.md](replay.md) for the matching rules and the result. Replaying and promoting
need operator, the rest viewer.

| Method | Path | Description | Errors |
|---|---|---|---|
| POST | `/jobs/{id}/replays` | Replay the job and wait for the result (`RehearsalRequest`: `payload`, `handler`, `allowLive`, `fresh`, all optional). Answers a `Rehearsal`: `status`, `error`, `errorCode`, `steps` (each call with its `outcome` `InOrder`, `OutOfOrder`, `EarlierAttempt`, `Blocked` or `Live`, the `recorded` call that answered it or the `nearest` one, request, answer and timing), `missing`, `original`, `timeline`, `editedKeys`. A call nothing answers fails with code `replay_blocked` unless `allowLive` | 400 unknown handler or bad body, 404, 409 job not ended, a script worker without `allowLive` |
| GET | `/jobs/{id}/replays` | The replays of the job kept on this node (an hour, at most 200 per project), newest first | 404 |
| GET | `/jobs/{id}/replays/{replayId}` | One replay | 404 unknown or expired |
| POST | `/jobs/{id}/replays/{replayId}/promote` | Run the job again for real with the payload (and handler) of a replay that succeeded with an edited payload or another handler, like a retry; answers the job | 400 payload too big for the queue, 404, 409 replay failed, not edited, promoted already, or the job can not run again, 422 the payload breaks the handler's enforced schema |
| GET | `/jobs/{id}/rejects` | The rows a `stream_import` job rejected (the first 1000) as CSV with the columns `row`, `error`, `data` ([stream-imports.md](stream-imports.md)) | 404 no job, or no rejected row |
| GET | `/jobs/{id}/calls` | The calls the job made through `ctx.tools`, in order: `n`, `attempt`, `kind`, `method`, `target`, `body`, `response`, `ok`, `error`, `durationMs`, `effect`, `undo`, `truncated` | 404 |

## Payload schemas

The shape each handler's payload has, learned from the jobs that arrive, its versions, and
the drift seen; see [schemas.md](schemas.md). Only paths, types and counts, never a value.
Changes answer 409 while a cluster is being upgraded (not every node knows schemas yet).

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/schemas` | One line per handler: `mode`, `pinned`, current `version`, `fields`, `payloads` learned from, `drifting` fields in the newest 200 payloads, `lastDriftAt` | |
| GET | `/schemas/{handler}` | `settings`, `current` version, `fields` (path, `stage`, `presence`, types seen, the schema's field), `drift` events, `enforcing`, `note` | 404 unknown handler |
| GET | `/schemas/{handler}/history` | Versions, newest first, each with `changes` (`+ phone (string)`, `~ age: type integer to string`, `- old`) | 404 |
| GET | `/schemas/{handler}/export?version=N` | The version (default: current) as JSON Schema, draft 2020-12 | 400 bad version, 404 none yet |
| POST | `/schemas/{handler}/import` | A JSON Schema document becomes the new, pinned version (so `Enforce` works from the first job) | 400 unsupported (`$ref`, `allOf`, ...), 404, 409 |
| PUT | `/schemas/{handler}` | `{"fields":[{"path":"to","types":["string"]},{"path":"phone","types":["string"],"required":false}],"note":"..."}`: a new, pinned version written by hand | 400 unknown type or a path twice, 404, 409 |
| POST | `/schemas/{handler}/pin` | `{"note":"..."}`: freeze the schema. With nothing learned yet the candidates become version 1 | 404, 409 nothing to pin |
| POST | `/schemas/{handler}/unpin` | Let the schema follow the payloads again | 404, 409 |
| PUT | `/schemas/{handler}/settings` | `{"mode":"Enforce","minPresence":0.8,"requiredPresence":0.99,"typeStability":0.95,"window":1000,"minPayloads":100,"deprecateAfter":1000}`; handler `*` sets the project's default | 400 out of range, 404, 409 |
| DELETE | `/schemas/{handler}/settings` | Forget the handler's own settings; answers the ones that apply now | 409 |

Pin, edit, import and settings need the operator role; reading needs viewer.

## Endpoints

| Method | Path | Description | Errors |
|---|---|---|---|
| POST | `/jobs` | Enqueue or schedule a job | 404 unknown queue, 400 unknown handler, bad cron, a time in the past, a priority outside 0 to 9 or bad unique options, 409 a unique key another job holds (with its `jobId`), 429 rejected by a full `Dropping` queue, 422 the payload breaks its handler's enforced schema |
| GET | `/jobs?queue=&status=&batch=&q=&priority=&limit=&offset=` | Newest jobs first, optionally filtered. `q` searches id, handler, key, payload values, error and unique key (any case); `priority` (0 to 9) matches exactly; `offset` skips that many for the next page | 400 unknown status or bad number, 404 unknown queue |
| GET | `/jobs/{id}` | One job with its timeline, side effects and children | 404 |
| DELETE | `/jobs/{id}` | Delete a job and cancel its schedule | 404, 409 if running |
| POST | `/jobs/{id}/stop` | Stop a running job and revert its side effects | 404, 409 if not running |
| POST | `/jobs/{id}/interrupt` | Interrupt a running job, keep its side effects | 404, 409 if not running |
| POST | `/jobs/{id}/kill` | Force kill a running job that does not respond: `Failed` with code `killed` at once, not run again; a side effect it started may still finish | 404, 409 if not running |
| POST | `/jobs/{id}/reschedule` | Give a scheduled job a new time (`RescheduleRequest`) | 400, 404, 409 if not scheduled |
| POST | `/jobs/{id}/run-now` | Run a scheduled job now; a recurring one gets one extra run and keeps its schedule | 404, 409 if not scheduled |
| POST | `/jobs/{id}/replays` | Replay an ended job in a sandbox; see [Replays](#replays) | 400, 404, 409 |
| GET | `/queues` | Queues with settings, running and waiting counts, waiting jobs per lane, jobs per status, `paused` and `pausedSince`, `stuck` (running jobs marked stuck), and `saturation` (`workers`, `busy`, `waiting`, `oldestWaitSeconds`, `saturatedSeconds`, `hint`) | |
| POST | `/queues/{name}/pause` | Pause one queue: none of its jobs (and no new attempt of a running one) starts, running jobs go on to their end, new jobs are accepted and wait. Kept in the project's log: it stays after a restart and on a new cluster leader. Answers the queue | 404 unknown queue, 409 while a cluster is being upgraded (not every node runs 0.10.0 yet) |
| POST | `/queues/{name}/resume` | Resume a paused queue: its jobs start again. Answers the queue | 404, 409 as above |
| GET | `/busy?project=` | Busy: every running job, longest running first, with `project`, `queue`, `handler`, `node`, `startedAt`, `runningMillis`, `attempt` of `maxAttempts`, `progress`, `activity` (its newest timeline line) and `activityAt`, `cpuMillis`, `allocatedBytes`, `peakRssBytes`, `priority`, `idleSeconds` (since its last activity), `stuck`, `stuckAfterSeconds` and `maxRuntimeSeconds` (the limits that apply); `nodes` (did each answer, how many jobs it runs), `pausedQueues` and `partial`. Every project unless `project` is given. In a cluster the node that answers asks every other node (2 s each); a node that does not answer is listed with `answered: false` and `partial` is `true`: its jobs are missing, not finished. `?local=true` answers for this node only | |
| GET | `/handlers` | Names of all registered handlers | |
| GET | `/backup` | The whole state, or one queue (`?queue=`), as one JSON document. | |
| POST | `/restore` | Makes the server, or one queue (`?queue=`), exactly as in a backup. | `Backup` |
| POST | `/console` | Run one command of the command line tool on the server, like the dashboard's Console page. | `ConsoleRequest` |
| GET | `/quiet` | Whether this server is quiet, how many jobs it still runs, and the paused queues of every project: `{"quiet":true,"running":2,"pausedQueues":["shop/emails"]}`. In a cluster, the node that answers. | |
| POST | `/quiet` | Quiet this server before a restart: no new job and no new attempt starts, in any project; running jobs go on until they end; new jobs are accepted and wait. Answers the state. | |
| POST | `/resume` | End quiet mode: jobs start again. Answers the state. | |
| GET | `/system` | This server's version, uptime and resource usage (CPU, memory, threads, GC, disk), with a reading every 5 s for the last 10 minutes. In a cluster, the node that answers. | |
| GET | `/topics` | Hub topics and their subscribers | |
| POST | `/topics` | Create a topic (`TopicRequest`: name, description, subscribers) | 400, 404, 409 |
| GET | `/topics/{name}` | One topic and the newest jobs its events created | 404 |
| PUT | `/topics/{name}` | Change its description (`TopicUpdate`) | 404 |
| DELETE | `/topics/{name}` | Delete a topic and its subscribers; its jobs are kept | 404 |
| POST | `/topics/{name}/subscribers` | Add a subscriber (`SubscriberInfo`: name, queue, handler, extra) | 400 unknown handler or bad name, 404 unknown topic or queue, 409 |
| PUT | `/topics/{name}/subscribers/{subscriber}` | Change a subscriber's queue, handler or extra values | 400, 404 |
| DELETE | `/topics/{name}/subscribers/{subscriber}` | Remove a subscriber | 404 |
| POST | `/topics/{name}/publish` | Publish an event to every subscriber of a topic | 404 |

Topics are managed at run time. Every change is written to the log (or replicated, in a
cluster), so it survives a restart. On the first start with an empty data dir the server
stores the topics of its setup; from then on the log is the truth, so a deleted setup topic
stays deleted. A subscriber's job gets the event's payload plus its `extra` values and
`topic` and `subscriber`.
| POST | `/races` | Start two jobs as a race | 404, 400 |
| POST | `/flows` | Create a parent job with child jobs | 404, 400 |
| GET | `/events` | Live timeline events (Server-Sent Events); `?job=ID` for one job | |
| GET | `/metrics` | Prometheus metrics | |
| GET | `/docs`, `/openapi.json` | API reference page and OpenAPI 3.1 document | |
| GET | `/livez` | Public (no API key). `200 {"live":true}` while the process serves HTTP | |
| GET | `/readyz` | Public (no API key). `200` when this server can take API traffic, `503` when it can not (starting, catching up, draining or stopping in a cluster; stopping on a single server), with `{"node","version","ready","reason","draining","stopping"}`. Quiet mode alone stays `200` | |
| POST | `/mcp` | MCP server (Streamable HTTP, JSON-RPC 2.0): the AI tools for Claude Code, Claude Desktop and other MCP clients; see [ai.md](ai.md). `ZSTRAWBERRIES_MCP=off` removes it | 403 foreign `Origin`, 400 unsupported `MCP-Protocol-Version` |
| GET | `/assistant/status` | Whether the built-in assistant is on, its model and effort, write mode, and setup help | |
| POST | `/assistant/chat` | Ask the assistant (`ChatRequest`: messages, project); answers `answer`, `toolCalls` and, in write mode, a `pending` change | 400 bad messages, 409 no `ANTHROPIC_API_KEY`, 429 or 503 model provider busy |
| POST | `/assistant/confirm` | Run a change the assistant proposed (`ConfirmRequest`: tool, input, project) | 400 not a write tool or bad input, 409 write mode off |
| GET | `/assistant/context` | The business context, where it comes from (dashboard or file) and the file's text | |
| PUT | `/assistant/context` | Save the business context (`ContextUpdate`); empty text goes back to the file | 400 too long |

The MCP and assistant routes are not in `/openapi.json`; [ai.md](ai.md) describes them.
With access control on, the assistant and MCP need an organization role: viewer to read,
operator for write tools and the assistant's Confirm, admin for the business context.

### Cluster mode

| Method | Path | Description | Errors |
|---|---|---|---|
| GET | `/cluster` | This node: role and leader (in the default project's group), term, applied index, peers, leader of the project list, every project's role, leader and `engine` (`follower`, `starting`, `running`, `handing over`) on this node, `version` (this build's cluster protocol version), `clusterVersion` (the version every node has reached), `ready`, `readiness`, `draining`, `unreadableEntries` (log changes this node could not read; alert above 0), and from 0.10.0 `appVersion`, `running` (jobs running on this node), `cpu`, `heapUsed`, `heapMax`, `startedAt` and `leading` | 404 on a single server |
| GET | `/cluster/overview` | The cluster view: every node's `/cluster` (asked by the node that answers, 2 s each) as `nodes` (`reachable`, `ready`, `draining`, versions, `leading`, `running`, CPU and memory; a node that does not answer has `reachable: false` and a `message`), and `projects` with each project's `leader` and `preferred` node; `partial` when a node did not answer | 404 on a single server |
| GET | `/cluster/nodes/{id}` | `{"node","draining","leading":[...]}`: whether node `id` is draining and which projects it leads (`(project list)` for the meta group). Any node forwards the call to `id` | 404 unknown node, 503 node not reachable |
| POST | `/cluster/nodes/{id}/drain` | Node `id` hands every project it leads to other nodes (graceful handover: each project's running jobs may end within `ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS`, then are interrupted and run again on the new leader) and stops standing for election, so it leads nothing. Returns at once with the state; poll `GET /cluster/nodes/{id}` until `leading` is empty. Not kept across a restart | 404, 503 |
| POST | `/cluster/nodes/{id}/undrain` | Node `id` may lead projects again; the rebalancer gives it back the projects it prefers | 404, 503 |

## Enqueue a job

```json
POST /jobs
{
  "queue": "emails",
  "handler": "send_email",
  "payload": {"to": "user@example.com", "app_id": "7"},
  "key": "7",
  "delaySeconds": 60
}
```

| Field | Required | Description |
|---|---|---|
| `queue` | yes | queue name |
| `handler` | yes | handler name |
| `payload` | no | map of string to string |
| `key` | no | partition key; jobs with the same key run in order. Queues with a `keyField` take it from the payload |
| `delaySeconds` | no | run once after this many seconds |
| `runAt` | no | run once at this time (epoch milliseconds) |
| `everySeconds` | no | run every N seconds |
| `cron` | no | run on a cron schedule, unix syntax, UTC (`0 9 * * 1` = Mondays 09:00 UTC) |
| `priority` | no | 0 to 9, higher starts first in its queue; default 5 (see [Priority](#priority-and-order-in-a-queue)) |
| `uniqueKey`, `unique` | no | no second job with this key while this one holds it (see [Unique jobs](#unique-jobs)) |
| `maxRuntimeSeconds` | no | all attempts together may run this long; else the queue's limit |
| `stuckAfterSeconds` | no | no activity this long marks the running job stuck; else the queue's limit |

The response is the stored job, including its `id` and `status` (`Enqueued` or
`Scheduled`). It is sent after the job is fsynced to disk.

## Job statuses

| Status | Meaning |
|---|---|
| `Scheduled` | waiting for its time (delay, `runAt`, or a recurring template) |
| `Enqueued` | waiting in its queue for a free worker |
| `Waiting` | a flow parent waiting for its children |
| `Running` | a worker is running it |
| `Succeeded` | finished without error |
| `Failed` | failed on its last attempt, or force killed (error code `killed`), or past its runtime limit (`runtime_limit`) |
| `Stopped` | stopped; its side effects were reverted |
| `Interrupted` | interrupted; its side effects were kept |
| `Cancelled` | lost a race, or cancelled by a failing flow |
| `Dropped` | removed from a full `Sliding` queue |

## Races and flows

```json
POST /races
{"a": {"queue": "default", "handler": "fetch_quote",
       "payload": {"provider": "slowbank", "delay_ms": "3000"}},
 "b": {"queue": "default", "handler": "fetch_quote",
       "payload": {"provider": "fastpay", "delay_ms": "300"}}}
```

```json
POST /flows
{"parent":   {"queue": "reports", "handler": "slow_report"},
 "children": [{"queue": "imports", "handler": "import_users", "payload": {"count": "3"}},
              {"queue": "payments", "handler": "charge_card", "payload": {"amount": "10"}}]}
```

## Errors

Errors are JSON objects with a `message`:

```json
{"message": "job 1cf0d6ef-... is running; stop or interrupt it first"}
```

A request the server can not read gets the same shape, with the field that is wrong:
`{"message": "handler is missing"}`, `{"message": "send the body as JSON with Content-Type:
application/json"}` (for `curl -d` without `-H 'Content-Type: application/json'`), `{"message": "payload values are strings: 'n' is not
(put numbers, true and false in quotes)"}`, `{"message": "limit must be a whole number, not
'abc'"}`.

| Status | When |
|---|---|
| 400 | invalid request: unknown handler, bad cron expression, a body that is not JSON or misses a field, a query parameter that is not a number |
| 401 | missing or invalid API key |
| 404 | unknown job, queue or topic |
| 409 | the action conflicts with the job's state; a unique key another job holds (the answer has its `jobId`); a pull worker's lease that is no longer its own (`{"error":"lease_lost","message":...}`, [workers.md](workers.md)) |
| 422 | the payload breaks its handler's schema in mode `Enforce` ([schemas.md](schemas.md)); the answer has `problems`, each with `kind`, `path`, `expected`, `got` and `message` |
| 429 | a full `Dropping` queue rejected the job |
| 503 | the disk is behind: the store's write queue is full. Sent only to requests that add jobs, with `Retry-After` (seconds); try again then |

## Scheduling and time zones

A job's timing is one of these fields, in `POST /jobs` and in `POST /jobs/{id}/reschedule`:

| Field | Meaning |
|---|---|
| `delaySeconds` | Run once, N seconds from now (0 = now) |
| `runAt` | Run once at this instant (epoch milliseconds) |
| `runAtLocal` | Run once at this wall-clock time, like `2026-12-31T09:30`, in `timeZone` |
| `everySeconds` | Run every N seconds |
| `cron` | Run on a unix cron line (`minute hour day month weekday`), in `timeZone` |

`timeZone` is an IANA name such as `Asia/Tehran`, `Europe/Berlin` or `America/New_York`;
without it, UTC is used. A cron line follows the zone's daylight saving changes: `0 9 * * *`
in `Europe/Berlin` runs at 09:00 Berlin time in summer and in winter. Give only one timing
field; two are a 400, and so is an unknown zone. A `runAt` or `runAtLocal` more than a
minute in the past is a 400 too (a mistyped year would otherwise run the job at once); to
run a job now, use `delaySeconds: 0` or `run-now`.

Rescheduling replaces the job's whole timing, so a job that ran once can become recurring
and the other way round. The job's timeline records the old and the new timing.

```bash
curl -X POST localhost:8080/jobs/$ID/reschedule -H 'Content-Type: application/json' \
  -d '{"cron": "0 9 * * 1-5", "timeZone": "Asia/Tehran"}'
```

## Retries, saved progress and idempotency

An attempt that fails has an error code: the code a handler gives with
`ctx.fail(code, message)`, `timeout`, or the exception's class name. It is kept on the job
as `errorCode`. Retry rules match it; a job's own `retry` rules are checked before its
queue's. Without a match the queue's `maxAttempts` and `backoffMillis` apply.

```json
{"error": "user_not_found", "action": "FixThenRetry", "maxAttempts": 3,
 "followUp": {"queue": "default", "handler": "create_customer"}}
```

| Field | Meaning |
|---|---|
| `error` | the code to match, or `"*"` for every error |
| `messageContains` | optional: the message must also contain this text |
| `action` | `Retry` (default), `Fail` (give up at once) or `FixThenRetry` |
| `maxAttempts` | attempts in total; default the queue's (`FixThenRetry`: at least 2) |
| `backoffMillis`, `backoff` | wait before the next attempt; `Exponential` (default, at most 1 hour) or `Fixed` |
| `followUp` | `{queue, handler, payload}`. `FixThenRetry`: run it, wait for it, try again (it must use another queue). `Retry`/`Fail`: enqueue it when the job gives up |

A follow-up job gets the failed job's payload, its own `payload`, and `failed_job_id`,
`error_code` and `error`. Its idempotency key is `<job id>:follow-up:<attempt>`, so it is
created once even when the job runs again after a crash. Rules are checked on enqueue
(`400` for an unknown queue or handler, a fix in the same queue, or `maxAttempts` below 1).

Every job carries `checkpoints`: the steps (`step:<name>`) and values a handler saved. A
retry, or a run after a restart, starts after them; `attempts` goes on counting. Stopping a
job undoes the side effects of its run, so the steps that run saved are cleared too: a
stopped job run again does them again (its timeline says so). Interrupting keeps both.

`idempotencyKey` on `POST /jobs`: when a job with that key exists, it is returned and
nothing new is enqueued, also for requests that arrive at the same time.

## Console

`POST /console` with `{"line": "jobs --status Failed"}` runs one command of the command
line tool on the server and answers `{"output": "...", "exitCode": 0}` (2 for a wrong
command). The line is split like a shell does (quotes, backslash). Only the tool's
commands run; `--url` is ignored and `watch` is not available (use `GET /events`). The
dashboard's Console page uses it.

## Backup and restore

`GET /backup` answers a `Backup`: `format` (1), `version`, `createdAt`, `queue` (null for
the whole server), `queues` (their settings, for reading), `jobs`, `timeline`,
`sideEffects` and `topics` (whole server only). `GET /backup?queue=billing` has only that
queue's jobs and no topics.

`POST /restore` takes that document as it is and answers a `RestoreResult` (`removed`,
`jobs`, `events`, `sideEffects`, `topics`, `enqueued`, `scheduled`, `message`). With
`?queue=billing` only that queue of a whole-server backup is restored and the other queues
stay as they are. The jobs in the restored part are removed first (running ones are
interrupted), then the backup's are stored and unfinished ones go on: enqueued and running
jobs are enqueued again (running ones go on after their saved steps), scheduled jobs wait
for their time, flow parents for their children. `400` when the backup has jobs of queues
or (unfinished) handlers this server does not have; nothing changes then. Single-server
mode only. The body limit is `ZSTRAWBERRIES_MAX_BODY_MB` (default 256).

