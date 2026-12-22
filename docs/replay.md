# Replaying a job

A job failed and you want to know why, or to check a fix before you run it again for real.
A replay runs the job's handler once more in a sandbox: the HTTP calls and SQL queries it
makes are answered from what the job recorded when it ran, so nothing reaches your
services or your database, and the job stays exactly as it was. You see every call next to
the recorded one, and the result next to the original run. When an edited payload works,
one action runs the job again for real with it.

```bash
z-strawberries replay 1cf0d6ef                          # replay as it ran
z-strawberries replay 1cf0d6ef --payload fixed.json     # replay with an edited payload
z-strawberries replay promote 1cf0d6ef 9b1c2d3e-...     # run it for real with that payload
```

On the dashboard, the page of an ended job has a Replay section with the same choices, the
replays kept so far, the comparison and the replay's timeline.

## What is recorded

Every call a handler makes through `ctx.tools` is recorded with the job, while it runs:

| Call | Kind and method | Target | Body | Answer |
|---|---|---|---|---|
| `ctx.tools.http.post(url, body)` | `http` `POST` | the URL | the request body | the response body |
| `ctx.tools.appDb.execute(sql, args*)` | `sql` `execute` | the statement | the parameters | the number of rows changed |
| `ctx.tools.appDb.strings(sql, args*)` | `sql` `query` | the statement | the parameters | the rows, as a JSON array |

A statement is kept with its white space collapsed; the parameters as a JSON array of their
texts (`["ann", "10"]`). A failed call is kept with its error. Each recorded call also has
its number in the job (`n`), its attempt, the side effect (`ctx.http` or `ctx.sql`) it ran
in, if any, and whether an undo made it. Attempts are counted over every run of the job: a
job run again by hand goes on counting, so the last attempt is always the highest number.

Secrets are not recorded: secret query parameters in a URL (`token`, `key`, `secret`,
`signature` and similar) and user info (`https://user:pass@...`) are kept as `***`, and
request headers, the webhook signature among them, are not part of a recording, so a
replay matches a signed call whatever its timestamp ([errors.md](errors.md)). Recordings
made before 0.15.0 are matched after the same redaction.

`GET /jobs/{id}/calls` and `z-strawberries calls ID` list them.

Limits, per attempt: 200 calls and 1 MB of text. A request text (URL, body, statement,
parameters) is kept up to 16 KB, an answer up to 64 KB; a longer one is cut and marked
`truncated`. Calls past the limits still run as usual, they are just not kept (the timeline
says so once).

The recordings are part of the job: they are written to the log like its side effects
(encrypted with it when [encryption at rest](encryption.md) is on), kept in snapshots, and
removed with the job (by delete or retention). A backup (`GET /backup`) does not carry
them. `ZSTRAWBERRIES_RECORD_CALLS=off` turns recording off.

What is not recorded: a script worker talks to the world by itself (it is a separate
process), and a Scala handler that calls a service with its own client instead of
`ctx.tools` is not seen either. Such calls can not be answered by a replay; see below.

## Replay

`POST /jobs/{id}/replays` with a `RehearsalRequest` (all fields optional):

```json
{"payload": {"amount": "10"}, "handler": "bill_customer_v2", "allowLive": false, "fresh": false}
```

- `payload`: the payload to run with (the whole payload, not a patch). Without it, the
  job's own.
- `handler`: another handler (for example a new version deployed next to the old one) runs
  on the job's payload. Without it, the job's own handler.
- `fresh`: ignore the steps the job saved with `ctx.step`, so every step runs again.
  Without it the replay starts like a retry by hand would: from the saved steps.
- `allowLive`: a call that no recording answers really runs (see below).

Only a job that has ended can be replayed (`409` otherwise). The handler runs once: one
attempt, with the queue's timeout, no retry rules and no follow-up jobs. `ctx.attempt` is the
job's last attempt, the one the replay follows, so a webhook body (which carries `attempt`)
matches its recording. The request waits for the result.

The replay runs in a sandbox:

- HTTP calls and SQL queries through `ctx.tools` are answered from the recording (see
  Matching). Nothing is sent to your services, nothing is read from or written to the app
  database.
- Saved steps, checkpoints, progress, timeline events and side effects go to a store of the
  replay's own that is thrown away. Nothing is written to the job, its timeline or the log;
  no undo is pushed or run; the job's attempts, status and payload do not change.
- It is not a job run: it is not counted in the job metrics (`zstrawberries_jobs_*`), is
  not on the Busy page and fires no alert. It is counted in
  `zstrawberries_replays_total{project,queue,node,status}`.
- With tracing on ([tracing](tracing.md)) it is its own span, `replay <handler>`, with
  `zs.replay=true`, `zs.replay.id` and `zs.job.id`; its side effect spans carry
  `zs.replay=true` too. Its log lines carry `replay_id` next to `job_id`.

A script worker can not be sandboxed, so replaying one needs `allowLive` (`409` otherwise):
it then really runs, with its real calls.

## Matching

A call of the replay matches a recorded call when all four are equal: kind, method, target
and body. For HTTP that is method + URL + body; for SQL it is `execute` or `query` +
statement (white space collapsed) + parameters. Headers are not compared. Undo calls never
answer, and each recorded call answers at most once. The replay follows the last attempt
that recorded calls. For each call, in this order:

1. **In order**: the next unused recorded call of the last attempt, when it matches.
2. **Out of order**: else the first unused matching call of the last attempt.
3. **Earlier attempt**: else the first unused matching call of an earlier attempt, newest
   attempt first (this answers the steps a `fresh` replay runs again).
4. Else nothing matches: the call is **blocked**. It fails with the error code
   `replay_blocked` ("blocked by the replay: no recorded call matches it"), as a failed call
   would, so the handler goes on as it would on an error. With `allowLive` it runs for real
   instead (**live**); a live call is not recorded on the job and has no undo.

A matched call gets the recorded answer: the response body, the row count or the rows, or,
for a call that failed, a failure with the recorded error message (an HTTP call that got a
non-2xx answer fails with the same status, so its error code is the one of the original
run). A call whose recording
was cut (over the limits) can not answer; it is blocked (or live).

Because bodies are compared exactly, a body with a timestamp or a random value never
matches; use values from the payload or `ctx.idempotencyKey` (the replay keeps the job's
id, so idempotency keys are the same).

## The result

`POST /jobs/{id}/replays` answers a `Rehearsal`; it is kept for an hour on the node that ran
it (`GET /jobs/{id}/replays/{replayId}`, `GET /jobs/{id}/replays` for the list), at most 200
per project. Results are only in memory: nothing about a replay is written to disk.

- `status` (`Succeeded`, `Failed`, `TimedOut`), `error`, `errorCode`, `durationMs`.
- `steps`: every call in order, with `outcome` (`InOrder`, `OutOfOrder`, `EarlierAttempt`,
  `Blocked`, `Live`), the replayed request (`kind`, `method`, `target`, `body`), the
  `recorded` call that answered it (with its own request, answer and timing), the answer
  the handler got, `ok`, `error`, `durationMs`, and, for a call nothing answered, the
  recorded call it most likely stands for (`nearest`: same target, else the next one of
  the same kind) to compare the request with.
- `missing`: the recorded calls of the last attempt the replay did not make.
- `original`: the job's status, error, code, attempts and run time, the attempt the replay
  follows and how many calls it recorded.
- `timeline`: the replay's own timeline (started, side effects, logs, result).
- `editedKeys` (payload keys added, changed or removed), `handlerChanged`, `allowLive`,
  `fresh`, `by` (who replayed it), `expiresAt`, `promotedAt`.

## Promote

`POST /jobs/{id}/replays/{replayId}/promote` (`z-strawberries replay promote ID REPLAY`, the
"Run it for real with this payload" button) runs the job again for real with the payload
(and handler) of the replay, like a retry by hand: from the first attempt, with its saved
steps, or without them when the replay was `fresh`. Only a replay that succeeded with an
edited payload or another handler can be promoted, once; the job must be one that can be
run again (`409` otherwise). The job's timeline says which replay it came from and which
payload keys changed.

The promoted payload is checked against the handler's payload schema like an enqueue
([schemas.md](schemas.md)): when the handler (or project) is in mode `Enforce` and the
payload breaks the schema, promote answers `422` with the problems and the job does not
run. The replay itself is not checked, so a payload the schema would refuse can still be
tried in the sandbox (and the job's own payload can always be replayed, even if it was
enqueued before the schema existed).

## Replays, circuit breakers and schemas

A replay is not a real run, so the other features ignore it:

- **Circuit breakers** ([circuit-breaker.md](circuit-breaker.md)). A replay's calls, also a
  recorded failure (a 503 played back) and live calls with `allowLive`, are not counted
  for any host's circuit, and an open circuit does not hold a replay: it runs at once,
  answered from the recording. A promoted job is a real run again: it is held while a
  circuit of its hosts is open, and its calls count.
- **Payload schemas** ([schemas.md](schemas.md)). Schemas are learned from enqueues only:
  neither a replay nor a promote (which is a run again of an existing job) is learned from
  or counted as drift. A promote is still refused in mode `Enforce` (above).

## Access and audit

| Route | Role |
|---|---|
| `POST /jobs/{id}/replays` | operator (also with `allowLive`) |
| `GET /jobs/{id}/replays`, `GET /jobs/{id}/replays/{replayId}` | viewer |
| `POST /jobs/{id}/replays/{replayId}/promote` | operator |
| `GET /jobs/{id}/calls` | viewer |

A replay runs the handler, so it needs operator. Live calls need operator too, not admin:
an operator may already run any job for real (enqueue, retry), and a live call does no
more than that. Results and recordings show what the job sent and got back, which a viewer
can already read in its payload, timeline and errors. Replays and promotes are audited
(`jobs.replay`, `jobs.replay-promote`); the record's target is `<job>/replays/<replay>`,
with ` allow-live` added when live calls were allowed. The audit log holds no payloads.

## Cluster

Recordings are new log entries (`CallRecorded`), so they need cluster protocol version 9:
until every node runs it, no call is recorded and a replay finds nothing to answer from
(every call is blocked). Replays run on the project's leader (like every job call) and
their results stay there, in memory: after a failover the list starts empty, the
recordings themselves are on every node. Replay results are not replicated.

## In the code

The feature is called a rehearsal in the code (`engine/Rehearsals.scala`,
`engine/Sandbox.scala`, `engine/CallMatcher.scala`, `engine/CallRecording.scala`), so it is
not mixed up with `store/Replay.scala`, the replay of the log on start.
