# Writing handlers

A handler is a named function from a `JobContext` to a ZIO effect:

```scala
final case class JobHandler(name: String, run: JobContext => Task[Unit])
```

A job names its handler (`"handler": "charge_card"`) and the worker looks it up by name.

## The job context

| Member | Purpose |
|---|---|
| `ctx.job` | the job: id, queue, payload, key, attempts |
| `ctx.param(key)` | a payload value; fails the attempt with a clear message if missing |
| `ctx.paramOr(key, default)` | a payload value with a default |
| `ctx.http(name)(call)(undo)` | run an HTTP call as a tracked side effect |
| `ctx.sql(name)(query)(undo)` | run a database query as a tracked side effect |
| `ctx.log(message)` | add a log line to the job's timeline |
| `ctx.progress(percent)` | set the job's progress (shown in the dashboard) |
| `ctx.heartbeat` | say "still working" without a timeline line, so a long quiet step is not marked stuck |
| `ctx.fail(code, message)` | fail the attempt with an error code; retry rules match on it |
| `ctx.step(name)(work)` | run `work` once per job and save its result; a retry or a run after a restart returns the saved result |
| `ctx.checkpoint(key, value)` / `ctx.checkpointed(key)` | save and read any value with the job (rows imported so far) |
| `ctx.idempotencyKey(name)` | `<job id>:<name>`, the same in every attempt; send it to outside APIs |
| `ctx.attempt` | the number of this attempt, from 1 |
| `ctx.tools` | `http` (an HTTP client for POST calls), `appDb` (the application database) and `baseUrl`. Every call made through them is recorded with its answer, so the job can be replayed ([replay.md](replay.md)); a call made with a client of your own is not |

## Side effects with undo

```scala
val chargeCard = JobHandler("charge_card", ctx =>
  for
    amount <- ctx.param("amount")
    charge <- ctx.http(s"charge $amount")(payments.charge(amount))(id => payments.refund(id))
    _      <- ctx.log(s"charged $amount as $charge")
  yield ()
)
```

- The undo receives the result of the call (here, the charge id) so it can reverse exactly
  that effect.
- Undos run only when the job is **stopped**, loses a **race**, or a sibling in a **flow**
  fails. They run newest first and each result is recorded.
- A side effect that failed has nothing to undo.
- Side effects that cannot be reversed (an email) can use `_ => ZIO.unit` as undo; they are
  still recorded in the timeline.

## Rules for reliable handlers

1. **Be idempotent.** Delivery is at least once: after a crash, a running job starts again
   from the beginning. Use the job id as an idempotency key with external APIs.
2. **Make undos safe to repeat** for the same reason.
3. **Use the context** for every call that changes the outside world. Effects that bypass
   `ctx.http` / `ctx.sql` are invisible to monitoring and cannot be reverted.
4. **Keep payloads small.** Payload values are strings; pass ids, not documents.
5. **Let interruption through.** Stop, interrupt, timeouts and runtime limits interrupt
   the handler's fiber. A call that ignores interruption (a blocking client without a
   timeout, `.uninterruptible`) holds its worker until `killAfterSeconds` (default 30), then
   the job is force killed: closed `Failed` with the code `killed` (or `timeout`,
   `runtime_limit`) and not run again, while its call may still finish in the background.
   Give blocking calls their own timeout.
6. **Show activity in long steps.** A queue or job with `stuckAfterSeconds` marks a running
   job stuck when it shows no activity for that long. Timeline lines (`ctx.log`, steps,
   HTTP and SQL) count; in a long quiet loop call `ctx.heartbeat` now and then. A script
   worker's every output line counts.

## Registering handlers, queues and topics

Handlers, queues and topics are registered when the engine is built. The built-in set lives
in `server/src/main/scala/zstrawberries/examples/DemoSetup.scala`; add your own handlers to
the `handlers` list and your queues to `queues`:

```scala
val queues = List(
  QueueConfig("payments", None, BackPressure, partitions = 2, maxAttempts = 3,
              backoffMillis = 500, timeoutSeconds = 30)
)
val handlers = List(chargeCard)
```

## Built-in handlers

| Handler | What it does |
|---|---|
| `webhook` | POSTs the payload as JSON to `url`, signed when the project has a webhook secret; a JSON failure answer gives the error class, message, backtrace, `retry` and `service`; on stop, POSTs it to `undo_url` (see [rails.md](rails.md)) |
| `stream_import` | reads a CSV or JSON Lines file (`source`: an upload or a URL) and POSTs its rows to `url` in chunks, signed like `webhook`; resumes at the next chunk, undoes chunks through `undo_url` on stop, keeps rejected rows (see [stream-imports.md](stream-imports.md)) |
| `send_email` | sample email sender, partitioned by `app_id` |
| `charge_card` | sample payment with refund as undo |
| `import_users` | sample import: one SQL insert per user, deleted again on stop |
| `slow_report` | sample long-running job for stop and interrupt |
| `noop` | does nothing; used for load tests |
