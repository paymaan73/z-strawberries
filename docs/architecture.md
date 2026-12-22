# Architecture

z-strawberries is one JVM process with three parts: a **log store** that keeps all state, an
**engine** that runs jobs, and an **HTTP API** that also serves the dashboard.

```
            HTTP API (zio-http, OpenAPI)        Dashboard (Laminar, Scala.js)
                         |                                  |
                         v                                  |
   +------------------------------------------------+      |  /events (SSE)
   |                    Engine                      |<-----+
   |  QueueManager -> lanes -> workers (fibers)     |
   |  Runner + JobContext (side effects, undos)     |
   |  Topics (hub)  Races  JobScheduler  Flows      |
   |  Recorder (timeline, logs, metrics)            |
   +------------------------------------------------+
                         |
                         v
   +------------------------------------------------+
   |  JobStore: in-memory state + append-only log   |
   |  BatchWriter (group commit) -> segments, fsync |
   |  snapshots, compaction, retention, replay      |
   +------------------------------------------------+
                         |
                    data directory
```

## Modules

| Module | Platform | Contents |
|---|---|---|
| `shared` | JVM and JS | `Job`, `JobStatus`, `QueueConfig`, `SideEffect`, `TimelineEvent`, API request and response types, JSON codecs and schemas |
| `server` | JVM | store, engine, HTTP API, built-in handlers |
| `dashboard` | JS | the Laminar single page app |

The dashboard and the server use the same model classes, so the JSON on both sides always
matches.

## Queues, lanes and workers

A queue is configured with `QueueConfig`:

```scala
QueueConfig("emails", capacity = Some(10000), strategy = BackPressure,
            partitions = 8, maxAttempts = 3, backoffMillis = 200, timeoutSeconds = 30,
            keyField = Some("app_id"))
```

- Each queue has `partitions` worker fibers that take from one list of waiting jobs
  (`WaitingJobs`, an immutable value in a `TRef`, so every take and add is one atomic
  step). A free worker takes the best job whose key no other worker holds: jobs with the
  same key never run at the same time and start in order, while other keys run in
  parallel and one slow key never holds up the others.
- The order is a rank: arrival time minus `priority x agingSeconds`, then arrival number.
  A higher priority starts first, one priority in arrival order, and a low priority job
  waits at most `9 x agingSeconds` longer than without priorities. Only the first waiting
  job of each key is a candidate, so a take looks at a few jobs.
- `capacity` limits the waiting jobs of the queue. `None` means unbounded.
- `strategy` decides what happens when a bounded queue is full: `BackPressure` suspends
  the caller until there is room, `Dropping` rejects the new job (`429`), `Sliding` drops
  the oldest waiting job (it is marked `Dropped`).
- A change of the queue's settings swaps them in place (`QueueManager.reconfigure`): more
  workers start, extra ones end after their job, waiting jobs stay where they are.

## Running a job

The worker takes a job from its lane and hands it to the `Runner`:

1. The job is marked `Running`, and its fiber is registered in `RunningJobs`.
2. A fresh `JobContext` is created with an empty undo stack.
3. The handler runs with the queue's timeout. Failures are retried with exponential
   backoff up to `maxAttempts`.
4. The final status (`Succeeded`, `Failed`, `Stopped`, `Interrupted`, ...) and every step
   in between are written to the job's timeline.

Before a job starts, and before each retry, the engine's `Circuits` check the hosts the job
is known to call: while one of their circuit breakers is open the job is held aside, still
`Enqueued`, and goes back to its queue when the circuit lets it through
([circuit-breaker.md](circuit-breaker.md)).

### Side effects and undo

`ctx.http(name)(call)(undo)` and `ctx.sql(name)(query)(undo)`:

1. record `SideEffectStarted` in the timeline,
2. run the effect and measure it,
3. save a `SideEffect` (kind, name, start, duration, ok or failed, undo status),
4. on success, push the undo onto the job's stack.

### Stop, interrupt and delete

| Action | Running job | Side effects |
|---|---|---|
| `stop` | the fiber is interrupted | undos run newest first; each result is recorded (`Undone` or `UndoFailed`) |
| `interrupt` | the fiber is interrupted | kept |
| `kill` | closed `Failed` (code `killed`) at once; the fiber is interrupted and left behind | kept; one it started may still finish |
| `delete` | refused with `409` | |

A job that fails on its own keeps its side effects; revert happens on stop, on a lost race
and when a sibling in a flow fails.

A job's fiber is a daemon; the worker races its end against a kill signal. A stop,
interrupt, timeout or runtime limit that the fiber ignores for `killAfterSeconds` fires the
kill, so a handler stuck in an uninterruptible call never holds its worker or a stop
forever. A killed job is not run again (its old fiber could still be working); the
`zstrawberries_zombie_fibers` gauge counts such fibers until they end.

## Hub, races, schedules and flows

- **Topics** wrap a ZIO `Hub`. Publishing an event enqueues one job per subscriber, each in
  the subscriber's queue with the subscriber's handler.
- **Races** start two jobs together on their own fibers and race them: the first success
  wins, the loser is cancelled and reverted.
- **JobScheduler** holds delayed jobs (`delaySeconds`, `runAt`) and recurring templates
  (`everySeconds`, `cron` in UTC). Each run of a recurring job is a new job listed as a
  child of its template.
- **Flows** enqueue the children first, wait on one `Promise` per child, and enqueue the
  parent when all succeeded. A failed child fails the parent and stops the running siblings.

## Storage

z-strawberries keeps its state in memory and makes it durable with an append-only log.

- Every change (a job saved, a timeline event, a side effect, a delete) is one JSON line in
  `segment-NNNNNN.log` in the data directory.
- **Group commit.** Writes go into a queue. One fiber takes them in batches
  (`ZStream.groupedWithin`), appends the whole batch and calls fsync once. An enqueue
  request waits on a `Promise` completed after that fsync, so `200 OK` means the job is on
  disk. Status changes and events are written in the background, in order.
- **Back pressure.** The write queue holds `ZSTRAWBERRIES_BATCH_SIZE * 64` changes (128,000
  by default). When fsync is slow and the queue is full, a writer fiber waits for room
  (suspended; no thread is blocked), so the queue never grows. So that waiting requests do
  not pile up in memory either, requests that add jobs (`POST /jobs`, bulk, publish, flows,
  races, retries, run now) get `503` with `Retry-After: 1` while the queue is full. Reads,
  stops and cancels still go through. Single server only: in a cluster, writes go through
  Raft instead.
- **Segments and compaction.** A segment is closed at 64 MB. After two full segments the
  server writes `snapshot-NNNNNN.jsonl` with the whole state and deletes older files.
- **Retention.** All unfinished jobs are kept. Of the finished jobs, the newest
  `ZSTRAWBERRIES_KEEP_FINISHED` are kept.
- **Replay.** On start the newest snapshot is loaded, then newer segments. A half-written
  last line from a crash is skipped.
- **Delivery.** Jobs are delivered at least once. Enqueued and scheduled jobs come back
  after a restart; a job that was running is enqueued again and starts over, so handlers
  should be idempotent.

## Monitoring

- **Timeline**: every job keeps an ordered list of events with millisecond timestamps.
- **Logs**: every log line written while a job runs carries a `job_id` annotation.
- **Metrics**: counters, gauges and histograms per queue at `/metrics` (Prometheus format).
- **Live events**: `/events` streams every timeline event as Server-Sent Events;
  `/events?job=ID` streams one job.
