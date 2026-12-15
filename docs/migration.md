# Copying jobs in from another job system

z-strawberries can copy the jobs of another job system that keeps them in Redis: the ones
waiting in its queues, scheduled for later, waiting for a retry, and (if you choose) the ones
its workers run right now. Each job keeps its payload and its run time.

A **layout** says how a job system keeps its jobs in Redis. Sidekiq, Bull/BullMQ and Resque
come with the server; for any other system you write its layout, in the dashboard or as a JSON
file.

Redis is only read. Every call goes through a read-only client (SCAN, TYPE, LRANGE, ZRANGE,
SSCAN, HSCAN, HGETALL, GET, INFO), and the tests check that every key is the same afterwards.

## Steps

1. Read the jobs with the layout. Nothing is copied yet; you see:
   - what each source of the layout holds;
   - the old queues and handlers, and which queue and handler each would go to here;
   - a few sample jobs.
2. Map what has no match:
   - A queue keeps its name if this project has a queue of that name.
   - A handler runs as the one with the same name in another spelling (`WelcomeMailerJob`
     runs as `welcome_mailer`, `welcome-mailer` or `welcome_mailer_job`).
   - Jobs whose queue or handler is not mapped stay where they are.
   - A handler can also be a [script worker](../README.md#script-workers-and-importing-jobs)
     written for the purpose.
3. Copy. Each job gets the idempotency key `<layout>:<queue>:<id>`, so copying again adds
   only the jobs that are new since the last time.
4. Stop the old system's workers for the queues you copied. If they keep running, a job
   runs in both places.

Jobs that the old system runs right now (Active) are left out unless you choose them: they
would run a second time here.

## From the dashboard

**New job** > **Copy jobs from Sidekiq, Bull or another system**.

## From the command line

Without `--yes`, `migrate` shows what is there and what would be copied, and copies nothing.

```bash
z-strawberries migrate layouts                         # the layouts that come with the server
z-strawberries migrate redis://localhost:6379/0 --from sidekiq
z-strawberries migrate redis://localhost:6379/0 --from sidekiq \
  --queues mailers=emails --handlers ReportJob=slow_report --yes
z-strawberries migrate layout bull > my-layout.json    # start your own from one
z-strawberries migrate redis://cache:6379/2 --from my-layout.json --states waiting,scheduled --yes
```

## From the API

| Call | What it does |
|---|---|
| `GET /migrate/layouts` | The layouts that come with the server. |
| `POST /migrate/scan` | Takes `{redisUrl, layout}` and says what is there. |
| `POST /migrate` | Takes `{redisUrl, layout, queues, handlers, states, dryRun}` and copies, or with `dryRun` only counts. |

## Writing a layout

```json
{
  "name": "acme",
  "description": "our in-house job runner",
  "sources": [
    { "key": "acme:{queue}:pending", "kind": "zset", "state": "Scheduled", "byId": "acme:job:{id}" },
    { "key": "acme:running", "kind": "hash", "state": "Active" }
  ],
  "fields": {
    "handler": ["task.name"],
    "payload": ["task.params"],
    "id": ["@id", "uid"],
    "queue": ["lane"],
    "attempts": ["tries"],
    "runAt": ["@score"],
    "runAtInSeconds": false
  }
}
```

### `sources`: where the jobs are

| Field | Meaning |
|---|---|
| `key` | A key, or a pattern of keys. `{queue}` stands for the queue's name and becomes the job's queue. `*` stands for anything. |
| `kind` | The key's Redis type: `list`, `zset`, `set`, `hash` (each value is an item) or `string`. Matching keys of another type are left alone and counted. |
| `state` | What the jobs there are: `Waiting`, `Scheduled`, `Retry` or `Active`. |
| `byId` | Optional. Each item is only a job's id, and the job itself is at this key, with `{queue}` and `{id}` filled in. That key holds a hash of fields or JSON text. |
| `inner` | Optional. The job is at this path inside each item. Sidekiq's running jobs keep it under `payload`. |

### `fields`: where a job's parts are

| Field | Meaning |
|---|---|
| `handler` | Paths to the job's handler or class. |
| `payload` | Paths to its arguments. An object becomes the payload's fields; a list becomes `arg1`, `arg2`, and so on. |
| `id` | Paths to its id. Without one, the id is a hash of its content. |
| `queue` | Paths to its queue. Needed when the key has no `{queue}`. |
| `attempts` | Paths to the number of attempts so far. |
| `runAt` | Paths to its run time. For `Scheduled` and `Retry` jobs, the values found are added up; Bull's is `timestamp` + `delay`. |
| `runAtInSeconds` | Set to `true` when the run time is in seconds, not milliseconds. |

How paths work:
- Each list of paths is tried in order, and the first path with a value wins.
- A path is dotted: `args.0.arguments`.
- JSON inside a text value is read as JSON.
- Special paths:
  - `@id`: the id from `byId`.
  - `@score`: the item's score in a zset.
  - `@key`: the Redis key.
  - `@field`: the field in a hash.

### The layouts that come with the server

- **sidekiq**
  - Sources: `queue:{queue}` (list), `schedule` and `retry` (zsets scored in seconds), and
    `*:work` (running jobs).
  - The handler is `wrapped` (ActiveJob) or `class`.
  - The payload is `args.0.arguments` (ActiveJob) or `args`.
  - With a namespace, put it before each key: `myapp:queue:{queue}`.
- **bull**
  - Sources: `bull:{queue}:wait`, `paused`, `prioritized`, `delayed` and `active`. Each holds
    job ids, and each job is a hash at `bull:{queue}:{id}`.
  - The handler is the job's `name` and the payload is `data`.
  - With another prefix, change it in each key.
- **resque**
  - Source: `resque:queue:{queue}`.
  - The handler is `class` and the payload is `args`.

### Limits

- A single read takes at most 100,000 jobs, and each source matches at most 10,000 keys.
  Copy a large system one source or one queue at a time.
- Systems that store a job as something other than JSON or a hash cannot be read this way.
  Python's RQ and Celery pickle jobs by default, for example.
