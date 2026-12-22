# Clients

z-strawberries is a plain JSON-over-HTTP service, so any language can enqueue, inspect, stop
and delete jobs. The included clients have no third-party dependencies:

| Language | File | Requires |
|---|---|---|
| Node.js | `clients/node/z-strawberries.mjs` (or `npm install ./clients/node`) | Node.js 18+ (built-in `fetch`); also Deno, Bun and browsers |
| Python | `clients/python/z_strawberries.py` | Python 3.8+, standard library only |
| Ruby | `clients/ruby/z_strawberries.rb` | standard library only; see [docs/rails.md](rails.md) |
| Rails (ActiveJob adapter) | `clients/rails` (gem `z_strawberries-rails`) | Ruby 3.1+, Rails 7.0 to 8.1; see [clients/rails/README.md](../clients/rails/README.md) |
| Go | `github.com/paymaan73/z-strawberries/clients/go` | standard library only |

A Rails app does not need the client to move its jobs: the `z_strawberries-rails` gem is an
ActiveJob adapter (`config.active_job.queue_adapter = :z_strawberries`) with a signed perform
endpoint, a pull worker, Sidekiq compatibility and rake tasks for queues, schedules and the
jobs still in Sidekiq ([clients/rails/README.md](../clients/rails/README.md)).

For anything else, call the [HTTP API](api.md) or generate a client from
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

Every client's enqueue takes the job's `priority` (0 to 9, higher starts first), a unique
key (`unique_key` / `uniqueKey` / `UniqueKey`, or `unique` with `fields`, `scope` and
`onConflict`; see [Unique jobs](api.md#unique-jobs)) and the limits `max_runtime_seconds`
and `stuck_after_seconds` (`maxRuntimeSeconds`, `stuckAfterSeconds`; Go
`MaxRuntimeSeconds`, `StuckAfterSeconds`). A unique key another job holds is a `Conflict`
that names the holder: `job_id` in Ruby and Python, `jobId` in Node.js, `Error.JobID` in
Go. `kill(id)` (`Kill` in Go) force kills a running job that does not respond.

The Ruby client also speaks the pull worker protocol ([workers.md](workers.md)):
`lease(worker:, queues:, max:, lease_seconds:, wait_seconds:)` returns the leased jobs,
`heartbeat(id, token, progress:)`, `complete(id, token, result:)` and
`fail_job(id, token, error_class:, error:, backtrace:, retryable:, service:)` report on one,
`release(id, token)` hands one back on shutdown, and `workers` lists the pull workers. A lost lease raises `LeaseLost` (a `Conflict`).

```python
try:
    zs.enqueue("reports", "send_report", {"user": "7"}, priority=7,
               unique={"fields": ["user"]})      # one report per user at a time
except Conflict as e:
    print("already queued or running:", e.job_id)
```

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

An initializer, controllers and the webhook handler: [docs/rails.md](rails.md).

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
