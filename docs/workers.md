# Pull workers and external queues

A queue can be **external**: the server keeps its jobs (enqueue, schedule, priorities, keys,
rate limit, retries, timeouts, the Busy page, alerts, metrics) but never runs them itself.
Programs outside the server lease the jobs over HTTP, run them in their own code, and report
back. This is how an application in another language runs z-strawberries jobs with its own
classes: a Rails app with Active Job, a Node app, a Python app, a PHP app.

Everything about a job of an external queue works as for an internal one, with one
difference: who runs the attempt. The server takes the job from the queue as one of its own
workers would, marks it `Running`, and hands it to the worker whose lease call claimed it.

- [Queues](#external-queues)
- [The protocol](#the-protocol)
- [Lease semantics](#lease-semantics)
- [A worker loop](#a-worker-loop)
- [Access](#access)
- [Cluster mode](#cluster-mode)
- [Metrics](#metrics)

## External queues

`external: true` on a queue, like any other queue option: in `POST /projects`,
`PUT /projects/{name}` (the queues), `queue add|update NAME --external true` in the command
line, or the External box in the dashboard's queue editor. It changes live: no restart, no
running job is interrupted ([Live queue changes](api.md#live-queue-changes)).

- **Internal to external**: the queue's server workers stop after their current job; waiting
  jobs wait for a lease.
- **External to internal**: server workers start and run the waiting jobs, with the server's
  handler of the job's name. A leased job runs to its end under its lease; if one of its
  retries is still waiting for a lease, that retry runs in the server instead (or fails if
  the server has no handler of that name).

A job of an external queue may name any handler (up to 200 characters): it is the worker's
job class, like `SendWelcomeEmailJob` or `Billing::ChargeJob`. The server does not check it
against its own handlers. Retry rules match the error class a worker reports (see `fail`),
so a rule `{"error":"ActiveRecord::RecordNotFound","action":"Fail"}` works as expected.

`partitions` does not apply to an external queue: the workers decide how many jobs they run
at once (with `max`). Key order still holds: a job of a key is not leased while another job
of that key runs. Races refuse external queues (both jobs must start in the server at the
same moment); flows, batches, schedules, unique jobs and idempotency keys work as for any
queue.

## The protocol

All calls are scoped to a project (the `/projects/{project}` prefix or the `X-Project`
header), send and answer JSON, and need an API key with the `worker` role (or operator or
admin) when access control is on.

| Method | Path | Body | Answer |
|---|---|---|---|
| POST | `/workers/lease` | `{"worker":"host-1:4242","queues":["default","mailers"],"max":5,"leaseSeconds":60,"waitSeconds":20}` | `{"jobs":[LeasedJob, ...]}` |
| POST | `/jobs/{id}/heartbeat` | `{"leaseToken":"...","leaseSeconds":60,"progress":42}` | `{"ok":true,"stop":false,"leaseExpiresAt":1797930208443}` |
| POST | `/jobs/{id}/complete` | `{"leaseToken":"...","result":{...}}` | `{"ok":true,"stopped":false}` |
| POST | `/jobs/{id}/fail` | `{"leaseToken":"...","error_class":"RuntimeError","error":"boom","backtrace":["..."],"retry":true,"service":"urmcore"}` | `{"ok":true,"stopped":false}` |
| POST | `/jobs/{id}/release` | `{"leaseToken":"..."}` | `{"ok":true,"stopped":false}` |
| GET | `/workers` | | `[{"name","queues","firstSeenAt","lastSeenAt","polling","jobs":[...]}]` |

A leased job:

```json
{"id": "1cf0d6ef-...", "queue": "mailers", "handler": "SendWelcomeEmailJob",
 "payload": {"user_id": "42"}, "attempt": 1, "maxAttempts": 3,
 "leaseToken": "6f1c2b9e-...", "leaseExpiresAt": 1797930208443, "timeoutSeconds": 300}
```

**Lease.** `worker` names the worker process (1 to 200 characters; host and pid is a good
choice). `queues` are checked in the order given: all leasable jobs of the first queue, then
the next. `max` is 1 to 100 (default 1), `leaseSeconds` 1 to 3600 (default 60),
`waitSeconds` 0 to 30 (default 20; more is taken as 30). The call answers as soon as at
least one job is leased, with up to `max` jobs, or after `waitSeconds` with `{"jobs":[]}`.
A queue that is not external is `400`, an unknown queue `404`. When the worker closes the
connection before the answer is sent (it is shutting down, or its HTTP client gave up
first), the server stops the call and hands the jobs it had leased back to their queues at
once, as `release` does, so they do not wait for their leases to expire. Through a node
that forwards the call to the project's leader this works as far as that node passes the
closed connection on; a job whose answer was already sent and lost is leased again after
its lease expires. Give the HTTP client a read timeout above `waitSeconds`.

**Heartbeat.** Extends the lease to now plus `leaseSeconds` (default: the lease's own length),
records `progress` (0 to 100) on the job, and counts as activity for
[stuck jobs](api.md#stuck-jobs-runtime-limits-and-force-kill). `stop: true` means the job was
stopped, interrupted, killed, passed its timeout or its runtime limit: the worker should
abort it and call `fail`. Send a heartbeat well within the lease, for example every third of
it.

**Complete.** The attempt succeeds. `result` (any JSON, optional) is kept on the job as the
checkpoint `result`. The call answers once the job is `Succeeded`.

**Fail.** The attempt fails. The job's error is `"error_class: error"`; the error class is the
error code that retry rules match (default `RuntimeError`). The queue's (or job's) retry
policy decides what follows, as for an internal job. `retry: false` fails the job now,
without further attempts (for errors the application knows are permanent); a follow-up job
of a matching `Fail` or `Retry` rule is still enqueued. A fail call takes the same path as a
webhook's failure answer ([rails.md](rails.md)): the failure is grouped by job kind (the
payload's `job_class`, else the handler), error class and message on the Errors page
([errors.md](errors.md)), and its `backtrace` (at most 50 lines of 500 characters) is kept
with the attempt in the job's `failures` and shown on the job page. `service` names the
upstream the failure belongs to: the failure counts for the circuit `service:<name>`
([circuit-breaker.md](circuit-breaker.md#circuits-per-service)), as a server error, or as a
client error (which does not count by default) with `retry: false`. Without `service` a
job whose payload names one counts for that service, and so does each `complete` (as a
success), so a half-open circuit can close again. An attempt whose lease expired fails with
the error class `LeaseExpired` and is grouped like any failure.

**Release.** The worker hands the job back without finishing it, for example when it shuts
down: the attempt does not count (the job's `attempts` go back to what they were before
this lease), the job is `Enqueued` again in its queue and the next lease call gets it,
from the start (its saved checkpoints stay). The job's timeline says it was handed back.
After a stop the call answers `stopped: true` and changes nothing. A worker that dies
without calling it is covered by the lease expiry instead (that attempt counts).

**Errors.** As in the rest of the API, `{"message": ...}` with 400, 401, 403 or 404; and
`409 {"error":"lease_lost","message":...}` from heartbeat, complete, fail and release when the lease
is no longer the caller's: it expired, the token is wrong, the job's project has a new
leader, or (for `complete`) the job was stopped meanwhile. On `lease_lost` the worker stops
working on the job and reports nothing more; the server has already decided what happens to
it.

## Lease semantics

- A leased job is `Running` from the moment it is leased, on the Busy page (with the worker's
  name), in `GET /queues`, in the metrics and in alerts. Each lease is one attempt: the
  attempt number counts as for an internal job, and `timeoutSeconds` (the queue's
  `timeoutSeconds`) bounds it whatever the heartbeats say.
- **Expiry.** A lease that is not extended in time ends the attempt with the error class
  `LeaseExpired` (`"LeaseExpired: the lease of pull worker host-1:4242 expired: ..."`); the
  retry policy applies. The worker's next call for that job gets `409 lease_lost`.
- **Retries.** A failed attempt that is retried waits for the queue's backoff, then for the
  next lease call of the queue; meanwhile the job stays `Running` (as an internal job does
  between its attempts). A retry is leased before new jobs of its queue.
- **Stop, interrupt, kill, timeout, runtime limit.** The job ends on the server at once with
  the status that applies (`Stopped`, `Interrupted`, `Failed`). The worker learns it from its
  next heartbeat (`stop: true`); a `fail` it sends then is noted on the timeline and answers
  `stopped: true`; a `complete` is refused with `lease_lost`, since the job has ended.
- **Pause, quiet, rate limit, circuits.** A paused queue or a quiet server leases nothing. The
  rate limit counts every lease (and every retry) as a start. A job whose hosts' circuits are
  open (`hosts` of the queue) is held as usual and leased once they let it through.
- **Delivery.** At least once, as for internal jobs: a job whose worker dies is leased again
  after its lease expires (as a new attempt), and a restart or a new leader runs leased jobs
  again (see below). Make job code idempotent, or use the job id as an idempotency key.

## A worker loop

The shape every adapter follows, here with curl and jq (one job at a time):

```sh
URL=http://localhost:8080/projects/shop
AUTH="Authorization: Bearer $ZSTRAWBERRIES_API_KEY"
JSON="Content-Type: application/json"

while true; do
  jobs=$(curl -s -X POST "$URL/workers/lease" -H "$AUTH" -H "$JSON" \
    -d '{"worker":"'"$(hostname)"':'$$'","queues":["mailers"],"max":1,"leaseSeconds":60,"waitSeconds":20}')
  echo "$jobs" | jq -c '.jobs[]' | while read -r job; do
    id=$(echo "$job" | jq -r .id)
    token=$(echo "$job" | jq -r .leaseToken)
    # Heartbeat every 20 s while the job runs; stop when the server says so.
    ( while sleep 20; do
        curl -s -X POST "$URL/jobs/$id/heartbeat" -H "$AUTH" -H "$JSON" \
          -d '{"leaseToken":"'"$token"'"}' | jq -e '.stop == false' >/dev/null || break
      done ) &
    beat=$!
    if ./run-job "$job"; then
      curl -s -X POST "$URL/jobs/$id/complete" -H "$AUTH" -H "$JSON" \
        -d '{"leaseToken":"'"$token"'","result":{"ok":true}}'
    else
      curl -s -X POST "$URL/jobs/$id/fail" -H "$AUTH" -H "$JSON" \
        -d '{"leaseToken":"'"$token"'","error_class":"JobFailed","error":"run-job exited non-zero"}'
    fi
    kill $beat
  done
done
```

A real worker runs several jobs at once (`max` above 1, a thread or process per job), keeps
one heartbeat loop for all the jobs it holds, aborts a job when its heartbeat answers
`stop: true` or `409`, and on shutdown stops leasing, finishes what it can and releases
(`POST /jobs/{id}/release`) what it holds, then exits. The Ruby client has `lease`,
`heartbeat`, `complete`, `fail_job`, `release` and `workers`
([clients.md](clients.md)).

## Access

The `worker` role allows exactly the calls above in its project (or in every project, for an
organization grant): lease, heartbeat, complete, fail, release and `GET /workers`, and
enqueue (`POST /jobs`), because a job often enqueues follow-up jobs (ActiveJob's
`perform_later` inside a job). It reads no other job, queue or setting and changes nothing
else. Operators and admins may make these calls too;
viewers may only read `GET /workers`. A worker's API key:

```sh
z-strawberries key create rails-workers --grants worker:shop
```

Lease, heartbeat, complete and fail are not written to the audit log (a lease call runs every
few seconds per worker, and the job's own timeline records every lease, report and expiry);
see [security.md](security.md).

## Cluster mode

The worker routes are answered by the project's leader, like every other job route: any
node forwards the call to the leader and returns its answer (a long-poll included), and
answers `503` with `Retry-After` while the project has no leader.

Leases are kept in the leader's memory, not in the replicated log. When the leader changes
(a failover, a drain, a restart), the new leader runs the jobs that were leased again, as it
runs every job that was `Running` on the old leader: they go back to their queue
(`Recovered` on the timeline) and are leased again with the next attempt number. A worker
that still runs such a job gets `409 lease_lost` at its next call and should drop it. A
graceful handover (drain, rolling restart) waits for running jobs first, leased ones
included, so workers that heartbeat and finish within the shutdown timeout are not cut off.

External queues and the `worker` role are new to the cluster protocol (version 12): until
every node runs 0.15.0 or newer, a queue with `external: true` and a grant of the `worker`
role answer `409` ([cluster.md](cluster.md)).

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `zstrawberries_jobs_leased` | project, queue, node | Jobs leased by pull workers now |
| `zstrawberries_leases_total` | project, queue, node | Leases given (one per attempt) |
| `zstrawberries_lease_expired_total` | project, queue, node | Leases that expired without a report (attempts that failed with `LeaseExpired`) |
| `zstrawberries_pull_workers` | project, node | Pull workers that called in the last 90 seconds or wait in a lease call |

Leased jobs are also counted in `zstrawberries_jobs_running` and the job counters, like
every running job.
