# Circuit breakers per host

When an outside service the jobs call (a payment API, an SMS provider, a webhook receiver)
starts failing, retrying every job against it only burns attempts and adds load to a
service that is already down. z-strawberries keeps a circuit breaker for every host the
jobs of a project call. When a host keeps failing, its circuit **opens** and the jobs that
call it are **held**: they are not failed and no attempt is counted. After a cool-down the
circuit goes **half-open** and one trial job (or a few) goes through. When the trials work
the circuit **closes** and the held jobs go on.

```
            failures pass the limit                open time is over
  Closed  -------------------------->  Open  ------------------------>  HalfOpen
    ^                                   ^                                  |
    |                                   |        a trial call fails        |
    |                                   +----------------------------------+
    |                 trialCalls successes                                 |
    +----------------------------------------------------------------------+
```

## Which hosts are watched

A circuit is kept per project and host. Hosts are learned from the HTTP side effects of
jobs: every `ctx.http(name)(call)(undo)` whose `name` holds a URL counts for that URL's
host (lowercase, without port):

```scala
ctx.http(s"POST https://api.stripe.com/v1/charges")(charge)(refund)
```

A side effect without a URL in its name is not counted. The built-in `webhook` handler
names its side effect `POST <url>`, so webhooks are counted too. A handler that uses its
own HTTP client can fail with `HttpStatusError(status, message)` so the status is seen.

### Circuits per service

A host is not always the thing that fails. Many jobs call one Rails app (one host) that in
turn calls a CRM, a billing service and a mail provider: when the CRM is down, a circuit
for the Rails host would hold every job, also those that never touch the CRM. A circuit can
therefore be keyed by a service name instead of a host, written `service:<name>`
(lowercase letters, digits, `.`, `_` and `-`, up to 63 characters):

- a job whose payload has `service` (`{"service":"crm"}`) counts its calls for
  `service:crm` instead of the URL's host;
- a failure that names a service counts for that service instead: a webhook answer with
  `"service":"crm"` in its JSON body or an `X-ZS-Service: crm` header ([rails.md](rails.md)),
  an `AppError` with a `service` from a handler, or a pull worker's `fail` call with a
  `service` ([workers.md](workers.md));
- a queue can list services in `hosts` (`"hosts":["service:crm"]`).
- a webhook failure the app answered in the failure format (a JSON body with `error_class`
  and `error`) never counts against the URL's host: the host is up and the job failed. It
  counts for the service it names, or the job's payload `service`, and otherwise for no
  circuit. A plain 5xx, a timeout or a refused connection still counts for the host.

Service circuits work like host circuits in every other way: the same settings, the same
API with the key in the path (`GET /circuits/service:crm`), the same alerts and metrics.

## Which jobs are held

A job is known to call a host, and is held while that host's circuit is open, when one of
these is true:

1. its queue lists the host in `hosts`: `{"name":"payments","hosts":["api.stripe.com"]}`
   (`z-strawberries queue update payments --hosts api.stripe.com`);
2. it is a `webhook` job and its payload `url` is on the host, or its payload names a
   `service` (then the job is held by that service's circuit, not by the host's);
3. an earlier attempt of the job failed on the host (a failure that counts, see below).
   This holds the retries of any job, also one in a queue without `hosts`.

A job that is not known to call an open host runs as usual; its calls to the host are
still counted.

What being held means:

- A job that waits to start stays `Enqueued` with its attempts as they were. It is taken
  out of its queue, so it holds no worker; other jobs of the queue go on. `GET /queues`
  counts it in `waiting` and in `heldByCircuit`; its timeline says
  `held: the circuit for api.stripe.com is open`.
- A retry of a running job that would start while the circuit is open does not start: the
  job goes back to `Enqueued` and is held the same way. The next run goes on counting from
  the attempt after the last one, and its saved steps are kept.
- When the circuit goes half-open, up to `trialCalls` held jobs go back to their queue as
  trials. When it closes, every held job goes back. A job goes back to the end of its queue.
- A job's total runtime limit (`maxRuntimeSeconds`) keeps counting while it is held.
- After a restart (or on a new cluster leader) every circuit starts closed: held jobs are
  `Enqueued` and run again; if the host still fails, the circuit opens again.

## When a circuit opens

| Setting | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false`: never opens by itself (forcing it open still works) |
| `failureRatePercent` | 50 | Opens when this share of the calls in the window failed (0: off) |
| `minCalls` | 10 | ... with at least this many calls in the window |
| `windowSeconds` | 60 | The sliding window of calls |
| `consecutiveFailures` | 5 | Opens after this many failures in a row (0: off) |
| `openSeconds` | 30 | How long it stays open the first time |
| `maxOpenSeconds` | 600 | Each open in a row (a trial that failed) doubles the open time, up to this |
| `trialCalls` | 1 | Half-open: this many successful calls close it; at most this many trial jobs run at once |
| `failOn` | `ServerError`, `TooManyRequests`, `Timeout`, `Connection` | Which failures count |

Failure kinds: `ServerError` (HTTP 5xx), `TooManyRequests` (429), `ClientError` (another
4xx; not counted by default: the request was wrong, not the host), `Timeout` (the call timed
out, or the attempt timed out during the call), `Connection` (refused, reset, unknown host,
TLS), `Other` (any other error). A failure that does not count is a success for the circuit:
the host answered.

The project's settings apply to every host; a host can have its own:

```bash
z-strawberries circuit settings defaults.json                      # the project's defaults
z-strawberries circuit settings stripe.json --host api.stripe.com  # one host
z-strawberries circuit settings --host api.stripe.com --remove     # back to the defaults
```

```json
{"failureRatePercent": 50, "minCalls": 20, "windowSeconds": 60, "consecutiveFailures": 10,
 "openSeconds": 30, "maxOpenSeconds": 600, "trialCalls": 2,
 "failOn": ["ServerError", "TooManyRequests", "Timeout", "Connection"]}
```

## By hand

- **Force open**: every job that calls the host is held until the circuit is closed or
  reset, for example during the provider's maintenance window.
- **Force close**: held jobs go back to their queues and failures no longer open it.
- **Reset**: back to automatic, closed, with fresh counts.

A forced state is kept until a reset, also across restarts and on a new cluster leader.

| Where | How |
|---|---|
| API | `POST /circuits/{host}/open`, `/close`, `/reset` (see [api.md](api.md#circuit-breakers)) |
| Command line | `z-strawberries circuit open HOST`, `circuit close HOST`, `circuit reset HOST`, `circuits` |
| Dashboard | the Circuits page: every host with its state, calls, failures and held jobs, and Open, Close and Reset buttons; the project's default settings |

With access control on, reading needs a viewer, forcing, resetting and changing settings an
operator of the project. Every change is in the audit log (`circuits.open`,
`circuits.close`, `circuits.reset`, `circuits.settings`, `circuits.host-settings`,
`circuits.host-settings-remove`).

## Alerts and metrics

An alert rule of kind `CircuitOpen` opens an incident when a circuit is open (or half-open)
longer than `seconds` (default 0: at once), one per host, and resolves it when the circuit
closes; `hosts` limits it to some hosts. See [alerts.md](alerts.md). Use
`"resolveAfterMinutes": 0` to get the resolve message as soon as it closes.

Metrics at `/metrics`, labelled by `project`, `node` and `host`:

| Metric | Meaning |
|---|---|
| `zstrawberries_circuit_state` | 0 closed, 1 half-open, 2 open |
| `zstrawberries_circuit_trips_total` | How often the circuit opened |
| `zstrawberries_circuit_held_jobs` | Jobs held now (by project, no host label) |

## In a cluster

The project's leader runs the project's engine, and with it the circuits: it alone counts
calls, opens and closes circuits and holds jobs. The settings and the forced states are in
the project's replicated log (`CircuitChanged`, cluster protocol version 8), so the next
leader has them; the automatic state (the counts, open or closed) is not replicated, and a
new leader starts every circuit closed. Settings and forced states can be changed once every
node runs 0.13.0 or newer; before that the API answers 409. A reset that removes no forced
state works at any version.

## Limits

- Error texts and `lastError` are stored with secrets redacted: query parameters such as
  `token`, `key`, `secret` or `signature`, and user info in URLs, show as `***`
  ([errors.md](errors.md)).
- Hosts are known from the names of side effects; a call made outside `ctx.http`, or a
  script worker's own calls, is not counted. Declare such hosts on the queue (`hosts`) and
  force the circuit by hand if needed.
- At most 1000 hosts are remembered per project; closed hosts called longest ago are
  forgotten first.
- Replays ([replay.md](replay.md)) are not real calls: a replay's calls, also live calls
  with `allowLive`, do not count for any circuit, and an open circuit does not hold a
  replay. A promoted replay is a real run again and is held and counted as usual.
