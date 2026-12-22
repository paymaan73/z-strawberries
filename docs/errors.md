# Error groups

Every failed attempt of a project's jobs is put in an **error group**: the failures of one
job kind with the same error class and the same message once ids, numbers and quoted
strings are left out. A thousand jobs that fail with `Couldn't find User with 'id'=42`,
`...'id'=43` and so on are one group with a count, not a thousand lines to read. The
Errors page of the dashboard lists the groups, `GET /errors` serves them, and two alert
kinds watch them.

## What is grouped

A failed attempt is recorded when:

- the handler failed (an attempt that is retried later counts too, so `count` is failed
  attempts, `jobs` the distinct jobs);
- a webhook answered non-2xx: its JSON failure body gives the class, the message, the
  backtrace, the service and `retry` ([rails.md](rails.md), "Failure answers");
- a pull worker called `fail` (the same fields, [workers.md](workers.md)), or its lease
  expired (error class `LeaseExpired`);
- a job's handler is unknown, its runtime limit ended it, or it was killed.

A job stopped or cancelled by hand is not a failure. Failed attempts of replays
([replay.md](replay.md)) are not recorded.

The group is the hash of the project, the **job kind**, the **error class** and the
**normalized message**:

| Part | Taken from |
|---|---|
| Job kind | the payload's `job_class` (as a Rails or ActiveJob client sends it), else the handler |
| Error class | the app's `error_class`; else the job error's code (`JobError(code, message)`, `card_declined`); else the exception class |
| Message | the app's `error`, else the error's message, before normalization |

Normalization, in this order:

| In the message | Becomes |
|---|---|
| Ruby object addresses `#<User:0x000055d5c8a1b2c8 @id=3>` | `#<User>` |
| A URL's query string `?id=5&t=9` | `?<q>` |
| Email addresses | `<email>` |
| UUIDs | `<uuid>` |
| Quoted strings `'id'`, `"no way"` | `<str>` |
| Hex ids of 8 or more characters with a digit and a letter, and `0x...` | `<hex>` |
| Numbers, also decimals | `<n>` |

Runs of white space become one space and the result is cut to 500 characters. Words that
happen to be hex letters only (`deadbeef`) stay. The group keeps the newest raw message as
its sample and the normalized one in `normalized`.

## Status and regressions

A group is `open`, `resolved` or `ignored`:

- **Resolve** a group when its cause is fixed. If it fails again it opens again by itself,
  with `regressedAt` and `regressions` counted, and a `NewError` alert fires as a
  regression.
- **Ignore** a group that is known and accepted. It keeps counting but stays ignored and
  raises no alert.
- **Reopen** an ignored or resolved group by hand.
- **Retry** runs again every job of the group that ended `Failed` with its last failure in
  the group, like `POST /jobs/retry` with their ids.

Changing a status needs operator ([security.md](security.md)) and is audited
(`errors.resolve`, `errors.ignore`, `errors.reopen`, `errors.retry`); reading needs viewer.

## Dashboard, API and command line

The Errors page lists the groups of the project with their failures per hour over the last
24 hours, counts and when they were last seen, filtered by status; the sidebar shows the
number of open groups. A group's page has the sample message, the newest backtrace, the
hourly counts, its recent jobs and the actions. A job's page lists its failed attempts with
their backtraces and links each to its group.

API: [api.md](api.md), "Error groups". Command line:

```bash
z-strawberries errors                      # open groups
z-strawberries errors --status all --limit 500
z-strawberries error 3f9c2a7d1e0b4c55      # one group, with the backtrace
z-strawberries error resolve 3f9c2a7d1e0b4c55
z-strawberries error retry 3f9c2a7d1e0b4c55
```

## Alerts

`NewError` fires once per group when a group appears or a resolved group fails again.
`ErrorSpike` fires while an open group failed at least `minFailures` times in
`windowMinutes`. Both take `queues`, `handlers` and `errorCodes` (matched against the error
class) as filters and group incidents by the `error` label. See [alerts.md](alerts.md).

## Redaction

Secrets in URLs are replaced before any text is stored, shown or sent: in errors
and messages, timelines, side effect names, recorded calls, circuit `lastError`, alert
messages, error groups and the audit log.

- Query parameters whose name contains `token`, `key`, `secret`, `sig`, `signature`,
  `password`, `pass`, `auth`, `credential`, `api_key` or `access_token` (any case) keep
  their name: `?token=***&page=2`.
- User info in a URL: `https://***@db.example.com/`.

The job's payload itself is stored as sent: a URL with a token in it still works when the
job runs. Keep secrets out of payloads where possible and use a signing secret for webhooks
([rails.md](rails.md)).

## Limits and retention

| What | Limit |
|---|---|
| Groups per project | 2000; resolved and ignored groups seen longest ago are dropped first, then open ones |
| Recent jobs per group | 20 |
| Failure times per group (for spikes) | the newest 200 |
| Hourly counts | the last 24 hours |
| Failed attempts kept per job | 10, removed with the job (delete or retention) |
| Backtrace | 50 lines of 500 characters |
| Error class, message | 200 and 4000 characters |

Groups are in the project's log and snapshots (encrypted with them when
[encryption at rest](encryption.md) is on). A backup (`GET /backup`) does not carry them.

## In a cluster

Failures, status changes and webhook secrets are entries of the project's replicated log
(`AttemptFailed`, `FailureKept`, `ErrorChanged`, `WebhookChanged`; cluster protocol version
11), written by the project's leader, so every node has them and a new leader goes on with
the same groups and statuses. While a cluster is being upgraded and some node runs an
older version, no failure is grouped and status changes and webhook secret changes answer
409; the server-wide `ZSTRAWBERRIES_WEBHOOK_SECRET` signs webhooks meanwhile.
