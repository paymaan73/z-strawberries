# Alerts and notifications

z-strawberries watches each project with **alert rules** and tells people when something
goes wrong: in Slack, by a signed webhook, by email or in Microsoft Teams. One problem opens
one **incident**; the incident sends one message, counts further occurrences quietly, and
sends one more message when it is resolved. Rules, channels and incidents are kept in the
project's log, so a restart keeps them and every node of a cluster has the same ones.

Set them up on the dashboard's **Alerts** page, with `z-strawberries alerts ...` (see
[cli.md](cli.md)) or with the HTTP API (`/alerts`, see [api.md](api.md)). For buttons in
Slack messages and the `/zs` command, see [slack.md](slack.md).

## Rules

| Kind | Fires when | Settings |
|---|---|---|
| `JobFailed` | A job attempt failed (or, with `lastAttemptOnly`, a job gave up after its last attempt) | `queues`, `handlers`, `errorCodes` (empty: all), `lastAttemptOnly` |
| `FailureRate` | At least `percent` % of the jobs that ended in the last `windowMinutes` failed, with at least `minJobs` ended jobs | `percent` (20), `windowMinutes` (15), `minJobs` (10), `queues`, `handlers` |
| `QueueBacklog` | The oldest waiting job of a queue waits longer than `seconds` (900); with `saturated`, also when the queue's scaling hint says it is saturated (see `saturation` in `GET /queues`) | `seconds`, `saturated`, `queues` |
| `JobStuck` | A job runs longer than `seconds` (1800), or, with `idleSeconds`, writes no timeline line or heartbeat for that long, or the engine marked it stuck (the queue's or job's `stuckAfterSeconds`) | `seconds`, `idleSeconds`, `queues`, `handlers` |
| `QueuePaused` | A queue has been paused longer than `seconds` (3600) | `seconds`, `queues` |
| `NodeNotReady` | Cluster: a node is unreachable or not ready for longer than `seconds` (60) | `seconds` |
| `ProjectLeaderless` | Cluster: a project has had no leader for longer than `seconds` (60) | `seconds` |
| `CircuitOpen` | A host's circuit breaker is open or half-open for longer than `seconds` (0: at once); resolved when it closes ([circuit-breaker.md](circuit-breaker.md)). From cluster version 8 | `seconds`, `hosts` (empty: all) |
| `SchemaDrift` | A handler's payloads break its learned schema ([schemas.md](schemas.md)): a field missing, of another type or null in at least `percent` % of the handler's newest `lastJobs` checked payloads, with at least `minJobs` of them. Unexpected new fields never fire. From cluster version 10 | `percent` (20), `lastJobs` (200, at most 1000), `minJobs` (10), `handlers` |
| `NewError` | A new error group appeared ([errors.md](errors.md)), or a resolved one failed again (a regression). Ignored groups never fire. Each group opens one incident. From cluster version 11 | `queues`, `handlers`, `errorCodes` (match the error class; empty: all) |
| `ErrorSpike` | An open error group failed at least `minFailures` times in the last `windowMinutes`. From cluster version 11 | `minFailures` (10, 1 to 200), `windowMinutes` (15), `queues`, `handlers`, `errorCodes` |

Every rule also has:

| Field | Default | Meaning |
|---|---|---|
| `name` | | Shown in every message |
| `enabled` | `true` | A rule that is turned off resolves its open incidents |
| `severity` | `Warning` | `Info`, `Warning` or `Critical`; a channel can take only some (`minSeverity`) |
| `groupBy` | by kind | The labels that make one incident: `JobFailed` groups by `queue` and `errorCode`, `FailureRate`, `QueueBacklog` and `QueuePaused` by `queue`, `JobStuck` by `job`, `NodeNotReady` by `node`, `ProjectLeaderless` by `project`, `CircuitOpen` by `host`, `SchemaDrift` by `handler` and `field`, `NewError` and `ErrorSpike` by `error` (the group id). Labels: `project`, `queue`, `handler`, `errorCode`, `job`, `node`, `host`, `field`, `error` |
| `cooldownMinutes` | 30 | After an incident of a group was announced, a new incident of the same group sends no message for this long. If it is still open when the cooldown ends, it is announced then |
| `resolveAfterMinutes` | 5 | An incident is resolved when its rule has not fired for this long (0: at the next round) |
| `remindEveryMinutes` | none | While it stays open (and is not acknowledged), send a reminder this often |
| `channels` | all | Channel names; empty means every enabled channel |
| `quietHours` | none | `{"from":"22:00","to":"07:00","timeZone":"Europe/Berlin"}`: no message in this time; an incident that is still open when it ends is announced then. A window may cross midnight |

Example (`z-strawberries alerts rule save payments.json`):

```json
{
  "name": "Payment failures",
  "kind": "JobFailed",
  "severity": "Critical",
  "queues": ["payments"],
  "errorCodes": [],
  "lastAttemptOnly": true,
  "cooldownMinutes": 30,
  "resolveAfterMinutes": 10,
  "channels": ["ops-slack", "pager"],
  "quietHours": null
}
```

A file with an `"id"` changes that rule; without one it adds a rule.

A `SchemaDrift` rule for one handler:

```json
{
  "name": "send_email payload changed",
  "kind": "SchemaDrift",
  "handlers": ["send_email"],
  "percent": 20,
  "lastJobs": 200,
  "minJobs": 10
}
```

Its incident reads like "Payload for send_email changed: field `to` missing in 37% of the
last 200 jobs since 10:42 UTC" and links to the handler's schema page. It resolves when the
share falls below `percent` (a fixed deploy, or the schema followed the new shape, see
[schemas.md](schemas.md)). The drift checks it counts are kept in the leader's memory, so
after a restart or a new leader it counts again from new jobs.

A `NewError` rule for a Rails app's jobs reads like "New error in SyncUserJob:
ActiveRecord::RecordNotFound" (or "Error regressed in ...") and links to the group on the
Errors page; an `ErrorSpike` incident reads like "Error spike in SyncUserJob: Timeout failed
42 times in 15 min" and resolves when the count falls below `minFailures`.

## Incidents

Each round (every `ZSTRAWBERRIES_ALERTS_EVERY_SECONDS`, 10 by default) the rules run against
the project. A rule that fires gives one **signal** per group (for example per queue and
error code); a signal opens an incident or adds to the open one of its group.

- **Opened**: one message, unless the group is in its cooldown, the rule is in its quiet
  hours, or the incident is already acknowledged.
- **Count**: further failures of the group add to `count`; no new message.
- **Reminder**: with `remindEveryMinutes`.
- **Resolved**: when the rule has not fired for `resolveAfterMinutes`, or the rule was turned
  off or removed. One "resolved" message goes out if the incident was announced.
- **Acknowledged** (dashboard, `z-strawberries alerts ack ID`, `POST
  /alerts/incidents/{id}/ack`, or the Acknowledge button in Slack): no reminders, and no first
  message if none went out yet. It still resolves by itself.

The newest 200 resolved incidents are kept; open ones always.

## Channels

| Kind | Fields | What is sent |
|---|---|---|
| `Slack` | `url` (incoming webhook) or `token` (bot token `xoxb-...`, scope `chat:write`) with `channel` (channel id) | A Block Kit message with severity, details and a link; with the Slack app set up also buttons (see [slack.md](slack.md)) |
| `Webhook` | `url`, optional `secret` | JSON, HMAC-signed (below) |
| `Email` | `to` (addresses) | A plain text email through the server's SMTP (`ZSTRAWBERRIES_SMTP_*`) |
| `Teams` | `url` (a Teams Workflows "When a Teams webhook request is received" URL, or an incoming webhook) | An Adaptive Card with an "Open in dashboard" button |

Every channel also has `name` (lowercase letters, digits, `-`, `_`; rules use it), `enabled`
and `minSeverity` (`Info`: everything). **Send test** (or `z-strawberries alerts test NAME`,
`POST /alerts/channels/{name}/test`) sends a test message at once and says what the receiver
answered.

**Secrets** (`url`, `token`, `secret`) never come back after they are saved: answers show a
URL as `https://hooks.slack.com/****`, a long token as `****` and its last 4 characters, a
signing secret as `****`. Sending the masked value back keeps the saved secret; an empty
string removes it. Error texts are cleaned of secrets and URL paths before they are logged
or stored.

### Delivery

A message is stored in the log first, then sent, one channel at a time. A failed send is
tried again with backoff (1 s, 2 s, 4 s, ... 5 tries), honouring `Retry-After`; a 4xx answer
other than 408 and 429 is not tried again. The result (sent or not, tries, the receiver's
answer) is kept with the incident and shown on the Alerts page. Messages of one incident go
out in order: "resolved" never overtakes "opened".

### Webhook format

`POST` with `Content-Type: application/json` and these headers:

| Header | Value |
|---|---|
| `X-ZS-Event` | `incident.opened`, `incident.reminder` or `incident.resolved` |
| `X-ZS-Delivery` | `<incident id>:<message number>`: the same on every try, so a receiver can drop repeats |
| `X-ZS-Timestamp` | Unix seconds |
| `X-ZS-Signature` | `sha256=` and the hex HMAC-SHA256, keyed with the channel's `secret`, of `<timestamp>.<body>` (only with a secret) |

```json
{
  "event": "incident.opened",
  "deliveryId": "9b1c...:1",
  "project": "shop",
  "title": "Jobs failed in payments: card_declined",
  "severity": "Critical",
  "url": "https://jobs.example.com/#/jobs?status=Failed&queue=payments&project=shop",
  "incident": { "id": "9b1c...", "ruleId": "...", "ruleName": "Payment failures",
    "kind": "JobFailed", "group": "queue=payments,errorCode=card_declined", "title": "...",
    "detail": "...", "labels": {"project": "shop", "queue": "payments"}, "count": 3,
    "jobs": ["..."], "openedAt": 1767171600000, "lastSeenAt": 1767171660000 }
}
```

Checking the signature (Python):

```python
import hmac, hashlib, time
def genuine(secret, headers, body):
    ts = headers["X-ZS-Timestamp"]
    if abs(time.time() - int(ts)) > 300:
        return False
    mac = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest("sha256=" + mac, headers["X-ZS-Signature"])
```

## Who may do what

With access control on ([security.md](security.md)), a viewer of the project reads rules,
channels (secrets masked) and incidents; an operator also acknowledges incidents; only an
admin creates, changes and deletes rules and channels, and sends a test message. Every
change is in the audit log (`alerts.rule-create`, `alerts.channel-save`, `alerts.ack`, ...).
A `JobStuck` rule also fires for a job the engine marked stuck (its `stuckAfterSeconds`).

## In a cluster

Each project's rules run on that project's leader only, next to its engine. Incidents and
their messages are written to the project's Raft log before anything is sent, and each send
is marked as delivered in the log right after, as one step that a handover can not split.
So when the leader changes (a drain, a lost node), the new leader finds the open incidents
and sends exactly the messages that were not delivered yet: no incident is opened twice and
no message goes out twice. Failures already counted are remembered in the log too. Only if
a node dies between sending and marking can a message go out a second time; it then has the
same `X-ZS-Delivery`.

The cluster rules (`NodeNotReady`, `ProjectLeaderless`) run on the leader of the `default`
project, from the same view as `GET /cluster/overview`.

`SchemaDrift` rules can be saved once the cluster version is 9 (they answer 409 before);
`NewError` and `ErrorSpike` rules once it is 11.

Alert changes are new log entries (cluster protocol 5). While a cluster is being upgraded and
some node runs an older version, changing rules and channels answers 409 and incidents are
not stored; rules start once every node runs this version.

## Server settings

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_ALERTS` | `on` | `off` stops evaluating rules and sending (the API still works) |
| `ZSTRAWBERRIES_ALERTS_EVERY_SECONDS` | `10` | How often each project's rules run (1 to 300) |
| `ZSTRAWBERRIES_PUBLIC_URL` | the server's address | The dashboard's address in links of messages |
| `ZSTRAWBERRIES_SMTP_HOST` | none | SMTP server for email channels (without it email channels fail) |
| `ZSTRAWBERRIES_SMTP_PORT` | 587, 465 with `ssl`, 25 with `off` | |
| `ZSTRAWBERRIES_SMTP_TLS` | `starttls` | `starttls`, `ssl` or `off` |
| `ZSTRAWBERRIES_SMTP_USER`, `ZSTRAWBERRIES_SMTP_PASSWORD` | none | AUTH PLAIN, only over TLS in practice |
| `ZSTRAWBERRIES_SMTP_FROM` | `z-strawberries@<host>` | The sender address |

The Slack variables are in [slack.md](slack.md).
