# Payload schemas and drift

z-strawberries learns the shape of each handler's payload from the jobs that arrive: which
fields come, with which type, and how often. It makes a versioned **schema** of them and
compares every new payload with it. When a deploy drops a field or turns a number into a
string, the **drift** shows on the handler's schema page, can raise a `SchemaDrift` alert,
and in mode `Enforce` the enqueue is refused with `422` before a bad job is stored.

Nothing has to be set up: learning and drift recording (mode `Observe`) are on for every
handler. See the dashboard's **Schemas** page, `z-strawberries schema` ([cli.md](cli.md)) or
`/schemas` in the API ([api.md](api.md)).

## Types of payload values

A payload is a map of strings (`{"to": "sara@example.com", "count": "3"}`). Each value is
read as JSON when it looks like JSON, and its type is what it holds:

| Value | Type |
|---|---|
| `"sara@example.com"`, `"02134"`, `""` | `string` |
| `"3"`, `"-12"` | `integer` |
| `"4.50"`, `"1e3"` | `number` (a `number` field also takes integers) |
| `"true"`, `"false"` | `boolean` |
| `"null"` | `null` |
| `"{\"city\":\"Berlin\"}"` | `object`, and its keys as fields: `address.city` |
| `"[{\"sku\":\"a\"}]"` | `array`, its elements as `items[]` and their keys as `items[].sku` |

Paths join keys with `.`; a key that has `.`, `[`, `]` or `\` in it has them escaped with
`\`. Objects and arrays are followed down to 4 levels. An object with more than 50 keys is
kept as one `object` and not followed: such keys are usually data (a map from email to
count), and data does not belong in a schema.

## How a field is learned

Every path goes through stages:

| Stage | When |
|---|---|
| `Observed` | Seen, but not often enough or not with one type |
| `Candidate` | In at least `minPresence` of the window with a stable type, but fewer than `minPayloads` payloads came in yet |
| `Learned` | Part of the current schema version |
| `Deprecated` | In the schema, but not seen in the newest `deprecateAfter` payloads. It is kept (not required any more); it is learned again when it comes back. A field is never removed silently |

A path is learned when at least `minPayloads` payloads came in, it is in at least
`minPresence` of the newest `window` payloads, and one type makes up at least
`typeStability` of its values (`number` counts the integers too). It is **required** when it
is in at least `requiredPresence` of them, and **nullable** when some of its values were
`null`. An element of an array (`items[]`) is never required: an empty array is fine.

When the values of a learned field settle on another type (the new type alone makes up
`typeStability` of the window), the schema follows with a new version. Until then every such
payload is drift. Under `Enforce` the payloads with the new type are refused and never
learned from, so an enforced schema does not follow.

Every few seconds (`ZSTRAWBERRIES_SCHEMA_EVERY_SECONDS`, 5) the learned fields are compared
with the current version; when they differ, a new version is stored. Version 1 is the first
learned one.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `mode` | `Observe` | `Off`, `Observe` or `Enforce` (below) |
| `minPresence` | `0.8` | Learned when in this share of the window |
| `requiredPresence` | `0.99` | Required when in this share |
| `typeStability` | `0.95` | The share of its values one type must have |
| `window` | `1000` | Presence and types are measured over the newest N payloads |
| `minPayloads` | `100` | Nothing is learned before this many payloads (1 to `window`) |
| `deprecateAfter` | `1000` | Deprecated after this many payloads without the field |

Settings are saved per handler, or for the whole project with the handler name `*`
(`PUT /schemas/*/settings`). A handler without its own settings uses the project's, else
these defaults. `DELETE /schemas/{handler}/settings` forgets a handler's own.

## Modes

| Mode | On enqueue |
|---|---|
| `Off` | Nothing is learned or checked |
| `Observe` | The payload is learned from; when a schema exists, its drift is recorded (and seen by `SchemaDrift` alert rules). The job is always enqueued |
| `Enforce` | As `Observe`, but a payload with a required field missing, a field of another type, or `null` where the schema does not allow it is refused with `422`. Enforce starts only once a schema exists (learned, pinned, edited or imported): before that, payloads are only observed |

A refused enqueue answers:

```json
{"message": "the payload does not match the schema of send_email (version 3): field to is missing; field count is string, the schema says integer",
 "problems": [
   {"kind": "Missing", "path": "to", "expected": ["string"], "message": "field to is missing"},
   {"kind": "TypeChanged", "path": "count", "expected": ["integer"], "got": "string",
    "message": "field count is string, the schema says integer"}]}
```

An unexpected field (one the schema does not know) is recorded as `Unexpected` drift but
never refused. Only the top of an unknown object is reported, and nothing below a field the
schema keeps as a whole object. A bulk enqueue (`POST /jobs/bulk`) is checked row by row
before any job is enqueued: one bad row refuses the request (`row 7: ...`). Flows and races
are checked like single jobs; recurring runs of a scheduled job are not (their payload was
checked when it was scheduled).

Replays ([replay.md](replay.md)) run in a sandbox and are neither checked nor learned from.
Promoting a replay runs the job for real with the replay's payload: that payload is checked
like an enqueue (`422` in mode `Enforce`), but not learned from or counted as drift, as for
any run again of an existing job.

## Versions, pin, edit, import, export

Every change of a schema is a new version with its source (`Learned`, `Pinned`, `Edited`,
`Imported`), time, note and what changed:

```
v3  2026-12-22 10:42  Learned
  + phone (string)
  ~ age: type integer to string
v2  2026-12-20 08:10  Learned
  ~ fax: deprecated
```

- **Pin** (`POST /schemas/{handler}/pin`, `schema pin`) freezes the schema: learning goes
  on, the page shows the candidates, but no new version is made by itself. With nothing
  learned yet, the candidates seen so far become version 1. **Unpin** lets it follow again.
- **Edit** (`PUT /schemas/{handler}`, `schema edit HANDLER FILE`) stores fields written by
  hand as a new, pinned version.
- **Import** (`POST /schemas/{handler}/import`, `schema import HANDLER FILE [--enforce]`)
  stores a JSON Schema document as a new, pinned version, so `Enforce` works from the
  first job. Supported: `type` (a name or a list; `"null"` makes the field nullable),
  `properties`, `required`, `items`, `deprecated`, and `anyOf`/`oneOf` of types. `$ref`,
  `allOf`, `not`, `if` and `patternProperties` are refused with the path, so a schema never
  means less than it says.
- **Export** (`GET /schemas/{handler}/export[?version=N]`, `schema export`) writes a version
  as JSON Schema, draft 2020-12, with `x-zs-handler` and `x-zs-version`. Its description says
  that values are read as JSON, as above.

The newest 100 versions of each handler are kept.

## Drift alerts

A `SchemaDrift` alert rule ([alerts.md](alerts.md)) fires when a field is missing, of another
type or null in at least `percent` % (20) of a handler's newest `lastJobs` (200) checked
payloads, with at least `minJobs` (10) of them. One incident per handler and field:

> Payload for send_email changed: field `to` missing in 37% of the last 200 jobs since 10:42 UTC

It is resolved when the share falls below the limit for `resolveAfterMinutes`: the deploy
was fixed, or the schema followed the new shape (a new version). Unexpected fields never
fire.

## Privacy

Schemas, their versions, the learner's numbers and the drift events hold paths, type names
and counts only, never a payload value. They are kept in the project's log next to jobs, so
with encryption at rest on ([encryption.md](encryption.md)) they are encrypted like
everything else. A value that is encrypted by the client (`enc1:...` or any other opaque
text) is a `string` to the learner. Keys longer than 64 characters are not tracked, and an
object with more than 50 keys is not followed, so a map keyed by emails or ids does not end
up in a schema. If a handler's payload has data in its keys anyway, set its mode to `Off`.

## Limits

Learning is cheap and bounded, per handler:

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_SCHEMA_MAX_PATHS` | `200` | Paths tracked per handler; more are counted as dropped (`droppedPaths`) |
| `ZSTRAWBERRIES_SCHEMA_MAX_DEPTH` | `4` | Levels followed into objects and arrays |
| `ZSTRAWBERRIES_SCHEMA_MAX_PER_SECOND` | `200` | Payloads learned from per handler and second; more are only checked, and counted as `sampledOut` (0: all) |
| `ZSTRAWBERRIES_SCHEMA_EVERY_SECONDS` | `5` | How often fields are promoted and new versions stored |

Memory per handler is a ring of `window` payloads (a number per path in each) plus the
newest 1000 drift checks and 50 drift events.

## In a cluster

A project's schemas are learned on its leader, next to its engine, where every enqueue of the
project ends up. The settings, pins and versions are written to the project's Raft log (the
`SchemaChanged` entry), so they survive a restart and a failover: the new leader enforces the
same schema at once.

The learner's numbers (presence, types, drift events, the checks the alert rules count) are
kept in the leader's memory only and are not snapshotted: a restart or a new leader learns
them again from new payloads. Until it has seen enough, nothing is promoted or deprecated
(deprecation counts payloads seen by this leader), and the drift a new leader reports
starts from zero: an open `SchemaDrift` incident resolves after its `resolveAfterMinutes`
unless the new leader sees the drift again.

Schema changes are new log entries (cluster protocol 10). While a cluster is being upgraded
and some node runs an older version, payloads are still learned and checked against the
stored schema, but no new version is stored, and pin, edit, import and settings answer 409.

## Who may do what

Reading schemas, their history and their export needs the viewer role in the project; pin,
unpin, edit, import and the settings (the mode can refuse enqueues) need operator. Every
change is in the audit log ([security.md](security.md)).
