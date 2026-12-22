# Encryption at rest

With encryption at rest on, z-strawberries encrypts what it writes to disk about jobs (their
payloads, results, saved steps, errors and timelines) with AES-256-GCM. A stolen disk, volume
snapshot, copied data directory or off-site backup then holds no readable job data without
the keys. It is off by default.

## Turning it on

```bash
KEY="$(openssl rand -base64 32)"                     # 32 random bytes; keep a copy safe
export ZSTRAWBERRIES_ENCRYPTION=on
export ZSTRAWBERRIES_ENCRYPTION_KEYS="2026a:$KEY"     # id:base64
server/target/universal/stage/bin/z-strawberries
# encryption at rest: on, new lines use key 2026a
```

It works on an existing data directory: lines written from then on are encrypted, older
lines stay readable as they are, and the next compaction rewrites the snapshot encrypted.
Nothing has to be migrated.

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_ENCRYPTION` | `off` | `on` encrypts new lines; `off` writes plain lines but still reads encrypted ones (when keys are given) |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS` | (none) | `id:base64,id:base64`; the first is the active key unless `_KEY_ID` says otherwise |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE` | (none) | a file with one `id:base64` per line (`#` starts a comment), e.g. a mounted Kubernetes secret |
| `ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND` | (none) | a command run once at start (with `sh -c`) that prints `id:base64` lines: the hook for a KMS or Vault |
| `ZSTRAWBERRIES_ENCRYPTION_KEY_ID` | the first key | the active key: new lines are encrypted with it |

Keys from the three sources are combined. A key id is 1 to 64 letters, digits, `.`, `_` or
`-`; a key is exactly 32 bytes (AES-256) in base64. A wrong entry stops the server at start
with a message that names the entry by its id or position, never its key. Keys are never
logged, shown in the API, or sent anywhere; the command's output and error output are not
logged either.

Prefer the file or the command over `ZSTRAWBERRIES_ENCRYPTION_KEYS`: environment variables
show up in `ps e`, `docker inspect` and crash reports more easily than a mounted file.

### From a KMS or Vault

The command can unwrap a data key with your KMS, so the key on disk is useless on its own:

```bash
# Once: make a data key, keep only its encrypted form.
aws kms generate-data-key --key-id alias/z-strawberries --key-spec AES_256 \
  --query CiphertextBlob --output text | base64 -d > /etc/zs/2026a.key.enc

# At every start: unwrap it.
export ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND='echo "2026a:$(aws kms decrypt \
  --ciphertext-blob fileb:///etc/zs/2026a.key.enc --query Plaintext --output text)"'
```

With Vault: `vault kv get -field=keys secret/z-strawberries` printing the `id:base64` lines.
For a provider of your own in Scala, implement `zstrawberries.store.KeyProvider`
(`activeKeyId`, `key(id)`, `keyIds`) and pass it to `LineCipher`.

## Rotating keys

Every encrypted line names the key it was encrypted with, so keys can change without
rewriting anything:

1. Make a new key and add it **in front** of the old one (or set
   `ZSTRAWBERRIES_ENCRYPTION_KEY_ID` to it): `2026b:NEW,2026a:OLD`.
2. Restart (in a cluster: every node, one at a time; see below). New lines use `2026b`;
   lines with `2026a` stay readable.
3. Keep `2026a` as long as anything written with it may still be read: the data directory
   (until compactions have rewritten every old segment and snapshot, and in a cluster until
   Raft has taken new snapshots) **and every off-site backup made before the rotation**
   (until retention has deleted them). When in doubt, keep old keys: they cost nothing.

Rotate a key at least yearly, when someone who had it leaves, and long before it has
encrypted about four billion lines (random 96-bit nonces stay safe well below 2^32 messages
per key).

Turning encryption off (`ZSTRAWBERRIES_ENCRYPTION=off`) with the keys still given writes new
lines plain and reads old ones. Removing the keys while encrypted lines remain makes the
server refuse to start, naming the missing key id.

## What happens when a key is wrong or missing

- **Missing key id.** A line encrypted with a key that is not configured stops the start:
  `segment-000007.log: a line is encrypted with key '2026a', which is not configured (...)`.
  Add the key and start again.
- **Wrong key** (same id, other bytes), or a damaged file: the line does not decrypt (GCM
  checks every byte) and the start stops, naming the file and the key id. Nothing is skipped
  silently.
- **A half-written last line** (a crash during a write) is skipped, as with plain lines, but
  only when it is the last line of a segment and at least one other line decrypted with the
  same keys; otherwise a wrong key could pass for a crash.
- In a cluster, a node missing a key logs an error for every change it can not read and
  counts it in `zstrawberries_raft_unreadable_entries_total`; alert on it above 0.

## What is encrypted and what is not

Encrypted (with the active key, when on):

- Every line of the log segments and snapshots of every project: payloads, results, saved
  steps, errors, timeline events, side-effect records, topics, schedules, script workers'
  code, the AI business context, and alert rules, channels (with their webhook URLs, bot
  tokens and SMTP passwords) and incidents, error groups with their backtraces, and the
  webhook signing secrets. A line is encrypted as a whole, so ids, queue
  and handler names in the log are hidden too.
- In a cluster: every change written to the Raft log of a project, and every Raft snapshot.
- Access control ([security.md](security.md)): on a single server every line of
  `<data dir>/security/changes.log` (API key hashes, SSO users, settings, the audit log), its
  snapshot `state.json` and the session key `session.key` when the server made one. In a
  cluster, the access control changes in the meta group's Raft log and the access control
  part of its snapshots (once every node runs protocol 7). A missing key stops the start,
  as for the job log; existing plain files stay readable and are rewritten encrypted at the
  next compaction.
- Off-site backups ([backups.md](backups.md)), because they are copies of the above. A
  cluster backup is written from memory and encrypted with the same key.

Not encrypted:

- **Memory.** Jobs are held decrypted in memory. Swap, core dumps and heap dumps can contain
  them: turn off core dumps and use encrypted swap where it matters.
- **What the server sends.** API answers, the live event stream, the dashboard, MCP and
  assistant answers show decrypted data to anyone with an API key. Use TLS in front of the
  server and API keys.
- **The JSON export** of the Backup page (`GET /backup`): it is plain JSON for moving jobs.
- **Metadata outside the job log:** `projects.json` (project names), the cluster's meta group
  apart from access control (project list, node versions, drains), Raft's own files (terms, votes, membership), and the
  manifests and file names of off-site backups (file sizes, checksums, node and org names).
- **Logs and telemetry:** stdout logs (job ids, handler names, and whatever handlers log),
  Prometheus labels (project and queue names), and OpenTelemetry spans (ids, names, and
  error messages of failed attempts).
- **Data outside z-strawberries:** the services your handlers call,
  temporary files of script workers, and anything handlers write elsewhere.
- **In transit.** The HTTP port speaks plain HTTP and the Raft port is not encrypted: keep
  both on a private network and terminate TLS in front of the server.

## What it protects against, and what not

It protects data that leaves the running server: a lost or reused disk, a volume snapshot, a
copied data directory, an off-site backup in a bucket someone else can read. It does not
protect against anyone who can use the server (API keys), read its memory, or read its
environment and key files: they can read the jobs anyway. Store keys apart from the data: a
key file on the same volume as the data directory protects nothing.

## Cluster

- Every node must have the same keys (and should have the same active key). Give them from one
  secret.
- Encrypted Raft changes need cluster protocol 7. During a rolling upgrade from an older
  version, nodes keep writing plain changes until every node runs a version that reads
  encrypted ones; then new changes are encrypted. Reads always handle both.
- Turning encryption on in a running cluster: set the variables and restart one node at a
  time. A node with keys and `ZSTRAWBERRIES_ENCRYPTION=off` can read encrypted changes but
  does not write them, so set the keys on every node first and turn `on` after, if you want
  to avoid a window where one node writes changes another can not read.

## Performance

AES-GCM runs in hardware on current x86 and ARM CPUs: encrypting a line costs microseconds,
small next to the fsync each batch waits for. Encrypted lines are about a third longer
(base64), so segments, snapshots and backups grow by about that much.

## Format

An encrypted line is `enc1:<key id>:<base64 of 12-byte nonce, ciphertext, 16-byte tag>`. The
additional authenticated data is `z-strawberries/at-rest/1/<key id>`, so a line can not be
moved to another key id. Plain lines start with `{` or `[`, which is how the two kinds tell
apart in the same file.
