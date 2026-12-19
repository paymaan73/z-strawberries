# Off-site backups and disaster recovery

z-strawberries can copy its data to an S3 bucket on a schedule and on demand: AWS S3, MinIO,
Cloudflare R2, Ceph, or any other store that speaks the S3 API with SigV4 signatures. Every
file is uploaded with its SHA-256 checksum, and a restore checks every one of them before it
writes a data directory. Off-site backups are off until a bucket is set.

This is not the JSON export of the dashboard's Backup page (`GET /backup`), which is a
download of the jobs for moving them between servers. Off-site backups copy the data
directory itself, are encrypted when [encryption at rest](encryption.md) is on, and are what
you restore after losing a disk, a node or a whole cluster.

## Setup

```bash
export ZSTRAWBERRIES_BACKUP_S3_BUCKET=acme-jobs-backups
export ZSTRAWBERRIES_BACKUP_S3_REGION=eu-central-1
export AWS_ACCESS_KEY_ID=...            # or ZSTRAWBERRIES_BACKUP_S3_ACCESS_KEY_ID
export AWS_SECRET_ACCESS_KEY=...        # or ZSTRAWBERRIES_BACKUP_S3_SECRET_ACCESS_KEY
server/target/universal/stage/bin/z-strawberries
# off-site backups to s3://acme-jobs-backups/z-strawberries at s3.eu-central-1.amazonaws.com
#   every 60 min, keeping 24
```

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_BACKUP_S3_BUCKET` | (none: off) | the bucket; setting it turns backups on |
| `ZSTRAWBERRIES_BACKUP_S3_ENDPOINT` | `https://s3.<region>.amazonaws.com` | another S3 service: `http://minio:9000`, `https://<account>.r2.cloudflarestorage.com` |
| `ZSTRAWBERRIES_BACKUP_S3_REGION` | `AWS_REGION`, else `us-east-1` | the region the requests are signed for (`auto` for R2) |
| `ZSTRAWBERRIES_BACKUP_S3_PREFIX` | `z-strawberries` | keys start with `<prefix>/<org>/<node>/` |
| `ZSTRAWBERRIES_BACKUP_S3_PATH_STYLE` | by endpoint | `true`: `host/bucket/key` (MinIO, R2); `false`: `bucket.host/key`. Default: false for `amazonaws.com`, true for anything else |
| `ZSTRAWBERRIES_BACKUP_S3_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | the credentials; never logged or shown |
| `ZSTRAWBERRIES_BACKUP_EVERY_MINUTES` | `60` | scheduled backups; `0` backs up only on demand |
| `ZSTRAWBERRIES_BACKUP_KEEP` | `24` | the newest complete backups kept per node (at least 1) |
| `ZSTRAWBERRIES_BACKUP_KEEP_DAYS` | `0` | also delete backups older than this many days (`0`: no age limit) |

Credentials must be static access keys (optionally with a session token). Instance profiles
and IRSA web identity tokens are not read yet: give the server a dedicated key with only the
rights below.

### AWS S3

A policy with just enough rights (list, read, write and delete under the prefix):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::acme-jobs-backups",
      "Condition": { "StringLike": { "s3:prefix": "z-strawberries/*" } } },
    { "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::acme-jobs-backups/z-strawberries/*" }
  ]
}
```

Turn on bucket versioning (or S3 Object Lock in governance mode) so a stolen key or a mistake
can not delete every copy, and a lifecycle rule that expires noncurrent versions after, say,
30 days. Use SSE-S3 or SSE-KMS default bucket encryption as well: it protects the bucket's
disks; [encryption at rest](encryption.md) also keeps the content from anyone who can read
the bucket.

### MinIO

```bash
export ZSTRAWBERRIES_BACKUP_S3_ENDPOINT=http://minio.storage:9000
export ZSTRAWBERRIES_BACKUP_S3_BUCKET=zs-backups
export ZSTRAWBERRIES_BACKUP_S3_REGION=us-east-1
```

Path style is used by itself for any endpoint that is not AWS. Create the bucket first
(`mc mb local/zs-backups`).

### Cloudflare R2

```bash
export ZSTRAWBERRIES_BACKUP_S3_ENDPOINT=https://<account id>.r2.cloudflarestorage.com
export ZSTRAWBERRIES_BACKUP_S3_REGION=auto
export ZSTRAWBERRIES_BACKUP_S3_BUCKET=zs-backups
```

Use an R2 API token with Object Read and Write on that bucket; its access key id and secret go
in the credential variables above.

## What a backup holds

```
s3://<bucket>/<prefix>/<org>/<node>/<id>/files/segment-000007.log
                                         files/snapshot-000005.jsonl
                                         files/projects.json
                                         files/projects/billing/segment-000002.log
                                         manifest.json        (written last)
```

`<node>` is `single` on a single server and the node id in a cluster. `<id>` is the UTC start
time and a random suffix, like `20261216T171500Z-3fa2`, so ids sort by time. The manifest
lists every file with its size and SHA-256, the server version, the org and node, the mode,
the key id if the files are encrypted, and a SHA-256 over the whole list. It is uploaded
after every file, so a backup without a manifest is incomplete (a crash or network error
during upload) and is never restored. Incomplete backups older than a day are deleted.

- **Single server.** The data directory as it is: closed segments and snapshots (hard-linked
  into `<data dir>/.backup-staging` while uploading, so they cost no space and a compaction
  meanwhile does no harm), and the segment being written, copied up to its last full line.
  A server runs while it is backed up; jobs keep running. Encrypted lines stay encrypted.
- **Cluster node.** Each project's replicated state as one snapshot per project, written from
  memory (Raft files are not a data directory and can not be copied safely while they
  change). Only the node that leads the project list backs up on the schedule, so there is
  one backup per period; any node can back up on demand. A cluster backup restores as a
  single-server data directory: see disaster recovery below.

Backups are logical copies of the jobs, not of Raft terms, the cluster membership, or a
node's drain state.

A cluster backup also leaves out access control: named API keys, users and their grants, and
the audit log live in the meta group and are not in it. Keep them safe separately: export the
audit log (`z-strawberries audit export`) on a schedule, and after a restore create the keys
again or keep using the keys from `ZSTRAWBERRIES_API_KEYS`. A single server's backup does
include them, because they are files in `<data dir>/security`.

## Backing up now

- **Dashboard:** Backup page, **Off-site backups (S3)**, **Back up now**. It also shows the
  target, schedule, retention, whether backups are encrypted, the last success or error and
  the backups in the bucket.
- **Command line:** `z-strawberries backups now`.
- **API:** `POST /backups` answers the new backup when the upload is done; `409` when backups
  are not configured or one is running, `502` when the bucket could not be written.
  `GET /backups` gives the settings (never the credentials), the last result and this node's
  backups, newest first.

```bash
z-strawberries backups              # settings, last result, backups in the bucket
z-strawberries backups now
# backup 20261216T171500Z-3fa2 uploaded: 7 files, 18640 KB
```

After a backup, retention deletes the oldest complete backups beyond `KEEP`, and those older
than `KEEP_DAYS`, but never the newest complete one.

## Checking a backup

```bash
z-strawberries backups verify latest                 # or an id, --node n2 in a cluster
# backup 20261216T171500Z-3fa2 is intact: 7 files, 18640 KB, every SHA-256 checked
#   project billing: 312 jobs
#   project default: 892 jobs
```

`verify` runs on your computer (or a CI job), with the same S3 and encryption variables as
the server. It downloads the backup into a temporary directory, checks the size and SHA-256
of every file and the manifest's list checksum, then replays every project's log like a
starting server would (decrypting with your keys), and deletes the download. Exit code 0
means a restore would work. Run it regularly, for example nightly from CI against
`latest`: a backup you have never restored is a hope, not a backup.

## Restoring

```bash
z-strawberries backups restore latest --to /srv/zs/data-restored
# backup 20261216T171500Z-3fa2 (node single) restored into /srv/zs/data-restored: 7 files,
# 18640 KB, every SHA-256 checked
#   project billing: 312 jobs
#   project default: 892 jobs
# Start a server with ZSTRAWBERRIES_DATA_DIR=/srv/zs/data-restored (and the same encryption keys).
```

`restore` does what `verify` does, then moves the checked files to `--to` in one step. The
target must not exist or be empty; nothing is ever overwritten. A damaged file (wrong size or
checksum), a missing manifest, or a log that can not be read (a missing or wrong encryption
key) stops it with a message, and nothing is written to the target. `--no-check` skips the
replay (not the checksums), for example to restore encrypted files on a machine without the
keys.

`latest` picks the newest complete backup of the org; with several nodes in the bucket, name
one with `--node`. `--org` picks another org than `ZSTRAWBERRIES_ORG`.

## Disaster recovery

Write down, before you need them: where the bucket is, who has credentials to read it, and
where the encryption keys are kept. Without the keys an encrypted backup can not be read by
anyone, you included. Keep a copy of every key ever used (not only the active one) in a
second place: a password manager, a KMS, a sealed envelope.

The recovery point is at most `EVERY_MINUTES` (plus the upload time): jobs enqueued after the
last backup are lost when the disk and the data directory are both gone. Lower it, or keep
using volume snapshots and replicas (a cluster) for the short term; off-site backups are the
last line, for when the site is gone.

### A single server lost its disk

1. On the new machine, set the same S3 and encryption variables as the server had.
2. `z-strawberries backups restore latest --to /data` (an empty volume).
3. Start the server with `ZSTRAWBERRIES_DATA_DIR=/data`. Check the Overview and `GET /readyz`.

Jobs that were running when the backup was taken run again from their last saved step
(delivery is at least once).

### A cluster lost one node

Do not restore a backup. Give the node an empty volume and start it with the same id: it
catches up from the others through Raft (see [cluster.md](cluster.md)). Off-site backups are
for losing the majority or the whole cluster.

### A cluster lost its majority, or everything

The Raft state can not be rebuilt from a backup; the jobs can.

1. Restore the newest backup into an empty directory:
   `z-strawberries backups restore latest --to ./restored` (with `--node` if several nodes
   backed up, pick the newest).
2. Start one single server from it (`ZSTRAWBERRIES_DATA_DIR=./restored`, no
   `ZSTRAWBERRIES_CLUSTER`). It serves every project at once, so traffic can come back while
   you rebuild the cluster.
3. To go back to a cluster, start a new cluster with empty volumes, download a JSON export of
   each project from the single server (Backup page, or `GET /backup`) and restore it into the
   cluster (Backup page, or `POST /restore`), then move clients over. This is the same path as
   moving from a single server to a cluster; see [cluster.md](cluster.md).

### Practise

Restore into a scratch directory now and then, start a server on another port from it, and
check a few jobs. The automated `verify` above catches damaged backups and wrong keys; a
practice run also checks your notes, credentials and access.

## Monitoring

`/metrics` (and OTLP, see [tracing.md](tracing.md)) has:

- `zstrawberries_backup_last_success_timestamp_seconds`: when the last backup on this node
  finished (0 before the first)
- `zstrawberries_backup_last_bytes`: its size
- `zstrawberries_backup_failures_total`: failed backups

```yaml
- alert: ZStrawberriesBackupStale
  # Twice the period without a success (here: 60 min). In a cluster, take the max over nodes.
  expr: time() - max(zstrawberries_backup_last_success_timestamp_seconds) > 2 * 3600
  for: 15m
```

A failed backup logs a warning with the reason (never the credentials) and shows on the
dashboard; the next one is tried at the next period. S3 requests are retried three times on
network errors and 5xx answers.
