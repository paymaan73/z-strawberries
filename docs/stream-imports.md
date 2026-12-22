# Stream imports

The Import page and `z-strawberries import` turn a file into one job per row. That works up
to about 100,000 rows. For larger files (millions of rows, gigabytes) one job reads the
whole file instead: the built-in `stream_import` handler reads a CSV or JSON Lines file
chunk by chunk and POSTs each chunk of rows to your app. The file is never held in memory,
the job goes on where it stopped after a failure or a crash, a Stop undoes what was sent,
and rows your app refuses are kept and can be downloaded.

For a file that another program keeps writing to (a log, an export that grows), see
[The tail command](#the-tail-command) at the end.

## Starting an import

1. Upload the file, or put it where the server can read it over HTTP(S):

   ```bash
   curl -X POST --data-binary @users.csv "http://localhost:8080/files?name=users.csv"
   # {"id":"0b8f3c52-...","name":"users.csv","bytes":48213377,"sha256":"9f86d0..."}
   ```

2. Enqueue one `stream_import` job:

   ```bash
   z-strawberries enqueue imports stream_import source=upload:0b8f3c52-... \
     url=https://app.example.com/imports/users \
     undo_url=https://app.example.com/imports/users/undo chunk_rows=1000
   ```

In the dashboard: Import, "One job reads the whole file (large files)", drop the file (the
bytes uploaded are shown), fill in the app URL, the undo URL, the queue and the rows per
chunk, and Start the import. The job's page opens; it shows rows done, chunks, rejected
rows and how much of the file was read.

## Payload

All values are strings, like every payload.

| Field | | Meaning |
|---|---|---|
| `source` | required | `upload:<id>` (a file sent with `POST /files`) or an `http://` or `https://` URL, read with one streaming GET. A presigned S3, R2 or MinIO URL works. |
| `url` | required | The app endpoint every chunk is POSTed to. |
| `undo_url` | | On Stop, every chunk sent is POSTed here, newest first, with the same body. |
| `format` | `csv` | `csv` or `jsonl` (one JSON object per line). |
| `header` | `true` | CSV: the first line names the columns. `false`: columns are `c1`, `c2`, ... |
| `delimiter` | `,` | CSV: `,`, `;`, `\|` or a tab (`\t`). |
| `chunk_rows` | `500` | Rows per chunk, 1 to 10000. |
| `rows_per_second` | | At most this many rows a second (a throttle inside the job). |
| `service` | | As for `webhook`: the circuit the calls count for. |

CSV is read as in RFC 4180: a field in double quotes may hold the delimiter, line breaks
and `""` for a quote. A byte order mark is skipped and blank lines are passed over. JSON
Lines values keep their JSON type (numbers, arrays, objects).

A payload that can not be used (no `url`, `chunk_rows` out of range) fails the job at once
with the error code `bad_payload`.

## Your app's side

Every chunk is one HTTP POST, signed exactly like a `webhook` call ([rails.md](rails.md),
"Webhook v2"): `X-ZS-Job-Id`, `X-ZS-Attempt`, `X-ZS-Project`, `X-ZS-Timestamp` and, when
the project has a signing secret, `X-ZS-Signature`. The JSON body:

```json
{
  "job_id": "1cf0d6ef-...", "attempt": 1, "queue": "imports",
  "chunk": 3, "first_row": 1001, "chunk_key": "1cf0d6ef-...:chunk:3",
  "columns": ["id", "email", "name"],
  "rows": [{"id": "1001", "email": "a@example.com", "name": "Ana"}, ...],
  "row_numbers": [1001, 1002, ...],
  "format": "csv", "chunk_rows": "500"
}
```

`chunk` counts from 1. Row numbers count data rows from 1 (a CSV header is not a row);
`row_numbers` gives each row's number, which is `first_row` plus its index unless a row in
between could not be read. Every payload field other than `url`, `undo_url` and `source` is
sent too, so values of your own (a list id, an account) reach every chunk.

Answer:

- **2xx**: the chunk is done. A JSON body may list rows you refuse:
  `{"rejected": [{"row": 1004, "error": "email is not valid"}]}`. Those rows are rejected,
  not failed: they are counted and kept (see [Rejected rows](#rejected-rows)), and the
  import goes on.
- **Anything else** fails the attempt exactly like a webhook's failure answer: a JSON body
  with `error_class`, `error`, `backtrace`, `retry` and `service` says more, `retry: false`
  gives up at once, and the circuits count it. The retry starts again at this chunk.

A Rails controller that receives chunks, with the gem's signature check, is in
[clients/rails/README.md](../clients/rails/README.md#stream-imports). The same in Express:

```js
const crypto = require("crypto");
app.post("/imports/users", express.text({ type: "*/*", limit: "50mb" }), async (req, res) => {
  const ts = req.get("X-ZS-Timestamp");
  const want = crypto.createHmac("sha256", process.env.ZSTRAWBERRIES_WEBHOOK_SECRET)
    .update(`${ts}.${req.body}`).digest("hex");
  const sent = (req.get("X-ZS-Signature") || "").split(",").map(s => s.trim().slice(3));
  if (!sent.includes(want) || Math.abs(Date.now() / 1000 - Number(ts)) > 300)
    return res.status(401).json({ error_class: "SignatureError", error: "bad signature" });

  const chunk = JSON.parse(req.body);
  if (await db.chunkDone(chunk.chunk_key)) return res.json({});   // sent again: already in
  const rejected = [];
  await db.transaction(async tx => {
    for (const [i, row] of chunk.rows.entries()) {
      if (!row.email.includes("@")) rejected.push({ row: chunk.row_numbers[i], error: "no email" });
      else await tx.insertUser(row);
    }
    await tx.markChunkDone(chunk.chunk_key);
  });
  res.json({ rejected });
});
```

## Resume and idempotency

After every chunk the job saves its progress as checkpoints: `rows_done` (data rows done:
sent, or rejected because they could not be read), `chunks_done`, `rows_rejected`,
`bytes_read` and, when the size is known, `bytes_total`. A retry, or a run after a crash or
a restart, reads the source again from its start, passes over the rows already done and
goes on with the next chunk. No Range request is needed, so any URL works.

There is one gap: when the server stops after your app answered a chunk but before the
progress was saved, that chunk is sent again. `chunk_key` (`<job id>:chunk:<n>`) is the
same both times, so keep it with what the chunk imported (a table of done chunk keys, a
unique column) and answer a chunk you already have with 2xx. Chunk numbers depend on
`chunk_rows`, so do not change it for a job that is running again.

Progress: when the size is known (an upload, or a URL that sends Content-Length) the job's
progress is the part of the file read; otherwise the timeline says how many rows are done,
at most every 10 seconds. At the end the timeline says
`imported N rows in C chunks, R rejected`.

## Stop and undo_url

Each chunk is a side effect of the job with its undo. Stopping the job POSTs every chunk
this run sent to `undo_url`, newest first, with the same body (and a fresh signature), and
forgets the progress this run saved, so running the job again sends those chunks again.
Interrupt instead keeps what was sent. Without `undo_url` a Stop only ends the job.

Chunks sent by an earlier run (before a server restart) are not undone by a Stop: the undo
list lives in the running job, as for every handler.

## Rejected rows

A row is rejected, not failed, when your app lists it under `rejected`, or when it can not
be read: a CSV row with a different number of fields than the header, a quoted field that
is not closed before the end of the file, a JSON Lines line that is not a JSON object.

All of them are counted in `rows_rejected`. The first 1000 (or fewer, once they hold about
256 KB of text) are kept in the checkpoint
`rejects` with their row number, the error (at most 300 characters) and the row as it was
in the file (at most 2000 characters). Checkpoints are part of the job, so in a cluster they
are on every node. Download them as CSV:

```bash
curl -o rejects.csv http://localhost:8080/jobs/1cf0d6ef-.../rejects
# row,error,data
# 1004,email is not valid,"1004,not-an-email,Sam"
```

or with "Download rejected rows (CSV)" on the job page. `GET /jobs/{id}/rejects` answers
404 when the job rejected no row.

## Errors

| Code | When | Retried |
|---|---|---|
| `source_missing` | `upload:<id>` is not on this node (deleted, never uploaded, or uploaded to another node of a cluster) | no |
| `source_unreadable` | the URL answers 404 or another error, can not be reached, or the file breaks off while it is read | yes, by the queue's rules |
| `bad_payload` | a payload value is missing or wrong | no |
| the app's `error_class` | the app answered a chunk with a non-2xx status | yes, unless `retry: false` |

## Uploads

`POST /files?name=users.csv` takes the raw file as the request body (any content type) and
writes it to disk as it arrives, under `<data dir>/files/<id>` with a small JSON file next
to it (name, size, SHA-256, time, project). It answers
`{"id","name","bytes","sha256","createdAt"}` with 201. `GET /files` lists the project's files,
newest first; `DELETE /files/{id}` removes one. Sending, listing and deleting files needs the
role that may enqueue jobs (operator, or worker).

| Variable | Default | Meaning |
|---|---|---|
| `ZSTRAWBERRIES_UPLOAD_MAX_MB` | `2048` | The largest file; a larger one is refused with 413 while it is sent. |
| `ZSTRAWBERRIES_UPLOAD_KEEP_DAYS` | `7` | Files are deleted this many days after they were sent, checked every hour, whatever jobs still name them. |

Other requests still read their body whole, up to `ZSTRAWBERRIES_MAX_BODY_MB`.

**In a cluster** a file lives on the node that received it, and the job runs on the
project's leader, which may be another node. Give the job a URL as its source instead:
upload the file to object storage and pass a presigned URL. A job with `upload:<id>` on a
node without the file fails with `source_missing`, and its error says to use a URL.

## The tail command

`z-strawberries tail FILE` follows a file that another program appends to, like `tail -f`,
and enqueues one job per new line:

```bash
z-strawberries tail /var/log/app/signups.jsonl --queue emails --handler send_welcome
z-strawberries tail exports/orders.csv --queue orders --handler sync_order --format csv
```

- `--format jsonl` (the default unless the name ends in `.csv`): every line is a JSON
  object, its fields become the payload. `--format csv`: the first line of the file is the
  header and names the fields of every following line. In tail, a CSV field can not hold a
  line break.
- New lines are sent with `POST /jobs/bulk`, up to 500 at a time, at most a second after
  they were written. A line without its line break yet waits for it. Lines that can not be
  read are skipped with a message.
- After every batch the offset is saved in `FILE.zs-offset`, so the next run goes on from
  there. Every job gets the idempotency key `tail:<hash of the absolute path>:<generation>:<byte
  offset of the line>`, so a line is never enqueued twice: not after a crash between a batch
  and its saved offset, and not with `--from-start`, which reads the file from its start
  again.
- When the file shrinks or another file takes its name (log rotation), the new file is read
  from its start as a new generation. Lines written to the old file after the last read are
  not read.
- Ctrl-C saves the offset and stops. The command runs on your computer, not in the
  dashboard's console.
