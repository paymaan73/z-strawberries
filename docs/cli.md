# Command line

The server binary is also the command line tool. Without arguments (or with `serve`) it
starts the server; with a command it calls the HTTP API.

```bash
z-strawberries jobs --status Running        # newest jobs, filtered
z-strawberries jobs --search ana@example.com --offset 50   # search all jobs; next page
z-strawberries job 1cf0d6ef                 # one job: side effects, timeline, children
z-strawberries watch 1cf0d6ef               # live timeline (Ctrl+C to stop); no id = all jobs
z-strawberries enqueue reports slow_report --cron "0 9 * * 1" --tz Asia/Tehran
z-strawberries reschedule 3f2a --at "2026-12-31 18:00" --tz Europe/Berlin
z-strawberries run-now 3f2a                 # a recurring job keeps its schedule
z-strawberries stop 1cf0d6ef                # interrupt and revert; shows what was undone
                                            # (a stopped job run again does its steps again)
z-strawberries interrupt 1cf0d6ef           # interrupt and keep its side effects
z-strawberries kill 1cf0d6ef                # end a job that does not respond: Failed, not
                                            # run again (its call may still finish)
z-strawberries enqueue reports send_report user=7 --priority high --unique-fields user
                                            # one report per user until it ended (409 names
                                            # the job that holds the key)
z-strawberries enqueue imports import_users --unique nightly --on-conflict existing \
  --max-runtime 3600 --stuck-after 300      # the running import if there is one; limits
z-strawberries jobs --priority 9            # only critical jobs
z-strawberries delete 1cf0d6ef              # refused while the job runs (exit code 1)
z-strawberries retry 1cf0d6ef               # run an ended job again
z-strawberries retry --queue emails --code smtp_down --yes   # many at once (without --yes: count)
z-strawberries replay 1cf0d6ef              # run an ended job again in a sandbox: calls are
                                            # answered from its recording; shows each call
                                            # next to the recorded one (docs/replay.md)
z-strawberries replay 1cf0d6ef --payload fixed.json [--handler H] [--fresh] [--allow-live]
                                            # with an edited payload (a JSON object), another
                                            # handler, without saved steps, or live calls
z-strawberries replay promote 1cf0d6ef 9b1c2d3e-...   # run it for real with that payload
z-strawberries replays 1cf0d6ef             # the replays kept (an hour); replay show ID R
z-strawberries calls 1cf0d6ef               # the calls the job recorded, with their answers
z-strawberries batches                      # imports and bulk enqueues with their progress
z-strawberries tail events.jsonl --queue emails --handler send_welcome
                                            # follow a growing file: one job per new line,
                                            # each line once, also across restarts
                                            # (docs/stream-imports.md)
z-strawberries top [--by cpu|memory|allocated] [--running] [--queue Q] [--limit N]
                                            # most CPU; peak memory (scripts); allocated (Scala)
z-strawberries queues                       # lanes, running, waiting, counts, scaling hints
z-strawberries queue pause emails           # start no job of this queue (running ones end,
                                            # new ones wait); kept across restarts
z-strawberries queue resume emails          # its jobs start again
z-strawberries queue update emails --project shop --partitions 8 --stuck-after 120
                                            # applies at once, no restart; running jobs go on
z-strawberries busy [--project P]           # every running job of every project and node:
                                            # where, since when, attempt, what it does now
z-strawberries system                       # uptime, workers, CPU, memory, threads, disk
z-strawberries quiet --wait                 # before a restart: start no new job and return
                                            # when none runs (exit 1 after --timeout, 300 s)
z-strawberries quiet status                 # quiet or working, how many jobs run, paused queues
z-strawberries resume                       # end quiet mode: jobs start again
z-strawberries cluster                      # this node's role, readiness, versions
z-strawberries node drain n1 --wait         # cluster: hand n1's projects to other nodes,
                                            # return when it leads nothing (--timeout, 300 s)
z-strawberries node undrain n1              # cluster: n1 may lead projects again
z-strawberries node n1                      # cluster: is n1 draining, what it leads
z-strawberries backups                      # off-site backups to S3: settings, last result,
                                            # this node's backups (docs/backups.md)
z-strawberries backups now                  # back up to S3 now
z-strawberries backups verify latest        # download, check every SHA-256, replay the log
z-strawberries backups restore latest --to ./restored   # rebuild a data directory
z-strawberries ask "Why did payments fail in the last hour?"   # the built-in assistant
                                            # (needs ANTHROPIC_API_KEY on the server; docs/ai.md)
z-strawberries alerts                       # open incidents, alert rules, channels (docs/alerts.md)
z-strawberries alerts channel save ops.json # add or change a channel from a JSON file
z-strawberries alerts rule save rule.json   # add a rule (or change it: the file has its "id")
z-strawberries alerts test ops-slack        # send a test message to a channel
z-strawberries alerts ack 9b1c2d3e-...      # acknowledge an incident: no more messages
z-strawberries circuits                     # every host's circuit breaker (docs/circuit-breaker.md)
z-strawberries circuit api.stripe.com       # one host: state, window, held jobs, settings
z-strawberries circuit open api.stripe.com  # force open: its jobs are held until close or reset
z-strawberries circuit reset api.stripe.com # back to automatic, closed
z-strawberries circuit settings cb.json --host api.stripe.com   # one host's own settings
z-strawberries queue update payments --hosts api.stripe.com     # its jobs call this host
z-strawberries errors                       # open error groups (docs/errors.md)
z-strawberries error 3f9c2a7d1e0b4c55       # one group: counts, message, backtrace, jobs
z-strawberries error resolve 3f9c2a7d1e0b4c55   # also ignore, reopen; retry runs its failed jobs
z-strawberries webhook-secrets              # webhook signing secrets, last 4 characters (docs/rails.md)
z-strawberries webhook-secret add           # a random one, shown once; two at most (rotation)
z-strawberries webhook-secret remove ID     # remove the old one after a rotation
z-strawberries queue update mailers --project shop --external true
                                            # pull workers lease its jobs (docs/workers.md)
z-strawberries workers --project shop       # pull workers: queues, last seen, jobs held
z-strawberries key create rails-workers --grants worker:shop   # a key for pull workers only
z-strawberries schema                       # every handler's payload schema (docs/schemas.md)
z-strawberries schema show send_email       # fields: stage, presence, types; drift seen
z-strawberries schema history send_email    # versions, newest first, with what changed
z-strawberries schema pin send_email --note "after release 4.2"   # freeze it
z-strawberries schema mode send_email enforce   # refuse (422) payloads that break it
z-strawberries schema export send_email > send_email.schema.json  # JSON Schema 2020-12
z-strawberries schema import send_email send_email.schema.json --enforce
                                            # enforce a schema from the first job
z-strawberries topic create order_paid --description "An order was paid"
z-strawberries subscribe order_paid receipt emails send_email template=receipt
z-strawberries publish order_paid order=1001 email=a@b.c
z-strawberries scheduled
z-strawberries whoami                       # who this key is, its roles
z-strawberries key create ci --grants operator:shop,viewer --expires-days 90
                                            # a named key; the token is shown once
z-strawberries keys                         # named keys (never their tokens)
z-strawberries key rotate 1a2b3c4d5e6f --grace 3600   # new token; the old one works 1 h more
z-strawberries key revoke 1a2b3c4d5e6f --yes
z-strawberries user grant ana@example.com --grants operator:shop   # SSO users (also: users,
                                            # user disable, enable, revoke-sessions, remove)
z-strawberries audit --actor ana@example.com --action jobs. --since 2026-12-01
z-strawberries audit export --out audit.jsonl
z-strawberries audit verify [--file audit.jsonl]      # check the hash chain
z-strawberries access settings --audit-reads off --retention-days 90
z-strawberries help                         # every command and option
```

```
$ z-strawberries watch
watching all jobs (Ctrl+C to stop)
14:06:23.740  35f94a98  Enqueued           queue emails, key 7
14:06:23.741  35f94a98  Started            send_email in emails
14:06:23.746  35f94a98  SideEffectStarted  #1 http SMTP send to a@b.c
14:06:23.859  35f94a98  SideEffectFinished #1 http SMTP send to a@b.c: ok in 113 ms
14:06:23.860  35f94a98  Succeeded          after 1 attempt
```

- A job id can be shortened to its first characters, as `jobs` shows them.
- `--json` prints the server's raw answer for scripts. Exit codes are 0 (ok), 1 (the server
  refused, e.g. 404 or 409) and 2 (bad command line). A command with missing or extra
  arguments prints its own usage, not the whole help. A filter with a typo (`--status
  Runing`, `--queue emials`) is an error, not an empty list.
- `publish` to a topic without subscribers says so: no job was created.
- The server is `ZSTRAWBERRIES_URL` (default `http://localhost:8080`, or `--url`), the key
  `ZSTRAWBERRIES_API_KEY`. On the server itself the tool picks up the server's own API key,
  so `docker exec zs z-strawberries jobs` works as is.
- `--project NAME` (or `ZSTRAWBERRIES_PROJECT`) picks the project.
- `alerts` has `incidents [--all] [--limit N]`, `rules`, `rule save FILE`, `rule delete ID`,
  `channels`, `channel save FILE`, `channel delete NAME`, `test NAME` and `ack ID`. The
  files hold the JSON the API takes (see [alerts.md](alerts.md)); secrets come back masked,
  and a masked value saved again keeps the stored secret. `alerts test` exits with 1 when
  the receiver refused the message.
- `circuits` lists every host's circuit; `circuit HOST` shows one; `circuit open HOST`,
  `circuit close HOST` and `circuit reset HOST` force or reset it; `circuit settings FILE`
  saves the project's default settings, with `--host HOST` one host's, and
  `circuit settings --host HOST --remove` drops a host's own settings (see
  [circuit-breaker.md](circuit-breaker.md)).
- `schema` has `show`, `history`, `pin [--note TEXT]`, `unpin`, `mode HANDLER
  off|observe|enforce` (`*` for the whole project), `export [--version N]` (prints the JSON
  Schema), `import FILE [--enforce]` and `edit FILE` (`{"fields":[...]}`, as
  `PUT /schemas/{handler}` takes). Import and edit read a file, so the dashboard's console
  does not offer them.
- A named key (`zsk_...`) works like the server's key, within its role; a command it may
  not run exits with 1 and says which role it needs. Keys, users, audit and access
  settings need an admin; see [security.md](security.md).
- `backups verify` and `backups restore` do not call the server: they run where you start
  them, read the bucket with the `ZSTRAWBERRIES_BACKUP_S3_*` (or `AWS_*`) variables and
  decrypt with the `ZSTRAWBERRIES_ENCRYPTION_*` keys, like the server. `--node N` picks a
  node's backups in a cluster, `--org O` another org, `--no-check` skips the replay (the
  checksums are always checked). Restore needs an absent or empty `--to` directory. They are
  not offered in the dashboard's console.
- `replay ID` exits with 0 when the replay ran, also when the replayed job failed: read
  `result` (or `status` with `--json`). `--payload FILE` reads a JSON object on this
  computer (values that are not text are kept as their JSON), so the dashboard's console
  does not offer it; use the Replay section of the job page there. See
  [replay.md](replay.md).
- `z-strawberries help` prints the full reference, including projects, script workers,
  import, migrate, backup and topics.
