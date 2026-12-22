# z_strawberries-rails

Runs a Rails app's background jobs on z-strawberries. ActiveJob jobs (and, if you choose,
plain Sidekiq workers) are enqueued on the z-strawberries server, which keeps them, orders,
schedules, retries and monitors them, and has them run by the app:

- **push mode** (default): the server POSTs each job to an endpoint of the app, signed with
  HMAC-SHA256, and the job runs in that request;
- **pull mode**: `z_strawberries-worker` processes lease jobs over HTTP and run them, like
  Sidekiq processes do, but without Redis.

A Sidekiq app moves by changing `config.active_job.queue_adapter` and adding settings. Job
classes, `perform_later`, `set(wait:)`, `retry_on`, `discard_on` and callbacks stay as they
are.

| | |
|---|---|
| Version | 0.1.0 |
| Ruby | 3.1 or newer |
| Rails | 7.0, 7.1, 7.2, 8.0, 8.1 (activejob and railties; tested on 7.0.10, 7.1, 7.2, 8.0, 8.1) |
| Server | z-strawberries 0.15.0 (webhook v2 signatures, failure bodies, pull workers) |
| Dependencies | activejob, railties; HTTP with Net::HTTP |

## Contents

- [Install](#install)
- [Configuration](#configuration)
- [Push mode and pull mode](#push-mode-and-pull-mode)
- [Retries and failures](#retries-and-failures)
- [Circuits per service](#circuits-per-service)
- [Sidekiq workers](#sidekiq-workers)
- [Recurring jobs](#recurring-jobs)
- [Stream imports](#stream-imports)
- [Rake tasks](#rake-tasks)
- [Migrating from Sidekiq, step by step](#migrating-from-sidekiq-step-by-step)
- [Security of the perform endpoint](#security-of-the-perform-endpoint)
- [Troubleshooting](#troubleshooting)
- [Development](#development)

## Install

```ruby
# Gemfile
gem "z_strawberries-rails", git: "https://github.com/paymaan73/z-strawberries", glob: "clients/rails/*.gemspec"
```

```ruby
# config/application.rb (or one environment file)
config.active_job.queue_adapter = :z_strawberries
```

```ruby
# config/initializers/z_strawberries.rb
ZStrawberries::Rails.configure do |c|
  c.pull_queues = %w[reports exports]       # leased by z_strawberries-worker; the rest is push
  c.permanent_exceptions = %w[ActiveJob::DeserializationError]
end
```

```bash
ZSTRAWBERRIES_URL=https://jobs.internal:8080
ZSTRAWBERRIES_API_KEY=...                   # a key with role operator (enqueue, reschedule, queues:sync)
ZSTRAWBERRIES_PROJECT=shop                  # the app's project on the server
ZSTRAWBERRIES_PERFORM_URL=https://app.example.com/z_strawberries/perform
ZSTRAWBERRIES_WEBHOOK_SECRET=whsec_...      # the project's webhook secret (push mode)
```

Then `bin/rails z_strawberries:queues:sync` and `bin/rails z_strawberries:check`.

## Configuration

Every setting can be given in the initializer; the ones with an environment variable take
it as their default.

| Setting | Environment | Default | Meaning |
|---|---|---|---|
| `url` | `ZSTRAWBERRIES_URL` | `http://localhost:8080` | The server |
| `api_key` | `ZSTRAWBERRIES_API_KEY` | none | Sent as `Authorization: Bearer` |
| `project` | `ZSTRAWBERRIES_PROJECT` | `default` | Sent as `X-Project` |
| `perform_url` | `ZSTRAWBERRIES_PERFORM_URL` | none | Public URL of the perform endpoint; needed for push queues |
| `webhook_secrets` | `ZSTRAWBERRIES_WEBHOOK_SECRET` | none | One secret, or several separated by commas during a rotation |
| `mount_path` | | `/z_strawberries` | Where the endpoint is mounted (`<mount_path>/perform`); `nil` to mount it yourself |
| `allow_unsigned_requests` | | true outside production | Without a secret, whether unsigned perform requests run |
| `signature_tolerance` | | `300` | Seconds a signed request stays valid |
| `default_mode` | `ZSTRAWBERRIES_MODE` | `:push` | `:push` or `:pull` for queues not in `pull_queues` |
| `pull_queues` | `ZSTRAWBERRIES_PULL_QUEUES` | none | Queues run by `z_strawberries-worker` |
| `permanent_exceptions` | | none | Error classes (or names) that fail a job without retrying |
| `priority_mapping` | | `:inverted` | ActiveJob priority to the server's 0..9, see below |
| `enqueue_after_transaction_commit` | | `true` | Rails 7.2: jobs enqueued in a transaction wait for the commit |
| `sidekiq_compat` | `ZSTRAWBERRIES_SIDEKIQ_COMPAT` | `false` | Route plain Sidekiq workers too |
| `concurrency` | `ZSTRAWBERRIES_CONCURRENCY` | `5` | Worker threads |
| `lease_seconds`, `wait_seconds`, `shutdown_timeout` | | `60`, `20`, `25` | Worker lease, long poll and stop timing |
| `worker_name` | | `host:pid` | Shown on the server's Workers page |
| `open_timeout`, `read_timeout` | | `5`, `15` | HTTP timeouts toward the server |
| `sidekiq_config_path` | | `config/sidekiq.yml` | Read by `queues:sync` and `schedules:sync` |
| `schedule_path` | | none | A schedule file for `schedules:sync` (else sidekiq.yml and config/schedule.yml) |
| `queue_defaults` | | `{}` | Settings of queues created by `queues:sync`, like `{ maxAttempts: 10 }` |
| `backtrace_limit` | | `50` | Backtrace lines sent with a failure |
| `logger` | | `Rails.logger` | |

**Priority.** ActiveJob backends run lower numbers first; z-strawberries runs higher numbers
first (0 to 9, default 5). `:inverted` maps ActiveJob priority `p` to `9 - p` (clamped to
0..9), so `queue_with_priority 0` is the most urgent. `:direct` sends `p` as it is,
`:ignore` sends nothing, and a callable (`->(p) { ... }`) decides. Jobs without a priority
get the server's default.

**What a job looks like on the server.** Payload values on the server are strings, so the
job travels as JSON text:

| Mode | Handler | Payload |
|---|---|---|
| push | `webhook` | `url`, `kind: activejob`, `job_class`, `job` (the JSON of `job.serialize`), `service` if declared |
| pull | `activejob` | the same without `url` |
| push, Sidekiq worker | `webhook` | `url`, `kind: sidekiq`, `job_class`, `args` (JSON), `jid`, `service` |
| pull, Sidekiq worker | `sidekiq` | the same without `url` |

The idempotency key is the ActiveJob `job_id` (`<job_id>:<executions>` for a job enqueued
again by `retry_on`), and `sidekiq:<jid>` for Sidekiq workers, so an enqueue repeated after
a timeout does not make a second job. `provider_job_id` is the server's job id. A queue's
`maxPayloadKb` (64 KB by default) applies to the payload, so keep arguments small (pass
records, which ActiveJob sends as GlobalIDs, not their attributes).

When the server refuses a job or can not be reached, the adapter raises
`ActiveJob::EnqueueError`. ActiveJob then makes `perform_later` return `false` and keeps the
error in `job.enqueue_error` (Rails 7.1+); check it where a lost job matters.

## Push mode and pull mode

| | Push | Pull |
|---|---|---|
| Who runs the job | the web processes, inside the server's POST | `z_strawberries-worker` processes |
| Needs | a URL the server can reach, a webhook secret | queues with `external: true` (`queues:sync` sets it) |
| Good for | short jobs (mail, webhooks, small updates) | long or heavy jobs, private networks |
| Timeout | the server's webhook timeout and your web server's request timeout | the queue's `timeoutSeconds`; heartbeats keep the lease |
| Scaling | with the web tier | add worker processes |

Push mode needs nothing new to run: the endpoint is part of the app. Jobs take a web
process (a Puma thread) while they run, so give the web tier the capacity and keep long jobs
on pull queues.

### The pull worker

```bash
bundle exec z_strawberries-worker --queues reports,exports --concurrency 5
bin/rails z_strawberries:work QUEUES=reports,exports CONCURRENCY=5   # the same as a rake task
```

| Option | Default | |
|---|---|---|
| `-q, --queues` | `pull_queues` | Queues to lease from |
| `-c, --concurrency` | `5` | Jobs at once (one thread each); give ActiveRecord a pool of at least this size |
| `-n, --name` | `host:pid` | Name shown by the server |
| `--lease-seconds` | `60` | Lease length; a heartbeat renews it every third of it |
| `--wait-seconds` | `20` | Long-poll wait (at most 30) |
| `-t, --shutdown-timeout` | `25` | Seconds running jobs get after TERM |
| `-e, --environment` | `RAILS_ENV` | |
| `-r, --require` | `config/environment.rb` | File that boots the app |

The worker leases with `POST /workers/lease` (a long poll that returns as soon as there is
work), runs each job with `ActiveJob::Base.execute` (Sidekiq workers with
`klass.new.perform(*args)` inside the Rails reloader), heartbeats every running job and
reports `complete` or `fail` with the same failure body as push mode.

- A heartbeat answered with `stop: true` (the job was stopped or interrupted on the server)
  interrupts the job with `ZStrawberries::Rails::JobStopped` and reports it failed with
  `retry: false`.
- A heartbeat answered with `409 lease_lost` interrupts the job with
  `ZStrawberries::Rails::LeaseLost` and reports nothing: the server has given the job to
  another attempt.
- **TERM or INT**: no new leases. Running jobs get `--shutdown-timeout` seconds to end;
  jobs still running then are released (`POST /jobs/{id}/release`: back in the queue, no
  attempt counted; a server older than 0.15 gets a failure with `retry: true` instead) and
  interrupted with `ZStrawberries::Rails::WorkerShutdown`. A
  long poll in flight is let finish, and jobs it brings are handed back unstarted. A
  second TERM or INT stops at once. Set your process manager's kill timeout above
  `shutdown-timeout + wait-seconds` (the defaults need 45 s; Heroku allows 30, so use
  `--wait-seconds 5 --shutdown-timeout 20` there).
- `ActiveJob::Base.queue_adapter.stopping?` is true during a shutdown, so Rails 8.1 job
  continuations stop at the next step and resume on the next attempt.

The interrupt errors inherit from `Interrupt`, not `StandardError`: a job's `rescue => e`
does not swallow them, but `ensure` blocks run.

## Retries and failures

A job that raises fails its attempt. In push mode the endpoint answers 500 with the
contract's failure body, in pull mode the worker sends the same to `/jobs/{id}/fail`:

```json
{"error_class": "Net::ReadTimeout", "error": "Net::ReadTimeout with #<TCPSocket:(closed)>",
 "backtrace": ["app/services/crm.rb:42:in `push'", "app/jobs/sync_job.rb:7:in `perform'", "..."],
 "service": "crm", "retry": true}
```

- `backtrace`: the app's frames first (relative to `Rails.root`), then the rest, at most 50
  lines. The server shows it on the job page and groups errors by job class, error class
  and message.
- `retry: false` makes the server fail the job now, without further attempts. It is sent
  for errors listed in `config.permanent_exceptions`, errors listed with the class macro
  `zs_permanent`, subclasses of `ZStrawberries::Rails::PermanentError`, Sidekiq workers
  with `sidekiq_options retry: false` (or `0`), and payloads that can never run.
- Otherwise the queue's retry policy on the server applies (`maxAttempts`,
  `backoffMillis`, retry rules by error code).

```ruby
class ChargeJob < ApplicationJob
  zs_permanent Billing::CardDeclined, "ActiveRecord::RecordNotFound"

  def perform(order)
    raise ZStrawberries::Rails::PermanentError, "order #{order.id} is cancelled" if order.cancelled?

    Billing.charge(order)
  end
end
```

### ActiveJob's retry_on and discard_on

`retry_on` and `discard_on` keep working: they run inside `ActiveJob::Base.execute`, before
the error reaches z-strawberries.

- `retry_on` catches the error and enqueues the job again through the adapter, with its
  `wait`, exactly as with Sidekiq. The attempt answers success, and the retry is a new
  z-strawberries job (idempotency key `<job_id>:<executions>`).
- When `retry_on` runs out of attempts it raises the error again (unless it has a block),
  and z-strawberries then applies the queue's retry policy on top. A job with
  `retry_on attempts: 5` on a queue with `maxAttempts: 3` can so run 5 + 2 times.
- `discard_on` and a `retry_on` block end the job; the attempt answers success.

Use one retry layer per error. Recommended:

1. Keep `retry_on` for errors that need app-specific waits, and add the error classes
   that should not be retried again after it gives up to `zs_permanent` (or to
   `config.permanent_exceptions`).
2. Let z-strawberries retry everything else: remove a catch-all
   `retry_on StandardError`, and set the queue's `maxAttempts` and `backoffMillis` (or
   retry rules by error code) on the server. They are visible and changeable while jobs
   wait.
3. Sidekiq retries 25 times over about three weeks by default; z-strawberries queues make
   3 attempts. Set `queue_defaults: { maxAttempts: ... }` before `queues:sync` if you
   relied on long retry tails.

`ActiveJob::DeserializationError` (the record of a GlobalID argument was deleted) is a good
candidate for `permanent_exceptions`.

## Circuits per service

```ruby
class SyncOrderJob < ApplicationJob
  zs_service "urmcore"
end

class LegacyCrmWorker
  include Sidekiq::Job
  sidekiq_options zs_service: "crm"
end
```

The service goes into the payload and into every failure report. The server keys the
job's circuit by `service:urmcore` instead of the webhook host (which, in push mode, is
always the app), so when urmcore is down the jobs that need it are held without taking
workers, and other jobs keep running.

## Sidekiq workers

Real apps mix ActiveJob jobs with plain Sidekiq workers (`include Sidekiq::Job` or
`Sidekiq::Worker`). With compatibility on, those enqueue on z-strawberries too:

```ruby
# config/initializers/z_strawberries.rb
ZStrawberries::Rails.configure { |c| c.sidekiq_compat = true }   # or ZSTRAWBERRIES_SIDEKIQ_COMPAT=1
```

or `ZStrawberries::Rails.sidekiq_compat!` after Sidekiq is loaded.

- `perform_async`, `perform_in`, `perform_at`, `set(queue:, wait:).perform_async`,
  `perform_bulk` and `Sidekiq::Client.push` are routed: compatibility replaces
  `Sidekiq::Client#raw_push`, the one method all of them end in after Sidekiq has
  normalized the job and run its client middleware.
- The perform endpoint and the worker run them with `klass.new.perform(*args)` (with `jid`
  set) inside the Rails reloader.
- Sidekiq's server middleware does not run, and Sidekiq's retry, dead and scheduled sets
  are not used; `sidekiq_options retry: false` (or `0`) fails at once, other values defer
  to the queue's policy on the server. `sidekiq_retries_exhausted` is not called.
- The sidekiq gem stays in the Gemfile (the workers include its module). Redis is only
  needed by client middleware that uses it (sidekiq-unique-jobs, for example).
- To move gradually, keep some jobs on Redis:
  `ZStrawberries::Rails::SidekiqCompat.route_if = ->(item) { item["queue"] != "legacy" }`.

## Recurring jobs

`bin/rails z_strawberries:schedules:sync` imports the schedules of sidekiq-scheduler
(`config/sidekiq.yml`, under `:scheduler: :schedule:` or `:schedule:`) and sidekiq-cron
(`config/schedule.yml`) as recurring jobs on the server:

```yaml
:scheduler:
  :schedule:
    nightly_report:
      cron: "0 3 * * *"                # also "0 9 * * * Europe/Berlin" and 6-field lines with second 0
      class: NightlyReportJob          # an ActiveJob job or a Sidekiq worker
      queue: reports
      args: ["full"]
      description: "Nightly report"
    heartbeat:
      every: "5m"                      # 30s, 5m, 2h30m, 1d, 1w, or seconds
      class: HeartbeatWorker
      enabled: false                   # sidekiq-cron: status: disabled
```

Each schedule becomes one recurring job with the idempotency key `schedule:<name>`.
`timeZone` comes from a zone at the end of the cron line (or `time_zone:`); without it, UTC.
Every run gets its own ActiveJob `job_id` (the run's server id). A sync compares each
schedule with the server and reports what it did:

| Action | When |
|---|---|
| `create` | no job with the key yet |
| `reschedule` | only the timing changed (`POST /jobs/{id}/reschedule`) |
| `replace` | class, arguments, queue, description or perform URL changed: the job is deleted and enqueued again |
| `remove` | the schedule is disabled and its job exists |
| `unchanged` | nothing to do; a second sync changes nothing |
| `skipped` | one-off schedules (`at`, `in`), unreadable cron lines, cron lines with seconds other than 0 |
| `failed` | an unknown class, or the server refused the job |
| `orphaned` | a `schedule:` job whose name is no longer in the files; deleted with `PRUNE=1` |

```bash
bin/rails z_strawberries:schedules:sync DRY_RUN=1          # or z_strawberries:schedules:sync[dry_run]
bin/rails z_strawberries:schedules:sync
bin/rails z_strawberries:schedules:sync SCHEDULE=config/schedule.yml PRUNE=1
```

Run it on every deploy (after `queues:sync`). Stop the sidekiq-scheduler or sidekiq-cron
schedules at the same time, or each job runs twice.

## Stream imports

For a large CSV or JSON Lines file, one `stream_import` job on the server reads the file and
POSTs its rows to an endpoint of the app in chunks (server 0.16, docs/stream-imports.md).
Each chunk is signed like a perform request, so the gem's verifier checks it. Answer 2xx
when the chunk is done; list the rows you refuse under `rejected` (they are counted and
kept, not retried). Any other status fails the attempt, and the retry sends that chunk
again.

```ruby
# config/routes.rb
post "/imports/users", to: "user_imports#create"
post "/imports/users/undo", to: "user_imports#undo"

# app/controllers/user_imports_controller.rb
class UserImportsController < ActionController::API
  before_action :verify_signature

  def create
    chunk = JSON.parse(request.raw_post)
    # chunk_key ("<job id>:chunk:<n>") is the same when a chunk is sent again after a
    # crash: a chunk already imported is answered as done.
    return head(:ok) if ImportedChunk.exists?(key: chunk["chunk_key"])

    rejected = []
    User.transaction do
      chunk["rows"].zip(chunk["row_numbers"]).each do |row, number|
        user = User.new(email: row["email"], name: row["name"])
        rejected << { row: number, error: user.errors.full_messages.join(", ") } unless user.save
      end
      ImportedChunk.create!(key: chunk["chunk_key"])
    end
    render json: { rejected: rejected }
  end

  # On Stop, every chunk sent is POSTed here again, newest first.
  def undo
    chunk = JSON.parse(request.raw_post)
    User.where(email: chunk["rows"].map { |r| r["email"] }).delete_all
    ImportedChunk.where(key: chunk["chunk_key"]).delete_all
    head :ok
  end

  private

  def verify_signature
    ZStrawberries::Rails::Signature.verify!(
      secrets: ZStrawberries::Rails.config.webhook_secrets,
      header: request.headers["X-ZS-Signature"],
      timestamp: request.headers["X-ZS-Timestamp"],
      body: request.raw_post)
  rescue ZStrawberries::Rails::SignatureError => e
    render json: { error_class: "SignatureError", error: e.message }, status: :unauthorized
  end
end
```

Start the import from the dashboard's Import page, or from Ruby with the plain client
(clients/ruby/z_strawberries.rb):

```ruby
zs = ZStrawberries::Client.new(ENV["ZSTRAWBERRIES_URL"], api_key: ENV["ZSTRAWBERRIES_API_KEY"])
file = zs.upload("tmp/users.csv")
zs.stream_import(source: "upload:#{file['id']}", queue: "imports",
                 url: "https://app.example.com/imports/users",
                 undo_url: "https://app.example.com/imports/users/undo", chunk_rows: 1000)
```

## Rake tasks

| Task | |
|---|---|
| `z_strawberries:check` | Prints the settings (secrets masked); checks that the server answers and accepts the API key, that pull queues exist and are external, that the perform endpoint runs a signed ping and refuses a wrong signature. Exits non-zero on a failure |
| `z_strawberries:queues:sync` | Creates the queues the app uses: `:queues:` of `config/sidekiq.yml` (also per environment), the `queue_as` of every job class (the app is eager loaded), the queues of Sidekiq workers, `pull_queues` and `QUEUES=a,b`. Reads the project with `GET /projects/{name}` and writes it with `PUT`, keeping every existing queue and its settings: queues are only added, never removed. Pull queues get `external: true`. `DRY_RUN=1` only reports. `queue_as` with a block is reported; add its queues with `QUEUES=` |
| `z_strawberries:schedules:sync` | See [Recurring jobs](#recurring-jobs) |
| `z_strawberries:sidekiq:migrate` | Copies the jobs waiting in Sidekiq, see below |
| `z_strawberries:work` | A pull worker (`QUEUES=`, `CONCURRENCY=`) |

The project must not be `default`: its queues come from the server's code and can not be
changed. Create a project for the app first (`POST /projects` or the dashboard).

## Migrating from Sidekiq, step by step

1. **Server.** Create a project for the app and an API key with role `operator`; set the
   project's webhook secret (push mode). Pull workers lease with it too; a key with the
   role `worker` is enough for leasing, but jobs that enqueue other jobs also need to
   enqueue.
2. **Gem.** Add `z_strawberries-rails`, the initializer and the environment variables
   above. Keep the sidekiq gem for now.
3. **Queues.** `bin/rails z_strawberries:queues:sync DRY_RUN=1`, then without `DRY_RUN`.
   Adjust `maxAttempts`, `partitions` (how many jobs of a queue run at once), rate limits
   and timeouts on the server.
4. **Check.** `bin/rails z_strawberries:check` in each environment.
5. **Switch.** Set `config.active_job.queue_adapter = :z_strawberries` (and
   `sidekiq_compat = true` if you have plain Sidekiq workers) and deploy. New jobs go to
   z-strawberries. Start `z_strawberries-worker` processes for the pull queues.
6. **Schedules.** Remove the schedule from sidekiq-scheduler or sidekiq-cron and run
   `bin/rails z_strawberries:schedules:sync` in the same deploy.
7. **Jobs still in Sidekiq.** Keep the Sidekiq processes running until their queues are
   empty, and copy what would otherwise wait for days, the scheduled and retry sets:

   ```bash
   bin/rails z_strawberries:sidekiq:migrate DRY_RUN=1
   bin/rails z_strawberries:sidekiq:migrate DELETE=1                 # all queues and both sets
   bin/rails z_strawberries:sidekiq:migrate SETS=scheduled,retry DELETE=1
   ```

   It reads Sidekiq through the app's own Sidekiq API, enqueues each job in the format
   above (ActiveJob jobs keep their job id, queue and priority; scheduled and retrying
   jobs keep their run time) and, with `DELETE=1`, removes each job from Redis once the
   server has it. Copying again adds nothing (idempotency keys), so an interrupted copy
   can be repeated. Jobs that Sidekiq runs at that moment are not copied.

   The server's own `z-strawberries migrate --from sidekiq` copies jobs for handlers of
   the server (payload = the job's arguments); use the rake task for jobs this gem runs.
8. **Retire Sidekiq.** When `Sidekiq::Stats.new.enqueued`, scheduled and retry sizes are 0
   and no Sidekiq process is busy, stop the Sidekiq processes; remove the gem and Redis
   once no plain Sidekiq worker is left (or keep the gem for them with `sidekiq_compat`).

Rollback: set the adapter back to `:sidekiq` and deploy; jobs already on z-strawberries
still run there (push mode needs the endpoint, which stays mounted while the gem is in
the bundle).

## Security of the perform endpoint

The endpoint runs any ActiveJob class the app has, with arguments from the request body,
so only the server may call it.

- Every request is verified with `X-ZS-Signature`: `v1=<hex HMAC-SHA256(secret,
  "<X-ZS-Timestamp>.<raw body>")>`, one `v1=` per active secret of the project. Any `v1=`
  value matching any configured secret is accepted, compared in constant time.
- Requests whose timestamp is more than 300 s off are refused (replays), and so are
  requests without a signature when a secret is set.
- Without a secret, unsigned requests are refused in production unless
  `allow_unsigned_requests = true`; in development and test they run.
- The body is parsed by the endpoint itself, whatever its Content-Type.
- Only subclasses of `ActiveJob::Base` and classes that include `Sidekiq::Job` are run.
- Refusals answer 401 with `retry: true`: a wrong secret is fixed by configuration, and
  the job runs once it is.

**Rotating the secret.** Add the new secret on the server (it then signs with both), set
`ZSTRAWBERRIES_WEBHOOK_SECRET=new,old` in the app and deploy, remove the old secret on the
server, then remove it from the app.

Also: serve the endpoint over HTTPS, keep it out of caches and request logging of bodies,
and if a firewall stands in front, allow the server's addresses. The endpoint is an
`ActionController::API` controller without sessions, cookies or CSRF; it does not use your
`ApplicationController`, so its filters do not run.

## Troubleshooting

| Symptom | Cause |
|---|---|
| `perform_later` returns `false`; `job.enqueue_error` is `ActiveJob::EnqueueError: z-strawberries refused the job: HTTP 404 ...` | The queue does not exist in the project: run `queues:sync` |
| `HTTP 401` | Wrong or missing `ZSTRAWBERRIES_API_KEY` |
| `HTTP 400 ... unknown handler` | A pull queue that is not external on the server (the `activejob` handler only exists for external queues): run `queues:sync` |
| `HTTP 400 ... payload ... bigger` | Arguments above the queue's `maxPayloadKb`; pass ids or records, not data |
| `ConfigurationError: perform_url is not set` | A push queue without `ZSTRAWBERRIES_PERFORM_URL` |
| Jobs fail with `401` and `SignatureError` in the job's error | Secrets differ between the project and the app, or the clocks are more than 300 s apart |
| Jobs fail with a 403 or an HTML page | Something in front of the app (host authorization, auth proxy, WAF) answers instead of the endpoint; allow `/z_strawberries/perform`. In development add the host to `config.hosts` |
| Jobs fail with `timeout` in push mode | The job runs longer than the webhook or web server timeout: move its queue to pull mode |
| Pull jobs fail with `LeaseExpired` | The worker was killed (OOM, SIGKILL) or blocked; check the kill timeout and memory |
| `UnknownJobError: unknown job class` | A process with older code got a job of a new class (during a deploy). It is retried |
| A job ran twice | Delivery is at least once (a timeout after the job ran, a worker killed after the work): make jobs idempotent, as with Sidekiq |

`bin/rails z_strawberries:check` covers most of these.

## Development

```bash
cd clients/rails
bundle config set --local path vendor/bundle
bundle install && bundle exec rake test                       # Rails 8.1 and Sidekiq 7.3
BUNDLE_GEMFILE=gemfiles/rails70.gemfile bundle install         # also rails71, rails72, rails80
BUNDLE_GEMFILE=gemfiles/rails70.gemfile bundle exec rake test  # 7.0 runs with a minimal fake Sidekiq
```

The tests run against an in-process fake server (`test/support/fake_server.rb`) that
implements the 0.15 contract, including the long-poll lease, and a small Rails app in
`test/dummy`. `example/` has an initializer, a Procfile and the job macros.
