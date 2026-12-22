# Rails integration

There are three ways to use z-strawberries from a Rails application. They can be combined.

1. **Run ActiveJob (and Sidekiq workers) on z-strawberries** with the
   `z_strawberries-rails` gem: `config.active_job.queue_adapter = :z_strawberries`. Jobs
   stay Rails jobs; the server pushes them to a signed endpoint of the app or pull workers
   lease them. It is the way to move an app off Sidekiq; see
   [clients/rails/README.md](../clients/rails/README.md).
2. **Enqueue and manage jobs over HTTP** with the Ruby client. Job logic runs in
   z-strawberries handlers.
3. **Keep job logic in Rails** with the built-in `webhook` handler, called by hand. z-strawberries does the
   queuing, ordering, retries, scheduling and monitoring, and calls your app to do the work.

## The ActiveJob adapter

`clients/rails` is a gem (`z_strawberries-rails`, Rails 7.0 to 8.1, Ruby 3.1+) with:

- the ActiveJob adapter (`perform_later`, `set(wait:)`, `perform_all_later`, priorities,
  the job id as idempotency key);
- the perform endpoint for push mode, mounted at `/z_strawberries/perform`, which verifies
  `X-ZS-Signature` and answers failures with the error class, message, backtrace, service
  and `retry` flag;
- `z_strawberries-worker` for pull mode (queues with `external: true`), with heartbeats
  and graceful shutdown;
- `zs_service "name"` (circuits per upstream service) and `zs_permanent` (no retry);
- optional routing of plain Sidekiq workers (`perform_async`, `perform_in`, `set`);
- rake tasks: `z_strawberries:queues:sync`, `z_strawberries:schedules:sync` (from
  sidekiq-scheduler and sidekiq-cron), `z_strawberries:sidekiq:migrate` (jobs waiting in
  Sidekiq) and `z_strawberries:check`.

```ruby
# Gemfile
gem "z_strawberries-rails", git: "https://github.com/paymaan73/z-strawberries", glob: "clients/rails/*.gemspec"

# config/application.rb
config.active_job.queue_adapter = :z_strawberries
```

Configuration, push and pull mode, retries, security and the step-by-step migration from
Sidekiq are in [clients/rails/README.md](../clients/rails/README.md). The rest of this page
is about the plain Ruby client and the `webhook` handler.

## The Ruby client

`clients/ruby/z_strawberries.rb` is a single file with no dependencies (`Net::HTTP` only).
Copy it to `lib/` and create the client once:

```ruby
# config/initializers/z_strawberries.rb
require Rails.root.join("lib/z_strawberries")
ZS = ZStrawberries::Client.new(ENV.fetch("ZSTRAWBERRIES_URL", "http://localhost:8080"),
                               api_key: Rails.application.credentials.dig(:z_strawberries, :api_key))
```

| Method | HTTP |
|---|---|
| `ZS.enqueue(queue:, handler:, payload: {}, key:, delay_seconds:, run_at:, run_at_local:, every_seconds:, cron:, time_zone:, idempotency_key:, retry:)` | `POST /jobs` |
| `ZS.reschedule(id, cron: "0 9 * * 1-5", time_zone: "Asia/Tehran")` (any timing option) | `POST /jobs/{id}/reschedule` |
| `ZS.run_now(id)` | `POST /jobs/{id}/run-now` |
| `ZS.job(id)` | `GET /jobs/{id}` |
| `ZS.jobs(queue: nil, status: nil, limit: 100)` | `GET /jobs` |
| `ZS.stop(id)` | `POST /jobs/{id}/stop` |
| `ZS.interrupt(id)` | `POST /jobs/{id}/interrupt` |
| `ZS.delete(id)` | `DELETE /jobs/{id}` |
| `ZS.publish(topic, payload)` | `POST /topics/{name}/publish` |
| `ZS.race(a, b)` | `POST /races` |
| `ZS.flow(parent, children)` | `POST /flows` |
| `ZS.queues` | `GET /queues` |

Payload values are converted to strings. `run_at` takes a `Time`.

Errors raise `ZStrawberries::NotFound` (404), `ZStrawberries::Conflict` (409),
`ZStrawberries::Rejected` (429) or `ZStrawberries::Error` (any other non-2xx).

```ruby
class SignupsController < ApplicationController
  def create
    user = User.create!(user_params)
    ZS.publish("user_signed_up", { email: user.email, app_id: current_app.id })
    ZS.enqueue(queue: "emails", handler: "send_email",
               payload: { to: user.email, app_id: current_app.id },
               delay_seconds: 600)
    redirect_to user
  end
end

# an admin action
def cancel_import
  ZS.stop(params[:job_id])      # rows written by the import are deleted again
rescue ZStrawberries::Conflict
  redirect_back fallback_location: root_path, alert: "The import is not running."
end
```

Charge an order at most once, whatever happens: the order id is the idempotency key (a
double click or a retried request returns the same job), and the rules say what each error
means.

```ruby
ZS.enqueue(queue: "billing", handler: "bill_customer",
           payload: { customer: order.customer_id, amount: order.total },
           idempotency_key: "order-#{order.id}",
           retry: [{ error: "card_declined", action: "Fail",
                     followUp: { queue: "emails", handler: "send_email",
                                 payload: { template: "payment_failed" } } }])
```

## Job logic in Rails: the webhook handler

```ruby
ZS.enqueue(queue: "webhooks", handler: "webhook",
           payload: { url: sync_user_url(user), undo_url: unsync_user_url(user),
                      user_id: user.id })
```

- z-strawberries POSTs a JSON body to `url` with `Content-Type: application/json;
  charset=utf-8`, so Rails parses it into `params`. The body is the payload's fields without
  `url` and `undo_url`, plus `job_id`, `attempt` (a number, 1 for the first attempt) and
  `queue`.
- Answer with any 2xx when the work is done. Any other status fails the attempt, and the
  queue's retry policy applies (the `webhooks` queue makes 5 attempts with exponential
  backoff). A failure answer can say what went wrong (see "Failure answers" below).
- **Timeout.** A call may take as long as the attempt: the queue's `timeoutSeconds` (300
  by default; set it per queue: `queue update webhooks --timeout 900`). When it
  is up the call is cut, the attempt fails with the error code `timeout` and the retry
  policy applies. There is no other read timeout; connecting gives up after 10 s (a
  connection error). Answer quickly and do long work in the background when you can.
- If the job is stopped, z-strawberries POSTs the same body to `undo_url`.
- The call, its duration and its result appear in the job's timeline and side effects.
  Secret query parameters of `url` (`token`, `key`, `secret`, `signature` and similar) and
  user info (`https://user:pass@...`) are shown as `***` everywhere (docs/errors.md).
- With a `service` field in the payload, the job's calls count for the circuit of that
  service (`service:billing`) instead of the URL's host (docs/circuit-breaker.md).

Every call carries these headers:

| Header | Value |
|---|---|
| `Content-Type` | `application/json; charset=utf-8` |
| `User-Agent` | `z-strawberries/<version>` |
| `X-ZS-Job-Id` | the job's id |
| `X-ZS-Attempt` | the attempt number |
| `X-ZS-Project` | the project |
| `X-ZS-Timestamp` | Unix time in seconds when the call was signed |
| `X-ZS-Signature` | `v1=<hex>`, one per signing secret, comma separated; absent without a secret |

```ruby
class SyncsController < ActionController::API
  def create
    user = User.find(params[:user_id])
    CrmSync.push(user, idempotency_key: params[:job_id])
    head :ok
  end

  def undo
    CrmSync.remove(User.find(params[:user_id]))
    head :ok
  end
end
```

Use `job_id` as an idempotency key: delivery is at least once, so the same job can call your
endpoint again after a retry or a restart.

### Failure answers

A non-2xx answer with a JSON body tells z-strawberries what failed. Every field is optional;
any other field is ignored.

```json
{
  "error_class": "ActiveRecord::RecordNotFound",
  "error": "Couldn't find User with 'id'=42",
  "backtrace": ["app/models/user.rb:12:in `find_live'", "app/jobs/sync_job.rb:8:in `perform'"],
  "retry": false,
  "service": "crm"
}
```

- `error_class` and `error` become the attempt's error (`ActiveRecord::RecordNotFound:
  Couldn't find User...`) and its error code (`errorCode`, the class), which retry rules and
  alert filters match. Failures are grouped by job kind, class and message on the Errors
  page (docs/errors.md).
- `backtrace` (a list of lines, or one string with newlines) is kept with the attempt: the
  first 50 lines, 500 characters each. The job page and the error group show it.
- `retry: false` fails the job now, whatever attempts the queue has left: the failure is
  permanent (a record that does not exist, a payload that can never be valid). The
  queue's retry rules and follow-up of a `Fail` rule still apply.
- `service`, or an `X-ZS-Service` response header, names the downstream service that
  failed. The failure counts for the circuit of that service (`service:crm`) instead of the
  webhook's host, so one broken dependency does not hold every job that calls the same
  Rails app. The body wins over the header.

A body that is not JSON (an HTML error page) is kept as the message, cut to 4000 characters.

```ruby
class SyncsController < ActionController::API
  rescue_from StandardError do |e|
    render status: :internal_server_error, json: {
      error_class: e.class.name, error: e.message,
      backtrace: Rails.backtrace_cleaner.clean(e.backtrace || []).first(50)
    }
  end

  rescue_from ActiveRecord::RecordNotFound do |e|
    render status: :unprocessable_entity,
           json: { error_class: e.class.name, error: e.message, retry: false }
  end
end
```

### Verifying signatures

Give each project a signing secret: on the dashboard (Projects, Webhook signing; admins),
with `z-strawberries webhook-secret add`, or with `POST /webhooks/secrets`. The secret is
shown once. `ZSTRAWBERRIES_WEBHOOK_SECRET` on the server signs the calls of every project
that has no secret of its own.

The signature is `v1=` and the hex HMAC-SHA256 of `"<X-ZS-Timestamp>.<raw body>"` with the
secret. Check it against the raw body (not `params`), compare in constant time, and refuse
a timestamp older than 5 minutes so a captured call can not be replayed later:

```ruby
# app/controllers/concerns/z_strawberries_signature.rb
module ZStrawberriesSignature
  extend ActiveSupport::Concern
  TOLERANCE = 300 # seconds

  included { before_action :verify_z_strawberries_signature }

  private

  def verify_z_strawberries_signature
    secrets   = ENV.fetch("ZSTRAWBERRIES_WEBHOOK_SECRETS", "").split(",")
    timestamp = request.headers["X-ZS-Timestamp"].to_i
    sent      = request.headers["X-ZS-Signature"].to_s.split(",").map(&:strip)
    body      = request.raw_post

    fresh = (Time.now.to_i - timestamp).abs <= TOLERANCE
    valid = secrets.product(sent).any? do |secret, signature|
      expected = "v1=" + OpenSSL::HMAC.hexdigest("SHA256", secret, "#{timestamp}.#{body}")
      ActiveSupport::SecurityUtils.secure_compare(expected, signature)
    end
    head :unauthorized unless fresh && valid
  end
end
```

Rotation: a project holds at most two secrets, and while it has two every call carries two
signatures (newest first). To rotate, add the new secret, add it to the app's
`ZSTRAWBERRIES_WEBHOOK_SECRETS` next to the old one and deploy, then remove the old secret
from z-strawberries and from the app. No call is refused on the way.

