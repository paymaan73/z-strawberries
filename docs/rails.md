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

- z-strawberries POSTs the payload (without `url` and `undo_url`, plus `job_id`) as JSON to
  `url`.
- Answer with any 2xx when the work is done. Any other status fails the attempt, and the
  queue's retry policy applies (the `webhooks` queue makes 5 attempts with exponential
  backoff).
- If the job is stopped, z-strawberries POSTs the same body to `undo_url`.
- The call, its duration and its result appear in the job's timeline and side effects.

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
