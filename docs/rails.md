# Rails integration

There are two ways to use z-strawberries from a Rails application. They can be combined.

1. **Enqueue and manage jobs over HTTP** with the Ruby client. Job logic runs in
   z-strawberries handlers.
2. **Keep job logic in Rails** with the built-in `webhook` handler. z-strawberries does the
   queuing, ordering, retries, scheduling and monitoring, and calls your app to do the work.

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
