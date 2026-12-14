# Exercises the Ruby client against a running server:  ruby clients/ruby/example.rb
require_relative "z_strawberries"

zs = ZStrawberries::Client.new

# 1. A normal job, partitioned by app_id (the emails queue takes the key from app_id).
email = zs.enqueue(queue: "emails", handler: "send_email",
                   payload: { to: "rails@example.com", app_id: 7 })
puts "enqueued #{email['handler']} #{email['id']} -> #{email['status']} (key #{email['key']})"
sleep 0.5
puts "now: #{zs.job(email['id'])['job']['status']}"

# 2. A job whose logic lives in Rails: the webhook handler POSTs to your app.
hook = zs.enqueue(queue: "webhooks", handler: "webhook",
                  payload: { url: "http://localhost:8080/fake/rails/sync_user",
                             undo_url: "http://localhost:8080/fake/rails/unsync_user",
                             user_id: 42 })
sleep 0.5
puts "webhook job: #{zs.job(hook['id'])['job']['status']}"

# 3. A long job: deleting it while it runs raises Conflict; stop reverts it.
report = zs.enqueue(queue: "reports", handler: "slow_report", payload: { steps: 10 })
sleep 2.2
begin
  zs.delete(report["id"])
rescue ZStrawberries::Conflict => e
  puts "delete refused: #{e.message}"
end
stopped = zs.stop(report["id"])
puts "stopped: #{stopped['status']} at #{stopped['progress']}%"
effects = zs.job(report["id"])["sideEffects"]
puts "side effects: " + effects.map { |s| "##{s['seq']} #{s['undo']}" }.join(", ")
zs.delete(report["id"])
puts "deleted after stop"

# 4. Scheduled for later, then a hub event with three subscribers.
later = zs.enqueue(queue: "default", handler: "heartbeat", payload: {}, delay_seconds: 60)
puts "scheduled: #{later['status']} at #{Time.at(later['runAt'] / 1000).utc}"
zs.delete(later["id"])
sent = zs.publish("user_signed_up", { email: "new@example.com", app_id: 7 })
puts "published to: #{sent['subscribers'].join(', ')}"

# 5. Errors are Ruby exceptions.
begin
  zs.enqueue(queue: "nope", handler: "send_email")
rescue ZStrawberries::NotFound => e
  puts "unknown queue: #{e.message}"
end
puts "queues: " + zs.queues.map { |q| "#{q['config']['name']}(#{q['waiting']})" }.join(" ")
