# frozen_string_literal: true

# Calls the urmcore API: its circuit is service:urmcore, so while urmcore is down these jobs
# wait on the server without taking a worker, and other jobs keep running.
class SyncOrderJob < ApplicationJob
  queue_as :default
  zs_service "urmcore"
  zs_permanent Urmcore::InvalidOrder

  retry_on Urmcore::RateLimited, wait: :polynomially_longer, attempts: 5

  def perform(order)
    Urmcore.push(order, idempotency_key: job_id)
  end
end
