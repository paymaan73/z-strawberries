# frozen_string_literal: true

# config/application.rb: config.active_job.queue_adapter = :z_strawberries
#
# Environment: ZSTRAWBERRIES_URL, ZSTRAWBERRIES_API_KEY, ZSTRAWBERRIES_PROJECT,
# ZSTRAWBERRIES_PERFORM_URL, ZSTRAWBERRIES_WEBHOOK_SECRET (new,old while rotating).
ZStrawberries::Rails.configure do |c|
  # Long or heavy jobs: leased by `bundle exec z_strawberries-worker`. Every other queue is
  # pushed to /z_strawberries/perform.
  c.pull_queues = %w[reports imports]

  # Fail at once, without further attempts.
  c.permanent_exceptions = %w[ActiveJob::DeserializationError ActiveRecord::RecordNotFound]

  # Plain Sidekiq workers (include Sidekiq::Job) enqueue on z-strawberries too.
  c.sidekiq_compat = true

  # Settings of the queues z_strawberries:queues:sync creates.
  c.queue_defaults = { maxAttempts: 10, backoffMillis: 5_000 }
end
