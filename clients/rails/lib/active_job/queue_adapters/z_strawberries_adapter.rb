# frozen_string_literal: true

require "active_job"

module ActiveJob
  module QueueAdapters
    # ActiveJob adapter for z-strawberries:
    #
    #   config.active_job.queue_adapter = :z_strawberries
    #
    # Each job becomes a z-strawberries job on the queue of the same name: a "webhook" job
    # that POSTs it back to the app's perform endpoint (push queues), or an "activejob" job
    # that z_strawberries-worker leases (pull queues). The job id is the idempotency key,
    # so an enqueue repeated after a timeout does not make a second job.
    class ZStrawberriesAdapter < (defined?(AbstractAdapter) ? AbstractAdapter : Object)
      def initialize(enqueuer = nil)
        super()
        @enqueuer = enqueuer
      end

      def enqueue(job)
        enqueuer.enqueue_active_job(job)
      end

      def enqueue_at(job, timestamp)
        enqueuer.enqueue_active_job(job, at: timestamp)
      end

      # Rails 7.1+: perform_all_later. Answers how many jobs were enqueued; a job that could
      # not be enqueued keeps successfully_enqueued false and its enqueue_error.
      def enqueue_all(jobs)
        jobs.count do |job|
          enqueuer.enqueue_active_job(job, at: job.scheduled_at)
          job.successfully_enqueued = true if job.respond_to?(:successfully_enqueued=)
          true
        rescue ::ActiveJob::EnqueueError => e
          job.enqueue_error = e if job.respond_to?(:enqueue_error=)
          false
        end
      end

      # Rails 7.2: jobs enqueued in a transaction wait for its commit, like Sidekiq's adapter.
      # Rails 8 reads the job's own enqueue_after_transaction_commit instead.
      def enqueue_after_transaction_commit?
        ZStrawberries::Rails.config.enqueue_after_transaction_commit
      end

      # Rails 8.1 continuations: true while the pull worker shuts down.
      def stopping?
        ZStrawberries::Rails.stopping?
      end

      private

      def enqueuer
        @enqueuer || ZStrawberries::Rails.enqueuer
      end
    end
  end
end
