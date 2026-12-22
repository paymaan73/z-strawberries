# frozen_string_literal: true

module ZStrawberries
  module Rails
    # z_strawberries:sidekiq:migrate. Copies the jobs waiting in Sidekiq (its queues, the
    # scheduled set and the retry set) to z-strawberries through the app's own Sidekiq API,
    # in the format this gem runs:
    #   - ActiveJob jobs (Sidekiq's JobWrapper) become ActiveJob jobs with their job id as
    #     idempotency key, keeping executions, queue and priority;
    #   - plain Sidekiq jobs become sidekiq jobs with the key "sidekiq:<jid>".
    # Scheduled and retrying jobs keep their run time. Copying again adds nothing new (the
    # idempotency keys), so a copy can be repeated after a failure. With delete, each job is
    # removed from Redis once the server has it. Jobs Sidekiq runs at that moment are not
    # copied: let the Sidekiq processes finish them.
    class SidekiqMigration
      SETS = %w[queues scheduled retry].freeze
      WRAPPERS = %w[Sidekiq::ActiveJob::Wrapper ActiveJob::QueueAdapters::SidekiqAdapter::JobWrapper].freeze

      Result = Struct.new(:copied, :failed, :by_source, keyword_init: true)

      # sources: { "queue:mailers" => enumerable of Sidekiq job records }, for tests and
      # partial runs; by default read from Sidekiq.
      def initialize(enqueuer: ZStrawberries::Rails.enqueuer, queues: nil, sets: SETS, dry_run: false,
                     delete: false, sources: nil, logger: ZStrawberries::Rails.logger)
        @enqueuer = enqueuer
        @queues = queues.presence
        @sets = Array(sets).map(&:to_s)
        @dry_run = dry_run
        @delete = delete
        @sources = sources
        @logger = logger
      end

      def call
        result = Result.new(copied: 0, failed: 0, by_source: Hash.new(0))
        sources.each do |source, records|
          records.each do |record|
            next if @queues && !@queues.include?(record.item["queue"].to_s)

            copy(source, record, result)
          end
        end
        result
      end

      # The server job for one Sidekiq record: [kind, request arguments].
      def self.plan(item, at: nil)
        if WRAPPERS.include?(item["class"].to_s) && item.dig("args", 0).is_a?(Hash)
          [:active_job, item["args"][0], at]
        else
          [:sidekiq, item.merge("at" => at), at]
        end
      end

      private

      def copy(source, record, result)
        kind, data, at = self.class.plan(record.item, at: record.respond_to?(:at) ? record.at : nil)
        unless @dry_run
          kind == :active_job ? @enqueuer.enqueue_job_data(data, at: at) : @enqueuer.enqueue_sidekiq(data)
          record.delete if @delete
        end
        result.copied += 1
        result.by_source[source] += 1
      rescue ::ActiveJob::EnqueueError, ConfigurationError => e
        result.failed += 1
        @logger.error("[z-strawberries] could not copy Sidekiq job #{record.item["jid"]} from #{source}: #{e.message}")
      end

      def sources
        @sources || sidekiq_sources
      end

      def sidekiq_sources
        require "sidekiq/api"
        list = {}
        if @sets.include?("queues")
          ::Sidekiq::Queue.all.each do |queue|
            list["queue:#{queue.name}"] = queue if @queues.nil? || @queues.include?(queue.name)
          end
        end
        list["scheduled"] = ::Sidekiq::ScheduledSet.new if @sets.include?("scheduled")
        list["retry"] = ::Sidekiq::RetrySet.new if @sets.include?("retry")
        list
      end
    end
  end
end
