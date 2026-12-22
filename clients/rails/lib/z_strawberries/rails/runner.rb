# frozen_string_literal: true

require "json"

module ZStrawberries
  module Rails
    # Runs one job payload received from the server, in the perform endpoint (push) and in
    # the pull worker. Answers a Result: success, or the failure report of the contract.
    class Runner
      Result = Struct.new(:failure, :job_class, keyword_init: true) do
        def success?
          failure.nil?
        end
      end

      def initialize(config: ZStrawberries::Rails.config)
        @config = config
      end

      # payload: the job's payload (strings); job_id: the server's job id; attempt: 1-based.
      # Abort errors (worker shutdown, stop, lease lost) are not caught.
      def call(payload, job_id: nil, attempt: nil)
        job_class = nil
        kind = Payload.kind_of(payload)
        case kind
        when Payload::ACTIVE_JOB
          job_class = active_job_class(payload)
          run_active_job(job_class, payload, job_id: job_id, attempt: attempt)
        when Payload::SIDEKIQ
          job_class = sidekiq_class(payload)
          run_sidekiq(payload, job_id: job_id)
        else
          raise InvalidPayloadError, "unknown payload kind #{kind.inspect}"
        end
        Result.new(job_class: job_class)
      rescue Abort
        raise
      rescue StandardError, ScriptError => e
        Result.new(job_class: job_class, failure: failure(e, job_class, payload))
      end

      private

      attr_reader :config

      def run_active_job(job_class, payload, job_id:, attempt:)
        data = JSON.parse(payload.fetch("job"))
        if data["job_class"] != job_class.name
          raise InvalidPayloadError,
                "job #{job_class} is not the job's class #{data["job_class"]}"
        end

        if job_id
          data["provider_job_id"] = job_id
          # Every run of a recurring job gets its own ActiveJob job id: the server's run id.
          data["job_id"] = job_id if payload["schedule"].present?
        end
        log_attempt(job_class, job_id, attempt)
        ::ActiveJob::Base.execute(data)
      end

      def run_sidekiq(payload, job_id:)
        runner = constant(payload["runner_class"].presence || payload["job_class"])
        raise InvalidPayloadError, "#{runner} is not a Sidekiq job" unless SidekiqCompat.job_class?(runner)

        args = JSON.parse(payload.fetch("args", "[]"))
        job = runner.new
        job.jid = payload["jid"].presence || job_id if job.respond_to?(:jid=)
        wrap { job.perform(*args) }
      end

      def active_job_class(payload)
        name = payload["job_class"].presence || JSON.parse(payload.fetch("job"))["job_class"]
        klass = constant(name)
        raise InvalidPayloadError, "#{name} is not an ActiveJob job" unless klass.is_a?(Class) && klass < ::ActiveJob::Base

        klass
      end

      def sidekiq_class(payload)
        klass = constant(payload["job_class"])
        SidekiqCompat.job_class?(klass) ? klass : nil
      end

      def constant(name)
        raise InvalidPayloadError, "the payload names no job class" if name.blank?

        name.to_s.safe_constantize || raise(UnknownJobError, "unknown job class #{name}")
      end

      def wrap(&)
        if defined?(::Rails.application) && ::Rails.application
          ::Rails.application.reloader.wrap(&)
        else
          yield
        end
      end

      def failure(error, job_class, payload)
        service = payload["service"].presence
        service ||= job_class.zs_service_name if job_class.respond_to?(:zs_service_name)
        report = Failure.build(error, job_class: job_class, service: service, config: config)
        config.logger.error("[z-strawberries] #{job_class || payload["job_class"]} failed: " \
                            "#{report["error_class"]}: #{report["error"]} (retry: #{report["retry"]})")
        report
      end

      def log_attempt(job_class, job_id, attempt)
        return unless attempt.to_i > 1

        config.logger.info("[z-strawberries] #{job_class} #{job_id}: attempt #{attempt}")
      end
    end
  end
end
