# frozen_string_literal: true

require "active_job/enqueuing" # ActiveJob::EnqueueError, without loading ActiveJob::Base

module ZStrawberries
  module Rails
    # Turns ActiveJob jobs and Sidekiq items into POST /jobs requests.
    class Enqueuer
      # Run times closer than this are enqueued to run now: the server refuses a runAt
      # in the past, and a retry_on with wait: 0 asks for "now".
      IMMEDIATE_WITHIN = 0.5

      attr_reader :config, :client

      def initialize(config:, client:)
        @config = config
        @client = client
      end

      # Enqueues an ActiveJob job; sets and answers its provider_job_id (the server's job id).
      def enqueue_active_job(job, at: nil)
        job.provider_job_id = enqueue_job_data(job.serialize, at: at, job_class: job.class)
      end

      # Enqueues a serialized ActiveJob job (job.serialize); answers the server's job id.
      def enqueue_job_data(data, at: nil, job_class: data["job_class"].to_s.safe_constantize)
        class_name = data.fetch("job_class").to_s
        payload = Payload.active_job(job_class: class_name, job_data: data, service: service_of(job_class))
        body = request_body(queue: data["queue_name"].presence || "default", payload: payload, at: at)
        body[:idempotencyKey] = job_data_key(data)
        priority = config.map_priority(data["priority"])
        body[:priority] = priority unless priority.nil?
        submit(body).fetch("id")
      end

      # Enqueues a normalized Sidekiq item ("class", "args", "queue", "jid", "at"); answers
      # the server's job id.
      def enqueue_sidekiq(item)
        runner_class = class_name_of(item["class"])
        class_name = class_name_of(item["wrapped"].presence || runner_class)
        payload = Payload.sidekiq(job_class: class_name, args: item["args"] || [],
                                  jid: item["jid"], service: sidekiq_service(class_name))
        # ActiveJob jobs pushed through Sidekiq's own wrapper run through that wrapper.
        payload["runner_class"] = runner_class if class_name != runner_class
        body = request_body(queue: item["queue"].presence || "default", payload: payload, at: item["at"])
        body[:idempotencyKey] = "sidekiq:#{item["jid"]}" if item["jid"].present?
        submit(body).fetch("id")
      end

      # The request for a payload on a queue: handler and url by the queue's mode, timing.
      def request_body(queue:, payload:, at: nil)
        handler, routed = Payload.route(payload, mode: config.mode_for(queue), perform_url: config.perform_url)
        body = { queue: queue.to_s, handler: handler, payload: routed }
        run_at = run_at_millis(at)
        body[:runAt] = run_at if run_at
        body
      end

      # The job id, and for a retry (retry_on enqueues the same job again) the executions.
      def job_data_key(data)
        executions = data["executions"].to_i
        executions.zero? ? data.fetch("job_id") : "#{data.fetch("job_id")}:#{executions}"
      end

      def service_of(job_class)
        job_class.respond_to?(:zs_service_name) ? job_class.zs_service_name : nil
      end

      private

      def submit(body)
        client.enqueue(body)
      rescue HTTPError, ConnectionError => e
        raise ::ActiveJob::EnqueueError, "z-strawberries refused the job: #{e.message}"
      end

      def run_at_millis(at)
        return nil if at.nil?

        seconds = at.respond_to?(:to_f) ? at.to_f : Float(at)
        return nil if seconds - Time.now.to_f < IMMEDIATE_WITHIN

        (seconds * 1000).round
      end

      def class_name_of(value)
        value.is_a?(Module) ? value.name : value.to_s
      end

      def sidekiq_service(class_name)
        klass = class_name.to_s.safe_constantize
        return nil unless klass.respond_to?(:get_sidekiq_options)

        klass.get_sidekiq_options["zs_service"]&.to_s
      end
    end
  end
end
