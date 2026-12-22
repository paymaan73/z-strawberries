# frozen_string_literal: true

require "json"

module ZStrawberries
  module Rails
    # The payload of a z-strawberries job made from an ActiveJob job or a Sidekiq item. The
    # server keeps payloads as a map of strings to strings, so the job itself travels as
    # JSON text in "job" (ActiveJob) or "args" (Sidekiq).
    #
    #   push: handler "webhook", payload {url, kind, job_class, job | args, [jid], [service]}
    #   pull: handler "activejob" or "sidekiq" on an external queue, the same without url
    module Payload
      ACTIVE_JOB = "activejob"
      SIDEKIQ = "sidekiq"
      PING = "ping"
      KINDS = [ACTIVE_JOB, SIDEKIQ].freeze
      WEBHOOK_HANDLER = "webhook"

      module_function

      def active_job(job_class:, job_data:, service: nil)
        strings("kind" => ACTIVE_JOB, "job_class" => job_class, "job" => JSON.generate(job_data),
                "service" => service)
      end

      def sidekiq(job_class:, args:, jid: nil, service: nil)
        strings("kind" => SIDEKIQ, "job_class" => job_class, "args" => JSON.generate(args),
                "jid" => jid, "service" => service)
      end

      # The handler and payload for a queue in the given mode.
      def route(payload, mode:, perform_url:)
        return [payload.fetch("kind"), payload] if mode == :pull

        if perform_url.blank?
          raise ConfigurationError,
                "perform_url is not set (ZSTRAWBERRIES_PERFORM_URL): the server needs it to call the app"
        end

        [WEBHOOK_HANDLER, { "url" => perform_url.to_s }.merge(payload)]
      end

      def strings(hash)
        hash.each_with_object({}) do |(key, value), out|
          out[key.to_s] = value.to_s unless value.nil?
        end
      end

      # The kind of a payload received from the server. Payloads without one are ActiveJob
      # payloads when they carry "job".
      def kind_of(payload)
        kind = payload["kind"].presence
        kind ||= ACTIVE_JOB if payload.key?("job")
        kind
      end
    end
  end
end
