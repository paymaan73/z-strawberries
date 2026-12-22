# frozen_string_literal: true

module ZStrawberries
  module Rails
    # The failure report of the contract, sent as the body of a failed perform request and
    # of POST /jobs/{id}/fail:
    #   {"error_class", "error", "backtrace" (app frames first), "service", "retry"}
    module Failure
      MAX_MESSAGE = 8_000

      module_function

      def build(error, job_class: nil, service: nil, config: ZStrawberries::Rails.config)
        {
          "error_class" => error.class.name.to_s,
          "error" => clean(error.message.to_s)[0, MAX_MESSAGE],
          "backtrace" => backtrace(error, limit: config.backtrace_limit),
          "service" => service.presence,
          "retry" => retry?(error, job_class: job_class, config: config)
        }.compact
      end

      # The app's own frames first (relative to Rails.root), then the rest, at most limit.
      def backtrace(error, limit: 50)
        lines = Array(error.backtrace).map { |line| clean(line) }
        root = app_root
        return lines.first(limit) if root.nil?

        app, other = lines.partition { |line| app_frame?(line, root) }
        (app.map { |line| line.delete_prefix("#{root}/") } + other).first(limit)
      end

      # False when the error is permanent: a PermanentError, listed in
      # config.permanent_exceptions or in the job class's zs_permanent, or a Sidekiq worker
      # with sidekiq_options retry: false.
      def retry?(error, job_class: nil, config: ZStrawberries::Rails.config)
        return false if error.is_a?(PermanentError)
        return false if matches?(config.permanent_exceptions, error)
        return true if job_class.nil?
        return false if job_class.respond_to?(:zs_permanent_exceptions) &&
                        matches?(job_class.zs_permanent_exceptions, error)
        return false if job_class.respond_to?(:get_sidekiq_options) &&
                        [false, 0].include?(job_class.get_sidekiq_options["retry"])

        true
      end

      def matches?(list, error)
        names = error.class.ancestors.map(&:name)
        Array(list).any? do |entry|
          entry.is_a?(Module) ? error.is_a?(entry) : names.include?(entry.to_s)
        end
      end

      def app_frame?(line, root)
        line.start_with?(root) && !line.include?("/vendor/") && !line.include?("/gems/")
      end

      def app_root
        return nil unless defined?(::Rails.root) && ::Rails.root

        ::Rails.root.to_s
      end

      def clean(text)
        text.to_s.dup.force_encoding(Encoding::UTF_8).scrub("?")
      end
    end
  end
end
