# frozen_string_literal: true

module ZStrawberries
  module Rails
    # Settings of the adapter, the perform endpoint and the pull worker. Every setting has a
    # default from the environment where one makes sense; an initializer can override it.
    class Configuration
      MODES = %i[push pull].freeze
      PRIORITY_MAPPINGS = %i[inverted direct ignore].freeze

      # Server
      attr_accessor :url, :api_key, :project, :open_timeout, :read_timeout

      # Push mode: the public URL the server POSTs jobs to, and where the engine is mounted
      # (nil: do not mount automatically; mount ZStrawberries::Rails::Engine yourself).
      attr_accessor :perform_url, :mount_path

      # Push mode: secrets that sign perform requests (several during a rotation), the
      # accepted clock difference, and whether a request without a signature is accepted
      # when no secret is set.
      attr_accessor :signature_tolerance, :allow_unsigned_requests
      attr_reader :webhook_secrets

      # Queue modes: queues listed in pull_queues are leased by z_strawberries-worker,
      # every other queue uses default_mode.
      attr_reader :pull_queues, :default_mode

      # Errors that fail a job at once (retry: false). Class names or classes.
      attr_accessor :permanent_exceptions

      # Maps ActiveJob priority to the server's 0..9 (higher first): :inverted (ActiveJob
      # and most backends run lower numbers first: 0 -> 9, 9 -> 0), :direct, :ignore, or a
      # callable that takes the ActiveJob priority and answers 0..9 or nil.
      attr_accessor :priority_mapping

      # Rails 7.2: whether jobs enqueued inside a transaction wait for its commit.
      attr_accessor :enqueue_after_transaction_commit

      # Sidekiq compatibility (plain Sidekiq workers run on z-strawberries).
      attr_accessor :sidekiq_compat

      # Pull worker defaults.
      attr_accessor :concurrency, :lease_seconds, :wait_seconds, :shutdown_timeout, :worker_name

      # Rake tasks: config/sidekiq.yml (queues, sidekiq-scheduler schedule), a sidekiq-cron
      # style schedule file, queue settings for queues created by queues:sync.
      attr_accessor :sidekiq_config_path, :schedule_path, :queue_defaults

      # Failure reports: how many backtrace lines are sent.
      attr_accessor :backtrace_limit

      attr_writer :logger

      def initialize(env = ENV)
        @url = env.fetch("ZSTRAWBERRIES_URL", "http://localhost:8080")
        @api_key = env["ZSTRAWBERRIES_API_KEY"].presence
        @project = env["ZSTRAWBERRIES_PROJECT"].presence
        @open_timeout = 5
        @read_timeout = 15
        @perform_url = env["ZSTRAWBERRIES_PERFORM_URL"].presence
        @mount_path = "/z_strawberries"
        self.webhook_secrets = env["ZSTRAWBERRIES_WEBHOOK_SECRET"]
        @signature_tolerance = 300
        @allow_unsigned_requests = nil
        self.pull_queues = env["ZSTRAWBERRIES_PULL_QUEUES"]
        self.default_mode = env.fetch("ZSTRAWBERRIES_MODE", "push")
        @permanent_exceptions = []
        @priority_mapping = :inverted
        @enqueue_after_transaction_commit = true
        @sidekiq_compat = %w[1 true yes].include?(env["ZSTRAWBERRIES_SIDEKIQ_COMPAT"].to_s.downcase)
        @concurrency = Integer(env.fetch("ZSTRAWBERRIES_CONCURRENCY", 5))
        @lease_seconds = 60
        @wait_seconds = 20
        @shutdown_timeout = 25
        @worker_name = nil
        @sidekiq_config_path = "config/sidekiq.yml"
        @schedule_path = nil
        @queue_defaults = {}
        @backtrace_limit = 50
      end

      # A string with commas ("new,old") or an array. The first one is not special: a
      # request verifies when any of its v1= values matches any of these.
      def webhook_secrets=(value)
        @webhook_secrets = list(value)
      end

      alias webhook_secret= webhook_secrets=

      def pull_queues=(value)
        @pull_queues = list(value)
      end

      def default_mode=(value)
        mode = value.to_s.strip.downcase.to_sym
        unless MODES.include?(mode)
          raise ConfigurationError,
                "default_mode must be one of #{MODES.join(", ")}, not #{value.inspect}"
        end

        @default_mode = mode
      end

      def mode_for(queue)
        pull_queues.include?(queue.to_s) ? :pull : default_mode
      end

      def pull?(queue)
        mode_for(queue) == :pull
      end

      # Unsigned requests are refused in production unless allowed explicitly.
      def allow_unsigned_requests?
        return @allow_unsigned_requests unless @allow_unsigned_requests.nil?

        !(defined?(::Rails.env) && ::Rails.env.production?)
      end

      def logger
        @logger ||= defined?(::Rails.logger) && ::Rails.logger ? ::Rails.logger : Logger.new($stdout)
      end

      def map_priority(priority)
        return nil if priority.nil?

        mapped = case priority_mapping
                 when :inverted then 9 - Integer(priority)
                 when :direct then Integer(priority)
                 when :ignore then nil
                 when Proc, Method then priority_mapping.call(priority)
                 else raise ConfigurationError, "priority_mapping must be one of #{PRIORITY_MAPPINGS.join(", ")} or a callable"
                 end
        mapped&.clamp(0, 9)
      end

      # The settings without their secrets, for logs and z_strawberries:check.
      def to_h
        {
          url: url, project: project || "default", api_key: mask(api_key),
          perform_url: perform_url, mount_path: mount_path,
          webhook_secrets: webhook_secrets.map { |s| mask(s) },
          allow_unsigned_requests: allow_unsigned_requests?, default_mode: default_mode,
          pull_queues: pull_queues, sidekiq_compat: sidekiq_compat ? true : false,
          priority_mapping: priority_mapping.is_a?(Symbol) ? priority_mapping : "custom",
          permanent_exceptions: permanent_exceptions.map(&:to_s)
        }
      end

      private

      def list(value)
        Array(value).flat_map { |v| v.to_s.split(",") }.map(&:strip).reject(&:empty?)
      end

      def mask(secret)
        return nil if secret.blank?

        secret.length <= 4 ? "****" : "****#{secret[-4..]}"
      end
    end
  end
end
