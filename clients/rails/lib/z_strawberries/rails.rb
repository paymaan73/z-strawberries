# frozen_string_literal: true

require "logger"
require "json"
require "active_support"
require "active_support/core_ext/object/blank"
require "active_support/core_ext/string/inflections"
require "active_job"

require "z_strawberries/rails/version"
require "z_strawberries/rails/errors"
require "z_strawberries/rails/configuration"
require "z_strawberries/rails/client"
require "z_strawberries/rails/signature"
require "z_strawberries/rails/job_extensions"
require "z_strawberries/rails/payload"
require "z_strawberries/rails/failure"
require "z_strawberries/rails/runner"
require "z_strawberries/rails/enqueuer"
require "z_strawberries/rails/sidekiq_compat"
require "z_strawberries/rails/worker"
require "active_job/queue_adapters/z_strawberries_adapter"

module ZStrawberries
  # Runs ActiveJob jobs (and, opt-in, plain Sidekiq workers) on a z-strawberries server.
  #
  #   # config/application.rb
  #   config.active_job.queue_adapter = :z_strawberries
  #
  #   # config/initializers/z_strawberries.rb
  #   ZStrawberries::Rails.configure do |c|
  #     c.perform_url = "https://app.example.com/z_strawberries/perform"
  #     c.pull_queues = %w[reports]
  #   end
  module Rails
    class << self
      def config
        @config ||= Configuration.new
      end

      def configure
        yield config
        reset_client!
        config
      end

      # Replaces the configuration (tests).
      def config=(configuration)
        @config = configuration
        reset_client!
      end

      def client
        @client ||= Client.new(
          url: config.url, api_key: config.api_key, project: config.project,
          open_timeout: config.open_timeout, read_timeout: config.read_timeout
        )
      end

      def reset_client!
        @client = nil
        @enqueuer = nil
      end

      def enqueuer
        @enqueuer ||= Enqueuer.new(config: config, client: client)
      end

      def logger
        config.logger
      end

      # Routes plain Sidekiq workers (perform_async, perform_in, perform_at, set) to
      # z-strawberries. Call it after Sidekiq is loaded, for example in an initializer.
      def sidekiq_compat!
        config.sidekiq_compat = true
        SidekiqCompat.install!
      end

      # True while a pull worker shuts down; ActiveJob continuations (Rails 8.1) read it
      # through the adapter's stopping?.
      def stopping?
        @stopping == true
      end

      attr_writer :stopping
    end
  end
end

require "z_strawberries/rails/railtie" if defined?(Rails::Railtie)
