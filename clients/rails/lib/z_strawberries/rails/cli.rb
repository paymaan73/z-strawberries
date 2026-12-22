# frozen_string_literal: true

require "optparse"
require "z_strawberries/rails/version"
require "z_strawberries/rails/errors"

module ZStrawberries
  module Rails
    # z_strawberries-worker: boots the Rails app in the current directory and runs a pull
    # worker until TERM or INT.
    #
    #   bundle exec z_strawberries-worker --queues reports,exports --concurrency 5
    class CLI
      SIGNALS = %w[TERM INT].freeze

      # Runs the worker. The first TERM or INT stops it gracefully, a second one at once.
      def self.run_worker(worker)
        previous = SIGNALS.to_h do |signal|
          [signal, trap(signal) { Thread.new(worker.stopping?) { |again| worker.stop(now: again) } }]
        end
        worker.run
      ensure
        previous&.each { |signal, handler| trap(signal, handler || "DEFAULT") }
      end

      def initialize(argv, out: $stdout)
        @argv = argv.dup
        @out = out
        @options = { require: "config/environment.rb" }
      end

      def run
        parse!
        boot!
        config = ZStrawberries::Rails.config
        worker = Worker.new(
          queues: @options[:queues] || config.pull_queues, concurrency: @options[:concurrency],
          name: @options[:name], lease_seconds: @options[:lease_seconds],
          wait_seconds: @options[:wait_seconds], shutdown_timeout: @options[:shutdown_timeout]
        )
        self.class.run_worker(worker)
        0
      rescue OptionParser::ParseError, ConfigurationError => e
        warn("z_strawberries-worker: #{e.message}")
        64
      end

      private

      def parse!
        parser.parse!(@argv)
      end

      def parser
        OptionParser.new do |o|
          o.banner = "Usage: z_strawberries-worker [options]"
          o.on("-q", "--queues LIST", Array, "Queues to lease from (default: config.pull_queues)") { |v| @options[:queues] = v }
          o.on("-c", "--concurrency N", Integer, "Jobs run at once (default 5)") { |v| @options[:concurrency] = v }
          o.on("-n", "--name NAME", "Worker name shown by the server (default host:pid)") { |v| @options[:name] = v }
          o.on("--lease-seconds N", Integer, "Lease length; heartbeats renew it (default 60)") do |v|
            @options[:lease_seconds] = v
          end
          o.on("--wait-seconds N", Integer, "Long-poll wait, at most 30 (default 20)") { |v| @options[:wait_seconds] = v }
          o.on("-t", "--shutdown-timeout N", Float, "Seconds running jobs get to end on TERM (default 25)") do |v|
            @options[:shutdown_timeout] = v
          end
          o.on("-e", "--environment ENV", "Rails environment") { |v| @options[:environment] = v }
          o.on("-r", "--require PATH", "File that boots the app (default config/environment.rb)") { |v| @options[:require] = v }
          o.on("-v", "--version", "Print the version") do
            @out.puts("z_strawberries-rails #{VERSION}")
            exit 0
          end
          o.on("-h", "--help", "Print this help") do
            @out.puts(o)
            exit 0
          end
        end
      end

      def boot!
        if @options[:environment]
          ENV["RAILS_ENV"] = @options[:environment]
          ENV["RACK_ENV"] = @options[:environment]
        end
        path = File.expand_path(@options[:require])
        raise ConfigurationError, "#{path} does not exist; run in the app's directory or pass --require" unless File.exist?(path)

        require path
        require "z_strawberries/rails"
      end
    end
  end
end
