# frozen_string_literal: true

ENV["RAILS_ENV"] = "test"
%w[ZSTRAWBERRIES_URL ZSTRAWBERRIES_API_KEY ZSTRAWBERRIES_PROJECT ZSTRAWBERRIES_WEBHOOK_SECRET
   ZSTRAWBERRIES_PERFORM_URL ZSTRAWBERRIES_PULL_QUEUES ZSTRAWBERRIES_SIDEKIQ_COMPAT].each { |name| ENV.delete(name) }

require "logger"
begin
  require "sidekiq"
  # A port nothing listens on: a push that is not routed must fail, never reach a Redis.
  Sidekiq.configure_client do |c|
    c.redis = { url: "redis://127.0.0.1:1/0", reconnect_attempts: 0 }
    c.logger = Logger.new(nil)
  end
rescue LoadError
  require_relative "support/fake_sidekiq"
end

require_relative "dummy/config/environment"
require "minitest/autorun"
require "rails/test_help"
require_relative "support/fake_server"

module ZStrawberriesTestHelpers
  SECRET = "whsec_current"
  OLD_SECRET = "whsec_previous"
  PERFORM_URL = "https://app.example.test/z_strawberries/perform"

  def self.server
    @server ||= FakeServer.new.tap { |server| Minitest.after_run { server.shutdown } }
  end

  def server
    ZStrawberriesTestHelpers.server
  end

  def setup
    super
    server.reset!
    server.api_key = "test-key"
    JobLog.clear!
    configure_zs
  end

  def teardown
    ZStrawberries::Rails.stopping = false
    super
  end

  def configure_zs(**overrides)
    config = ZStrawberries::Rails::Configuration.new({})
    config.url = server.url
    config.api_key = "test-key"
    config.project = "shop"
    config.perform_url = PERFORM_URL
    config.webhook_secrets = SECRET
    config.logger = Logger.new(nil)
    config.read_timeout = 5
    overrides.each { |key, value| config.public_send(:"#{key}=", value) }
    ZStrawberries::Rails.config = config
  end

  def config
    ZStrawberries::Rails.config
  end

  def wait_until(timeout: 5, message: "condition")
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      flunk("timed out waiting for #{message}") if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.02
    end
  end
end

ActiveSupport::TestCase.include(ZStrawberriesTestHelpers)
