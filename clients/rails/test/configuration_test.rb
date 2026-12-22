# frozen_string_literal: true

require "test_helper"

class ConfigurationTest < ActiveSupport::TestCase
  Configuration = ZStrawberries::Rails::Configuration

  test "reads the environment" do
    config = Configuration.new(
      "ZSTRAWBERRIES_URL" => "https://zs.example.com", "ZSTRAWBERRIES_API_KEY" => "k",
      "ZSTRAWBERRIES_PROJECT" => "shop", "ZSTRAWBERRIES_WEBHOOK_SECRET" => "new, old",
      "ZSTRAWBERRIES_PERFORM_URL" => "https://app.example.com/z_strawberries/perform",
      "ZSTRAWBERRIES_PULL_QUEUES" => "reports,exports", "ZSTRAWBERRIES_SIDEKIQ_COMPAT" => "true",
      "ZSTRAWBERRIES_CONCURRENCY" => "8"
    )
    assert_equal "https://zs.example.com", config.url
    assert_equal "k", config.api_key
    assert_equal "shop", config.project
    assert_equal %w[new old], config.webhook_secrets
    assert_equal "https://app.example.com/z_strawberries/perform", config.perform_url
    assert_equal %w[reports exports], config.pull_queues
    assert config.sidekiq_compat
    assert_equal 8, config.concurrency
  end

  test "defaults" do
    config = Configuration.new({})
    assert_equal "http://localhost:8080", config.url
    assert_nil config.api_key
    assert_empty config.webhook_secrets
    assert_equal :push, config.default_mode
    assert_equal "/z_strawberries", config.mount_path
    assert_equal 300, config.signature_tolerance
    refute config.sidekiq_compat
  end

  test "queue modes" do
    config = Configuration.new({})
    config.pull_queues = %w[reports]
    assert_equal :pull, config.mode_for("reports")
    assert_equal :push, config.mode_for(:default)
    config.default_mode = "pull"
    assert config.pull?("default")
    assert_raises(ZStrawberries::Rails::ConfigurationError) { config.default_mode = :sideways }
  end

  test "unsigned requests are refused in production unless allowed" do
    config = Configuration.new({})
    assert config.allow_unsigned_requests? # test environment
    Rails.stub(:env, ActiveSupport::EnvironmentInquirer.new("production")) do
      refute config.allow_unsigned_requests?
      config.allow_unsigned_requests = true
      assert config.allow_unsigned_requests?
    end
  end

  test "to_h masks secrets" do
    config = Configuration.new("ZSTRAWBERRIES_API_KEY" => "secret-api-key", "ZSTRAWBERRIES_WEBHOOK_SECRET" => "abc")
    assert_equal "****-key", config.to_h[:api_key]
    assert_equal ["****"], config.to_h[:webhook_secrets]
  end

  test "configure yields the configuration and resets the client" do
    client = ZStrawberries::Rails.client
    ZStrawberries::Rails.configure { |c| c.project = "other" }
    refute_same client, ZStrawberries::Rails.client
    assert_equal "other", ZStrawberries::Rails.client.project
  end
end
