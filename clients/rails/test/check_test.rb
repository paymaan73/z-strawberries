# frozen_string_literal: true

require "rake_test_helper"
require "z_strawberries/rails/check"
require "support/app_server"

class CheckTest < ActiveSupport::TestCase
  include RakeTestHelper

  def self.app_server
    @app_server ||= AppServer.new(Rails.application).tap { |s| Minitest.after_run { s.shutdown } }
  end

  def setup
    super
    configure_zs(perform_url: "#{self.class.app_server.url}/z_strawberries/perform", pull_queues: "default")
  end

  def check
    out = StringIO.new
    ok = ZStrawberries::Rails::Check.new(out: out).call
    [ok, out.string]
  end

  test "passes with a reachable server, a valid key and a signed endpoint" do
    server.projects["shop"]["queues"].first["external"] = true
    ok, out = check

    assert ok, out
    assert_match(/OK   server .* API key accepted for project shop/, out)
    assert_match(/OK   pull queue default exists/, out)
    assert_match(/OK   perform endpoint .* runs signed requests/, out)
    assert_match(/OK   perform endpoint refuses a wrong signature/, out)
    assert_match(/api_key +"\*\*\*\*-key"/, out)
    refute_includes out, "test-key"
    refute_includes out, ZStrawberriesTestHelpers::SECRET
  end

  test "fails on a refused API key" do
    server.api_key = "another-key"
    ok, out = check
    refute ok
    assert_match(/FAIL API key refused/, out)
  end

  test "fails when a pull queue is not external" do
    server.projects["shop"]["queues"].first["external"] = false
    ok, out = check
    refute ok
    assert_match(/FAIL pull queue default is not external/, out)
  end

  test "fails when the checker's secret is not the endpoint's" do
    checker = ZStrawberries::Rails.config.dup
    checker.webhook_secrets = "a-different-secret"
    out = StringIO.new
    refute ZStrawberries::Rails::Check.new(config: checker, out: out).call
    assert_match(/FAIL perform endpoint .* answered 401 to a signed ping/, out.string)
  end

  test "fails on an unreachable server or endpoint" do
    configure_zs(url: "http://127.0.0.1:1", perform_url: "http://127.0.0.1:1/z_strawberries/perform", open_timeout: 1)
    ok, out = check
    refute ok
    assert_match(/FAIL server/, out)
    assert_match(/FAIL perform endpoint/, out)
  end

  test "rake z_strawberries:check aborts on failure" do
    server.api_key = "another-key"
    assert_raises(SystemExit) { run_task("z_strawberries:check") }
  end
end
