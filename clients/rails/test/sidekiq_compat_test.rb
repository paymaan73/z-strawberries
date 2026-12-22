# frozen_string_literal: true

require "test_helper"

class SidekiqCompatTest < ActiveSupport::TestCase
  Compat = ZStrawberries::Rails::SidekiqCompat

  def setup
    super
    configure_zs(sidekiq_compat: true)
    ZStrawberries::Rails.sidekiq_compat!
  end

  def teardown
    Compat.route_if = nil
    super
  end

  def last_body
    JSON.parse(server.job_requests.last.fetch(:body))
  end

  test "runs against #{defined?(Sidekiq::FAKE) ? "a minimal fake Sidekiq" : "Sidekiq #{Sidekiq::VERSION}"}" do
    assert Compat.installed?
  end

  test "perform_async enqueues a sidekiq job with class and args as JSON" do
    jid = LegacyWorker.perform_async(1, "two")

    body = last_body
    assert_equal "legacy", body["queue"]
    assert_equal "webhook", body["handler"]
    assert_equal "sidekiq:#{jid}", body["idempotencyKey"]
    payload = body["payload"]
    assert_equal "sidekiq", payload["kind"]
    assert_equal "LegacyWorker", payload["job_class"]
    assert_equal [1, "two"], JSON.parse(payload["args"])
    assert_equal jid, payload["jid"]
    assert_equal "crm", payload["service"]
    assert_equal ZStrawberriesTestHelpers::PERFORM_URL, payload["url"]
    refute body.key?("runAt")
  end

  test "perform_in and perform_at send runAt" do
    LegacyWorker.perform_in(600, 1, 2)
    assert_in_delta (Time.now.to_f + 600) * 1000, last_body["runAt"], 2000

    at = Time.now + 3600
    LegacyWorker.perform_at(at, 1, 2)
    assert_in_delta at.to_f * 1000, last_body["runAt"], 2000
  end

  test "set(queue:) changes the queue" do
    LegacyWorker.set(queue: "urgent").perform_async(1, 2)
    assert_equal "urgent", last_body["queue"]
  end

  test "Sidekiq::Worker classes default to the default queue" do
    NoRetryWorker.perform_async
    assert_equal "default", last_body["queue"]
    assert_equal "NoRetryWorker", last_body["payload"]["job_class"]
  end

  test "a pull queue gets the sidekiq handler" do
    configure_zs(sidekiq_compat: true, pull_queues: "legacy")
    LegacyWorker.perform_async(1, 2)
    assert_equal "sidekiq", last_body["handler"]
    refute last_body["payload"].key?("url")
  end

  test "route_if keeps some jobs on Redis" do
    Compat.route_if = ->(item) { item["queue"] != "legacy" }
    assert_raises(StandardError) { LegacyWorker.perform_async(1, 2) }
    assert_empty server.job_requests
    NoRetryWorker.perform_async
    assert_equal 1, server.job_requests.size
  end

  test "the runner performs a sidekiq payload with klass.new.perform(*args)" do
    LegacyWorker.perform_async(3, "four")
    job = server.jobs.values.last
    result = ZStrawberries::Rails::Runner.new.call(job["payload"], job_id: job["id"])

    assert result.success?
    entry = JobLog.entries.sole
    assert_equal [3, "four"], entry[:args]
    assert_equal job["payload"]["jid"], entry[:jid]
  end

  test "sidekiq_options retry: false fails at once" do
    NoRetryWorker.perform_async
    result = ZStrawberries::Rails::Runner.new.call(server.jobs.values.last["payload"])
    assert_equal "RuntimeError", result.failure["error_class"]
    assert_equal false, result.failure["retry"]
  end

  test "a class that is not a Sidekiq job is refused" do
    payload = ZStrawberries::Rails::Payload.sidekiq(job_class: "Kernel", args: [])
    result = ZStrawberries::Rails::Runner.new.call(payload)
    assert_equal "ZStrawberries::Rails::InvalidPayloadError", result.failure["error_class"]
    assert_equal false, result.failure["retry"]
  end

  test "an enqueue error surfaces to the caller" do
    server.api_key = "another-key"
    assert_raises(ActiveJob::EnqueueError) { LegacyWorker.perform_async(1, 2) }
  end
end
