# frozen_string_literal: true

require "test_helper"

class AdapterTest < ActiveSupport::TestCase
  def last_body
    JSON.parse(server.job_requests.last.fetch(:body))
  end

  test "the app's adapter is z-strawberries" do
    assert_instance_of ActiveJob::QueueAdapters::ZStrawberriesAdapter, ActiveJob::Base.queue_adapter
  end

  test "perform_later enqueues a webhook job with the serialized job and string payload values" do
    job = RecordingJob.perform_later(42, "text", { "nested" => [1, nil] })

    body = last_body
    assert_equal "default", body["queue"]
    assert_equal "webhook", body["handler"]
    assert_equal job.job_id, body["idempotencyKey"]
    payload = body["payload"]
    assert(payload.values.all?(String), "payload values must be strings")
    assert_equal ZStrawberriesTestHelpers::PERFORM_URL, payload["url"]
    assert_equal "activejob", payload["kind"]
    assert_equal "RecordingJob", payload["job_class"]
    refute payload.key?("service")
    data = JSON.parse(payload["job"])
    assert_equal job.job_id, data["job_id"]
    assert_equal [42, "text", { "nested" => [1, nil] }], ActiveJob::Arguments.deserialize(data["arguments"])
    assert_equal server.jobs.keys.last, job.provider_job_id
  end

  test "requests carry the API key and the project" do
    RecordingJob.perform_later
    request = server.job_requests.last
    assert_equal "Bearer test-key", request[:headers]["authorization"]
    assert_equal "shop", request[:headers]["x-project"]
  end

  test "a pull queue gets the activejob handler and no url" do
    configure_zs(pull_queues: "reports")
    ReportJob.perform_later("weekly")

    body = last_body
    assert_equal "reports", body["queue"]
    assert_equal "activejob", body["handler"]
    refute body["payload"].key?("url")
  end

  test "pull as the default mode" do
    configure_zs(default_mode: :pull)
    RecordingJob.perform_later
    assert_equal "activejob", last_body["handler"]
  end

  test "enqueue_at sends runAt in milliseconds" do
    at = 2.hours.from_now
    RecordingJob.set(wait_until: at).perform_later

    assert_in_delta at.to_f * 1000, last_body["runAt"], 2
    assert_equal "Scheduled", server.jobs.values.last["status"]
  end

  test "a run time that has come is enqueued to run now" do
    RecordingJob.set(wait: 0).perform_later
    refute last_body.key?("runAt")
  end

  test "ActiveJob priority is inverted onto 0..9" do
    ReportJob.perform_later("x")
    assert_equal 8, last_body["priority"]

    RecordingJob.set(priority: 50).perform_later
    assert_equal 0, last_body["priority"]

    RecordingJob.perform_later
    refute last_body.key?("priority")
  end

  test "priority mappings direct, ignore and callable" do
    configure_zs(priority_mapping: :direct)
    ReportJob.perform_later("x")
    assert_equal 1, last_body["priority"]

    configure_zs(priority_mapping: :ignore)
    ReportJob.perform_later("x")
    refute last_body.key?("priority")

    configure_zs(priority_mapping: ->(p) { p * 3 })
    ReportJob.perform_later("x")
    assert_equal 3, last_body["priority"]
  end

  test "zs_service goes into the payload" do
    ServiceJob.perform_later("io")
    assert_equal "urmcore", last_body["payload"]["service"]
  end

  test "the same job enqueued twice is one server job; a retry gets its own key" do
    job = RecordingJob.new(1)
    adapter = ActiveJob::Base.queue_adapter
    first = adapter.enqueue(job)
    second = adapter.enqueue(job)
    assert_equal first, second
    assert_equal 1, server.jobs.size

    job.executions = 1
    retried = adapter.enqueue(job)
    refute_equal first, retried
    assert_equal "#{job.job_id}:1", last_body["idempotencyKey"]
  end

  test "a refused enqueue raises ActiveJob::EnqueueError" do
    server.api_key = "another-key"
    error = assert_raises(ActiveJob::EnqueueError) { ActiveJob::Base.queue_adapter.enqueue(RecordingJob.new) }
    assert_match(/401/, error.message)
  end

  test "an unreachable server raises ActiveJob::EnqueueError" do
    configure_zs(url: "http://127.0.0.1:1", open_timeout: 1)
    assert_raises(ActiveJob::EnqueueError) { ActiveJob::Base.queue_adapter.enqueue(RecordingJob.new) }
  end

  test "a push queue without perform_url is a configuration error" do
    configure_zs(perform_url: nil)
    assert_raises(ZStrawberries::Rails::ConfigurationError) { RecordingJob.perform_later }
  end

  test "enqueue_all enqueues each job and counts them" do
    skip "perform_all_later needs Rails 7.1" unless ActiveJob.respond_to?(:perform_all_later)

    jobs = [RecordingJob.new(1), RecordingJob.new(2).set(wait: 1.hour), ReportJob.new("x")]
    ActiveJob.perform_all_later(jobs)

    assert_equal 3, server.jobs.size
    assert(jobs.all?(&:successfully_enqueued?))
    assert(jobs.all? { |job| server.jobs.key?(job.provider_job_id) })
  end

  test "enqueue_all keeps going after a refused job" do
    skip "enqueue_all needs Rails 7.1" unless ActiveJob::Base.method_defined?(:successfully_enqueued?)

    jobs = [RecordingJob.new(1), RecordingJob.new(2)]
    server.api_key = "another-key"
    count = ActiveJob::Base.queue_adapter.enqueue_all(jobs)
    assert_equal 0, count
    assert(jobs.none?(&:successfully_enqueued?))
    assert_kind_of ActiveJob::EnqueueError, jobs.first.enqueue_error
  end

  test "enqueue_after_transaction_commit? and stopping?" do
    adapter = ActiveJob::Base.queue_adapter
    assert adapter.enqueue_after_transaction_commit?
    refute adapter.stopping?
    ZStrawberries::Rails.stopping = true
    assert adapter.stopping?
  end
end
