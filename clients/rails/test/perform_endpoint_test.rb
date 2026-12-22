# frozen_string_literal: true

require "test_helper"

require "rack/mock"

# Requests go through the whole Rails app (Rack::MockRequest), not an integration test:
# integration tests swap the queue adapter for ActiveJob's test adapter.
class PerformEndpointTest < ActiveSupport::TestCase
  PATH = "/z_strawberries/perform"
  SECRET = ZStrawberriesTestHelpers::SECRET

  attr_reader :response

  def post(path, params:, headers: {})
    env = { input: params }
    headers.each do |name, value|
      key = name.upcase.tr("-", "_")
      env[%w[CONTENT_TYPE].include?(key) ? key : "HTTP_#{key}"] = value
    end
    @response = Rack::MockRequest.new(Rails.application).post(path, env)
  end

  def assert_response(status)
    code = Rack::Utils::SYMBOL_TO_STATUS_CODE.fetch(status)
    assert_equal code, response.status, response.body
  end

  def deliver(job, secrets: [SECRET], timestamp: Time.now.to_i, content_type: "application/json", attempt: 1)
    body, headers = server.webhook_request(job, secrets: secrets, timestamp: timestamp, attempt: attempt)
    headers["Content-Type"] = content_type
    yield body, headers if block_given?
    post PATH, params: body, headers: headers
    response
  end

  def enqueued(job_class, *args)
    job_class.perform_later(*args)
    server.jobs.values.last
  end

  def failure
    JSON.parse(response.body)
  end

  test "runs the job and sets provider_job_id to the server's job id" do
    job = enqueued(RecordingJob, "a", 1)
    deliver(job)

    assert_response :ok
    entry = JobLog.entries.sole
    assert_equal ["a", 1], entry[:args]
    assert_equal job["id"], entry[:provider_job_id]
  end

  test "the body is parsed whatever its Content-Type" do
    deliver(enqueued(RecordingJob, "plain"), content_type: "text/plain")
    assert_response :ok
    assert_equal ["plain"], JobLog.entries.sole[:args]
  end

  test "an exception answers 500 with the contract's failure JSON" do
    deliver(enqueued(FailingJob, "x"))

    assert_response :internal_server_error
    assert_equal "RuntimeError", failure["error_class"]
    assert_equal "boom x", failure["error"]
    assert failure["retry"]
    assert_match %r{\Aapp/jobs/failing_job\.rb:\d+:in}, failure["backtrace"].first
    assert_operator failure["backtrace"].size, :<=, 50
    refute failure.key?("service")
  end

  test "backtrace_limit caps the frames" do
    configure_zs(backtrace_limit: 3)
    deliver(enqueued(FailingJob, "x"))
    assert_equal 3, failure["backtrace"].size
  end

  test "the job's service comes back in the body and in X-ZS-Service" do
    deliver(enqueued(ServiceJob, "io"))

    assert_response :internal_server_error
    assert_equal "IOError", failure["error_class"]
    assert_equal "urmcore", failure["service"]
    assert_equal "urmcore", (response.headers["x-zs-service"] || response.headers["X-ZS-Service"])
    assert failure["retry"]
  end

  test "zs_permanent errors, by class and by name, answer retry false" do
    deliver(enqueued(ServiceJob, "argument"))
    assert_equal false, failure["retry"]
    deliver(enqueued(ServiceJob, "key"))
    assert_equal "KeyError", failure["error_class"]
    assert_equal false, failure["retry"]
  end

  test "a PermanentError answers retry false" do
    deliver(enqueued(PermanentJob))
    assert_equal "PermanentJob::Declined", failure["error_class"]
    assert_equal false, failure["retry"]
  end

  test "config.permanent_exceptions answers retry false" do
    configure_zs(permanent_exceptions: ["RuntimeError"])
    deliver(enqueued(FailingJob, "x"))
    assert_equal false, failure["retry"]
  end

  test "retry_on re-enqueues through the adapter and the attempt succeeds" do
    job = enqueued(RetryingJob, 1)
    deliver(job)

    assert_response :ok
    retried = server.jobs.values.last
    refute_equal job["id"], retried["id"]
    assert_match(/:1\z/, retried["idempotencyKey"])
    deliver(retried)
    assert_response :ok
    assert_equal([1, 2], JobLog.entries.map { |e| e[:executions] })
  end

  test "an unknown job class is retried; a class that is not a job is not" do
    job = enqueued(RecordingJob)
    job["payload"] = job["payload"].merge("job_class" => "NoSuchJob")
    deliver(job)
    assert_equal "ZStrawberries::Rails::UnknownJobError", failure["error_class"]
    assert failure["retry"]

    job["payload"] = job["payload"].merge("job_class" => "String")
    deliver(job)
    assert_equal "ZStrawberries::Rails::InvalidPayloadError", failure["error_class"]
    assert_equal false, failure["retry"]
  end

  test "a rotated secret is accepted" do
    configure_zs(webhook_secrets: "whsec_new,#{SECRET}")
    deliver(enqueued(RecordingJob), secrets: [SECRET])
    assert_response :ok
    deliver(enqueued(RecordingJob), secrets: %w[whsec_new whsec_other])
    assert_response :ok
  end

  test "a missing signature is refused when a secret is set" do
    deliver(enqueued(RecordingJob), secrets: [])
    assert_response :unauthorized
    assert_equal "ZStrawberries::Rails::SignatureError", failure["error_class"]
    assert failure["retry"]
    assert_empty JobLog.entries
  end

  test "a stale timestamp is refused" do
    deliver(enqueued(RecordingJob), timestamp: Time.now.to_i - 301)
    assert_response :unauthorized
  end

  test "a tampered body is refused" do
    deliver(enqueued(RecordingJob, "a")) { |body| body.sub!("RecordingJob", "FailingJob") }
    assert_response :unauthorized
    assert_empty JobLog.entries
  end

  test "a wrong secret is refused" do
    deliver(enqueued(RecordingJob), secrets: ["whsec_wrong"])
    assert_response :unauthorized
  end

  test "without a secret, unsigned requests follow allow_unsigned_requests" do
    configure_zs(webhook_secrets: nil, allow_unsigned_requests: true)
    deliver(enqueued(RecordingJob), secrets: [])
    assert_response :ok

    configure_zs(webhook_secrets: nil, allow_unsigned_requests: false)
    deliver(enqueued(RecordingJob), secrets: [])
    assert_response :unauthorized
  end

  test "a body that is not JSON answers 400 with retry false" do
    timestamp = Time.now.to_i.to_s
    post PATH, params: "not json", headers: {
      "X-ZS-Timestamp" => timestamp, "X-ZS-Signature" => ZStrawberries::Rails::Signature.header([SECRET], timestamp, "not json")
    }
    assert_response :bad_request
    assert_equal false, failure["retry"]
  end

  test "a signed ping answers ok" do
    body = '{"kind":"ping"}'
    timestamp = Time.now.to_i.to_s
    post PATH, params: body, headers: {
      "X-ZS-Timestamp" => timestamp, "X-ZS-Signature" => ZStrawberries::Rails::Signature.header([SECRET], timestamp, body)
    }
    assert_response :ok
    assert_equal ZStrawberries::Rails::VERSION, JSON.parse(response.body)["version"]
  end

  test "a recurring job's run gets the run id as job id" do
    job = enqueued(RecordingJob)
    job["payload"] = job["payload"].merge("schedule" => "nightly")
    deliver(job)
    assert_equal job["id"], JobLog.entries.sole[:job_id]
  end
end
