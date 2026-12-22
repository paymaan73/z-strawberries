# frozen_string_literal: true

require "test_helper"

class WorkerTest < ActiveSupport::TestCase
  Payload = ZStrawberries::Rails::Payload

  def setup
    super
    configure_zs(pull_queues: "reports,legacy")
    @threads = []
  end

  def teardown
    @workers&.each { |worker| worker.stop(now: true) }
    JobLog.release!
    @threads.each { |thread| thread.join(5) }
    super
  end

  def start_worker(**options)
    worker = ZStrawberries::Rails::Worker.new(queues: %w[reports legacy], concurrency: 2, wait_seconds: 1,
                                              lease_seconds: 3, shutdown_timeout: 2, **options)
    (@workers ||= []) << worker
    @threads << Thread.new { worker.run }
    worker
  end

  def add_active_job(job)
    payload = Payload.active_job(job_class: job.class.name, job_data: job.serialize)
    server.add_job(queue: "reports", handler: Payload::ACTIVE_JOB, payload: payload)
  end

  def lease_requests
    server.requests.select { |r| r[:path] == "/workers/lease" }.map { |r| JSON.parse(r[:body]) }
  end

  test "leases a job, runs it and reports complete" do
    worker = start_worker(name: "test-worker")
    job = add_active_job(RecordingJob.new("pulled"))

    wait_until(message: "completion") { server.completions.include?(job["id"]) }
    entry = JobLog.entries.sole
    assert_equal ["pulled"], entry[:args]
    assert_equal job["id"], entry[:provider_job_id]
    lease = lease_requests.first
    assert_equal "test-worker", lease["worker"]
    assert_equal %w[reports legacy], lease["queues"]
    assert_equal 2, lease["max"]
    assert_equal 3, lease["leaseSeconds"]
    assert_equal 1, lease["waitSeconds"]
    assert_equal "test-worker", server.jobs[job["id"]]["worker"]
    assert_equal 0, worker.running_count
  end

  test "a failing job is reported with the contract's fields" do
    start_worker
    job = add_active_job(FailingJob.new("pulled"))

    wait_until(message: "failure") { server.failures.any? }
    failure = server.failures.sole
    assert_equal job["id"], failure["id"]
    assert_equal "RuntimeError", failure["error_class"]
    assert_equal "boom pulled", failure["error"]
    assert_equal true, failure["retry"]
    assert_match %r{\Aapp/jobs/failing_job\.rb}, failure["backtrace"].first
    assert failure["leaseToken"]
  end

  test "permanent errors and services are reported" do
    start_worker
    add_active_job(ServiceJob.new("argument"))

    wait_until(message: "failure") { server.failures.any? }
    assert_equal false, server.failures.sole["retry"]
    assert_equal "urmcore", server.failures.sole["service"]
  end

  test "runs sidekiq payloads" do
    start_worker
    payload = Payload.sidekiq(job_class: "LegacyWorker", args: [5, 6], jid: "abc123")
    job = server.add_job(queue: "legacy", handler: Payload::SIDEKIQ, payload: payload)

    wait_until(message: "completion") { server.completions.include?(job["id"]) }
    assert_equal({ job: "LegacyWorker", args: [5, 6], jid: "abc123" }, JobLog.entries.sole)
  end

  test "heartbeats keep the lease while a job runs" do
    start_worker
    job = add_active_job(SlowJob.new(10))

    wait_until(timeout: 4, message: "two heartbeats") { server.heartbeats.count(job["id"]) >= 2 }
    assert_empty server.completions
    JobLog.release!
    wait_until(message: "completion") { server.completions.include?(job["id"]) }
    assert_equal(%w[started finished], JobLog.entries.map { |e| e[:phase] })
  end

  test "stop: true interrupts the job and reports it failed without retry" do
    start_worker
    job = add_active_job(SlowJob.new(10))
    wait_until(message: "start") { JobLog.entries.any? }
    server.request_stop(job["id"])

    wait_until(timeout: 4, message: "stop failure") { server.failures.any? }
    failure = server.failures.sole
    assert_equal "ZStrawberries::Rails::JobStopped", failure["error_class"]
    assert_equal false, failure["retry"]
    assert_equal(["started"], JobLog.entries.map { |e| e[:phase] })
  end

  test "a lost lease interrupts the job and reports nothing" do
    worker = start_worker
    job = add_active_job(SlowJob.new(10))
    wait_until(message: "start") { JobLog.entries.any? }
    server.lose_lease(job["id"])

    wait_until(timeout: 4, message: "interrupt") { worker.running_count.zero? }
    assert_empty server.failures
    assert_empty server.completions
    assert_equal(["started"], JobLog.entries.map { |e| e[:phase] })
  end

  test "graceful shutdown lets running jobs finish" do
    worker = start_worker
    job = add_active_job(SlowJob.new(0.5))
    wait_until(message: "start") { JobLog.entries.any? }

    worker.stop
    assert ZStrawberries::Rails.stopping?
    assert ActiveJob::Base.queue_adapter.stopping?
    @threads.last.join(5)
    assert_includes server.completions, job["id"]
    assert_equal(%w[started finished], JobLog.entries.map { |e| e[:phase] })
  end

  test "jobs still running at the shutdown timeout are released for a retry" do
    worker = start_worker(shutdown_timeout: 0.3)
    job = add_active_job(SlowJob.new(10))
    wait_until(message: "start") { JobLog.entries.any? }

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    worker.stop
    @threads.last.join(5)
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 2
    assert_equal [job["id"]], server.releases
    assert_empty server.failures
    assert_equal "Released", server.jobs[job["id"]]["status"]
    assert_equal(["started"], JobLog.entries.map { |e| e[:phase] })
  end

  test "on a server without release a job still running at shutdown is failed for a retry" do
    server.release_supported = false
    worker = start_worker(shutdown_timeout: 0.3)
    job = add_active_job(SlowJob.new(10))
    wait_until(message: "start") { JobLog.entries.any? }

    worker.stop
    @threads.last.join(5)
    failure = server.failures.sole
    assert_equal job["id"], failure["id"]
    assert_equal "ZStrawberries::Rails::WorkerShutdown", failure["error_class"]
    assert_equal true, failure["retry"]
    assert_equal "RetryWaiting", server.jobs[job["id"]]["status"]
  end

  test "stop(now: true) does not wait for a long poll" do
    worker = start_worker(wait_seconds: 20)
    wait_until(message: "a lease request") { lease_requests.any? }

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    worker.stop
    worker.stop(now: true)
    @threads.last.join(5)
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 1.5
  end

  test "stop(now: true) releases running jobs at once" do
    worker = start_worker(shutdown_timeout: 30)
    job = add_active_job(SlowJob.new(10))
    wait_until(message: "start") { JobLog.entries.any? }

    worker.stop
    sleep 0.2
    assert @threads.last.alive?
    worker.stop(now: true)
    @threads.last.join(5)
    refute @threads.last.alive?
    assert_equal [job["id"]], server.releases
    assert_empty server.failures
  end

  test "a job leased by the poll in flight at stop is released unstarted" do
    worker = start_worker(wait_seconds: 2)
    wait_until(message: "a lease request") { lease_requests.any? }
    worker.stop
    job = add_active_job(RecordingJob.new("late"))

    @threads.last.join(5)
    refute @threads.last.alive?
    assert_equal [job["id"]], server.releases
    assert_empty server.failures
    assert_empty JobLog.entries
  end

  test "never runs more than concurrency jobs" do
    start_worker
    jobs = 3.times.map { add_active_job(SlowJob.new(10)) }
    wait_until(message: "two starts") { JobLog.entries.size == 2 }
    sleep 0.3
    assert_equal 2, JobLog.entries.size
    assert_equal "Enqueued", server.jobs[jobs.last["id"]]["status"]

    JobLog.release!
    wait_until(message: "all done") { server.completions.size == 3 }
  end

  test "a refused API key is retried with a backoff, not a crash" do
    server.api_key = "another-key"
    worker = start_worker
    wait_until(message: "a refused lease") { server.requests.any? }
    sleep 0.2
    assert @threads.last.alive?
    worker.stop
    @threads.last.join(5)
    refute @threads.last.alive?
  end

  test "needs queues and a positive concurrency" do
    assert_raises(ZStrawberries::Rails::ConfigurationError) { ZStrawberries::Rails::Worker.new(queues: []) }
    assert_raises(ZStrawberries::Rails::ConfigurationError) do
      ZStrawberries::Rails::Worker.new(queues: ["a"], concurrency: 0)
    end
  end
end
