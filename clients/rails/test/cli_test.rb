# frozen_string_literal: true

require "test_helper"
require "open3"
require "rbconfig"

class CLITest < ActiveSupport::TestCase
  ROOT = File.expand_path("..", __dir__)
  EXE = File.join(ROOT, "exe", "z_strawberries-worker")

  def env
    { "ZSTRAWBERRIES_URL" => server.url, "ZSTRAWBERRIES_API_KEY" => "test-key", "ZSTRAWBERRIES_PROJECT" => "shop",
      "RAILS_ENV" => "test" }
  end

  test "--help and --version" do
    out, status = Open3.capture2e(env, RbConfig.ruby, "-I#{ROOT}/lib", EXE, "--help")
    assert status.success?, out
    assert_match(/--queues LIST/, out)
    out, = Open3.capture2e(env, RbConfig.ruby, "-I#{ROOT}/lib", EXE, "--version")
    assert_equal "z_strawberries-rails #{ZStrawberries::Rails::VERSION}", out.strip
  end

  test "a missing app is a usage error" do
    out, status = Open3.capture2e(env, RbConfig.ruby, "-I#{ROOT}/lib", EXE, "--require", "/nonexistent.rb", "-q", "a")
    assert_equal 64, status.exitstatus
    assert_match(/does not exist/, out)
  end

  test "boots the app, runs leased jobs and stops on TERM" do
    job = RecordingJob.new("from the worker process")
    payload = ZStrawberries::Rails::Payload.active_job(job_class: "RecordingJob", job_data: job.serialize)
    added = server.add_job(queue: "reports", handler: "activejob", payload: payload)

    Open3.popen2e(env, RbConfig.ruby, "-I#{ROOT}/lib", EXE, "--require", "#{ROOT}/test/dummy/config/environment.rb",
                  "--queues", "reports", "--concurrency", "1", "--wait-seconds", "1") do |_in, output, thread|
      wait_until(timeout: 20, message: "the worker process to complete the job") do
        server.completions.include?(added["id"])
      end
      Process.kill("TERM", thread.pid)
      status = thread.value
      assert status.success?, output.read
    end
  end
end
