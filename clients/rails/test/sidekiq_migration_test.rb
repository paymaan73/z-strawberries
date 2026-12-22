# frozen_string_literal: true

require "rake_test_helper"
require "z_strawberries/rails/sidekiq_migration"

class SidekiqMigrationTest < ActiveSupport::TestCase
  include RakeTestHelper

  # Stands in for Sidekiq::JobRecord and Sidekiq::SortedEntry.
  Record = Struct.new(:item, :at, :deleted) do
    def delete
      self.deleted = true
    end
  end

  def wrapped(job, at: nil)
    item = { "class" => "Sidekiq::ActiveJob::Wrapper", "wrapped" => job.class.name, "queue" => job.queue_name,
             "args" => [job.serialize], "jid" => SecureRandom.hex(12) }
    Record.new(item, at)
  end

  def plain(args, queue: "legacy", at: nil)
    Record.new({ "class" => "LegacyWorker", "queue" => queue, "args" => args, "jid" => SecureRandom.hex(12) }, at)
  end

  def sources
    @sources ||= {
      "queue:default" => [wrapped(RecordingJob.new("queued"))],
      "queue:legacy" => [plain([1, 2])],
      "scheduled" => [wrapped(ReportJob.new("later"), at: Time.now + 3600), plain([3, 4], at: Time.now + 60)],
      "retry" => [plain([5, 6], queue: "default", at: Time.now + 30)]
    }
  end

  def migrate(**options)
    ZStrawberries::Rails::SidekiqMigration.new(sources: sources, **options).call
  end

  test "copies ActiveJob and plain Sidekiq jobs in this gem's format" do
    result = migrate
    assert_equal 5, result.copied
    assert_equal 0, result.failed

    jobs = server.jobs.values
    queued = jobs.find { |j| j["payload"]["job_class"] == "RecordingJob" }
    data = JSON.parse(queued["payload"]["job"])
    assert_equal ["activejob", "webhook", data["job_id"]],
                 [queued["payload"]["kind"], queued["handler"], queued["idempotencyKey"]]
    assert_equal ["queued"], ActiveJob::Arguments.deserialize(data["arguments"])

    report = jobs.find { |j| j["payload"]["job_class"] == "ReportJob" }
    assert_equal ["reports", "Scheduled", 8], report.values_at("queue", "status", "priority")

    legacy = jobs.select { |j| j["payload"]["kind"] == "sidekiq" }
    assert_equal [[1, 2], [3, 4], [5, 6]], legacy.map { |j| JSON.parse(j["payload"]["args"]) }.sort
    assert(legacy.all? { |j| j["idempotencyKey"] == "sidekiq:#{j["payload"]["jid"]}" })
    assert_equal(2, legacy.count { |j| j["runAt"] })
    assert(sources.values.flatten.none?(&:deleted))
  end

  test "copying again adds nothing" do
    migrate
    migrate
    assert_equal 5, server.jobs.size
  end

  test "delete removes each copied job from Sidekiq" do
    migrate(delete: true)
    assert(sources.values.flatten.all?(&:deleted))
  end

  test "a job the server refuses stays in Sidekiq" do
    server.api_key = "another-key"
    result = migrate(delete: true)
    assert_equal 5, result.failed
    assert(sources.values.flatten.none?(&:deleted))
  end

  test "queues limits the copy; a dry run copies nothing" do
    result = migrate(queues: ["legacy"], dry_run: true)
    assert_equal 2, result.copied
    assert_empty server.jobs
  end
end
