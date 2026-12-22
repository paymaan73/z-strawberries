# frozen_string_literal: true

require "rake_test_helper"
require "z_strawberries/rails/schedule_sync"

class ScheduleSyncTest < ActiveSupport::TestCase
  include RakeTestHelper

  Sync = ZStrawberries::Rails::ScheduleSync

  def setup
    super
    @dir = Dir.mktmpdir("zs-schedules")
  end

  def teardown
    FileUtils.remove_entry(@dir)
    super
  end

  def write(name, yaml)
    path = File.join(@dir, name)
    File.write(path, yaml)
    path
  end

  def cron_file(cron: "*/5 * * * *", args: [1, 2], queue: "cron_queue")
    write("schedule.yml", <<~YAML)
      sync_crm:
        cron: "#{cron}"
        class: "LegacyWorker"
        queue: #{queue}
        args: #{args.to_json}
        description: "Push changes to the CRM"
      cleanup:
        cron: "0 4 * * * America/New_York"
        class: "RecordingJob"
        status: disabled
    YAML
  end

  def actions(sync)
    sync.call.to_h { |action| [action.name, action.action] }
  end

  def mutations
    server.requests.reject { |r| r[:method] == "GET" }.map { |r| [r[:method], r[:path]] }
  end

  test "durations" do
    assert_equal 30, Sync.duration("30s")
    assert_equal 300, Sync.duration("5m")
    assert_equal 9000, Sync.duration("2h30m")
    assert_equal 86_400, Sync.duration("1d")
    assert_equal 604_800, Sync.duration("1w")
    assert_equal 45, Sync.duration(45)
    assert_equal 3600, Sync.duration(["1h", { "first_in" => "1m" }])
    assert_raises(ArgumentError) { Sync.duration("soon") }
    assert_raises(ArgumentError) { Sync.duration("500ms") }
  end

  test "cron lines" do
    assert_equal ["0 9 * * 1-5", nil], Sync.cron("0 9 * * 1-5")
    assert_equal ["*/5 * * * *", nil], Sync.cron("*/5 * * * *")
    assert_equal ["0 9 * * *", "Europe/Berlin"], Sync.cron("0 9 * * * Europe/Berlin")
    assert_equal ["0 9 * * *", "America/Argentina/Buenos_Aires"], Sync.cron("0 9 * * * America/Argentina/Buenos_Aires")
    assert_equal ["0 9 * * *", "UTC"], Sync.cron("0 9 * * * UTC")
    assert_equal ["0 9 * * *", nil], Sync.cron("0 0 9 * * *")
    assert_equal ["0 9 * * MON", "Asia/Tehran"], Sync.cron("0 0 9 * * MON Asia/Tehran")
    assert_raises(ArgumentError) { Sync.cron("30 0 9 * * *") }
    assert_raises(ArgumentError) { Sync.cron("every day") }
  end

  test "reads sidekiq-scheduler entries from config/sidekiq.yml" do
    sync = Sync.new
    assert_equal ["config/sidekiq.yml"], sync.paths
    entries = sync.entries.index_by(&:name)

    nightly = entries["nightly_report"]
    assert_equal ["RecordingJob", "reports", ["nightly", 1], "0 3 * * *", "Nightly report"],
                 [nightly.class_name, nightly.queue, nightly.args, nightly.cron, nightly.description]
    assert_equal 300, entries["heartbeat"].every_seconds
    assert_equal [{ "kind" => "digest" }], entries["berlin_digest"].args
    assert_equal ["0 9 * * *", "Europe/Berlin"], [entries["berlin_digest"].cron, entries["berlin_digest"].time_zone]
    refute entries["paused_job"].enabled
    assert_match(/one-off/, entries["one_off"].problem)
  end

  test "first sync creates recurring jobs with the schedule's idempotency key" do
    result = actions(Sync.new)

    assert_equal({ "nightly_report" => "create", "heartbeat" => "create", "berlin_digest" => "create",
                   "paused_job" => "unchanged", "one_off" => "skipped" }, result)
    jobs = server.jobs.values.index_by { |job| job["idempotencyKey"] }
    nightly = jobs.fetch("schedule:nightly_report")
    assert_equal ["reports", "webhook", "0 3 * * *", "Scheduled"],
                 nightly.values_at("queue", "handler", "cron", "status")
    payload = nightly["payload"]
    assert_equal ["activejob", "RecordingJob", "nightly_report", "Nightly report"],
                 payload.values_at("kind", "job_class", "schedule", "description")
    assert_equal ["nightly", 1], JSON.parse(payload["job"])["arguments"]
    assert_equal 300, jobs.fetch("schedule:heartbeat")["everySeconds"]
    assert_equal "sidekiq", jobs.fetch("schedule:heartbeat")["payload"]["kind"]
    assert_equal "legacy", jobs.fetch("schedule:heartbeat")["queue"]
    assert_equal "Europe/Berlin", jobs.fetch("schedule:berlin_digest")["timeZone"]
  end

  test "a second sync is idempotent" do
    Sync.new.call
    count = server.job_requests.size
    result = actions(Sync.new)

    assert_equal %w[unchanged], result.values_at("nightly_report", "heartbeat", "berlin_digest").uniq
    assert_equal count, server.job_requests.size
    assert_equal 3, server.jobs.size
  end

  test "a changed timing is rescheduled, changed args replace the job" do
    Sync.new(paths: [cron_file]).call
    original = server.jobs.values.find { |job| job["idempotencyKey"] == "schedule:sync_crm" }

    assert_equal({ "sync_crm" => "reschedule", "cleanup" => "unchanged" },
                 actions(Sync.new(paths: [cron_file(cron: "0 * * * *")])))
    assert_equal "0 * * * *", server.jobs[original["id"]]["cron"]

    assert_equal({ "sync_crm" => "replace", "cleanup" => "unchanged" },
                 actions(Sync.new(paths: [cron_file(cron: "0 * * * *", args: [3])])))
    refute server.jobs.key?(original["id"])
    replaced = server.jobs.values.find { |job| job["idempotencyKey"] == "schedule:sync_crm" }
    assert_equal [3], JSON.parse(replaced["payload"]["args"])
  end

  test "a disabled schedule removes its job" do
    path = cron_file
    Sync.new(paths: [path]).call
    File.write(path, File.read(path).sub(%(class: "LegacyWorker"), %(class: "LegacyWorker"\n  enabled: false)))

    assert_equal "remove", actions(Sync.new(paths: [path]))["sync_crm"]
    assert_empty server.jobs
  end

  test "schedules gone from the files are reported, and deleted with prune" do
    Sync.new(paths: [cron_file]).call
    other = write("other.yml", "nightly:\n  every: 1h\n  class: RecordingJob\n")

    assert_equal "orphaned", actions(Sync.new(paths: [other]))["sync_crm"]
    assert_equal 2, server.jobs.size
    assert_equal "remove", actions(Sync.new(paths: [other], prune: true))["sync_crm"]
    assert_equal(["schedule:nightly"], server.jobs.values.map { |job| job["idempotencyKey"] })
  end

  test "a dry run changes nothing" do
    Sync.new(paths: [cron_file]).call
    before = mutations

    result = actions(Sync.new(paths: [cron_file(cron: "1 * * * *", args: [9])], dry_run: true, prune: true))
    assert_equal "replace", result["sync_crm"]
    assert_equal({ "nightly_report" => "create" }, actions(Sync.new(dry_run: true)).slice("nightly_report"))
    assert_equal before, mutations
  end

  test "an unknown class fails that schedule only" do
    path = write("bad.yml", "ghost:\n  cron: '* * * * *'\n  class: NoSuchJob\nok:\n  every: 10m\n  class: RecordingJob\n")
    assert_equal({ "ghost" => "failed", "ok" => "create" }, actions(Sync.new(paths: [path])))
  end

  test "pull queues get the pull handler" do
    configure_zs(pull_queues: "reports")
    Sync.new.call
    job = server.jobs.values.find { |j| j["idempotencyKey"] == "schedule:nightly_report" }
    assert_equal "activejob", job["handler"]
    refute job["payload"].key?("url")
  end

  test "rake z_strawberries:schedules:sync reports what it did" do
    out, = run_task("z_strawberries:schedules:sync", "dry_run")
    assert_match(/dry run: nothing is changed/, out)
    assert_match(/create +nightly_report +RecordingJob on reports, cron 0 3 \* \* \*/, out)
    assert_empty server.jobs

    out, = run_task("z_strawberries:schedules:sync", env: { "SCHEDULE" => cron_file })
    assert_match(/create +sync_crm/, out)
    assert_match(/1 create, 1 unchanged/, out)
  end
end
