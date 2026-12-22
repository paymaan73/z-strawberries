# frozen_string_literal: true

require "rake_test_helper"
require "z_strawberries/rails/queue_sync"

class QueueSyncTest < ActiveSupport::TestCase
  include RakeTestHelper

  def queues
    server.projects["shop"]["queues"]
  end

  def put_requests
    server.requests.select { |r| r[:method] == "PUT" }
  end

  test "the app's queues come from sidekiq.yml, job classes, Sidekiq workers and pull_queues" do
    configure_zs(pull_queues: "exports")
    names = ZStrawberries::Rails::QueueSync.new(extra: ["extra"]).queue_names

    %w[critical default mailers].each { |name| assert_includes names, name } # sidekiq.yml
    assert_includes names, "reports" # ReportJob queue_as
    assert_includes names, "legacy"  # LegacyWorker sidekiq_options
    assert_includes names, "exports" # pull_queues
    assert_includes names, "extra"
    assert_equal names.uniq.sort, names
  end

  test "adds the missing queues and keeps the existing ones with their settings" do
    configure_zs(pull_queues: "reports", queue_defaults: { maxAttempts: 10 })
    result = ZStrawberries::Rails::QueueSync.new.call

    assert result.applied
    assert_equal({ "name" => "default", "partitions" => 2, "maxAttempts" => 5 }, queues.first)
    assert_includes result.unchanged, "default"
    assert_includes result.created, "critical"
    reports = queues.find { |q| q["name"] == "reports" }
    assert_equal({ "maxAttempts" => 10, "name" => "reports", "external" => true }, reports)
    assert_equal({ "maxAttempts" => 10, "name" => "critical" }, queues.find { |q| q["name"] == "critical" })
    assert_equal 1, put_requests.size
    assert_includes result.skipped.map(&:first), "DynamicQueueJob"
  end

  test "never removes a queue the app does not use" do
    server.projects["shop"]["queues"] << { "name" => "only_on_server", "partitions" => 4 }
    ZStrawberries::Rails::QueueSync.new.call
    assert_equal({ "name" => "only_on_server", "partitions" => 4 }, queues.find { |q| q["name"] == "only_on_server" })
  end

  test "an existing pull queue is made external" do
    configure_zs(pull_queues: "default")
    result = ZStrawberries::Rails::QueueSync.new.call
    assert_equal ["default"], result.updated
    assert_equal true, queues.first["external"]
    assert_equal 5, queues.first["maxAttempts"]
  end

  test "a second sync changes nothing" do
    ZStrawberries::Rails::QueueSync.new.call
    result = ZStrawberries::Rails::QueueSync.new.call
    assert_empty result.created
    refute result.applied
    assert_equal 1, put_requests.size
  end

  test "a dry run only reports" do
    result = ZStrawberries::Rails::QueueSync.new(dry_run: true).call
    refute_empty result.created
    assert_empty put_requests
    assert_equal(["default"], queues.map { |q| q["name"] })
  end

  test "the default project is refused" do
    configure_zs(project: nil)
    assert_raises(ZStrawberries::Rails::ConfigurationError) { ZStrawberries::Rails::QueueSync.new.call }
  end

  test "rake z_strawberries:queues:sync with DRY_RUN and QUEUES" do
    out, = run_task("z_strawberries:queues:sync", env: { "DRY_RUN" => "1", "QUEUES" => "from_env" })
    assert_match(/Project shop \(dry run\):/, out)
    assert_match(/would create  from_env/, out)
    assert_match(/unchanged default/, out)
    assert_empty put_requests

    out, = run_task("z_strawberries:queues:sync")
    assert_match(/  create  critical/, out)
    assert_equal 1, put_requests.size
  end

  test "rake z_strawberries:queues:sync[dry_run]" do
    out, = run_task("z_strawberries:queues:sync", "dry_run")
    assert_match(/dry run/, out)
    assert_empty put_requests
  end
end
