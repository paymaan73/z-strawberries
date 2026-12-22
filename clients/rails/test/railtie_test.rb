# frozen_string_literal: true

require "test_helper"

class RailtieTest < ActiveSupport::TestCase
  test "the perform endpoint is mounted at /z_strawberries/perform" do
    mount = Rails.application.routes.routes.find { |r| r.path.spec.to_s == "/z_strawberries" }
    assert mount, "the engine is not mounted"
    assert_equal ZStrawberries::Rails::Engine, mount.app.app
    route = ZStrawberries::Rails::Engine.routes.recognize_path("/perform", method: :post)
    assert_equal({ controller: "z_strawberries/rails/perform", action: "create" }, route)
  end

  test "ActiveJob classes get zs_service and zs_permanent" do
    assert_respond_to ApplicationJob, :zs_service
    assert_nil RecordingJob.zs_service_name
    assert_equal "urmcore", ServiceJob.zs_service_name
    assert_equal [ArgumentError, "KeyError"], ServiceJob.zs_permanent_exceptions
    assert_empty RecordingJob.zs_permanent_exceptions
  end

  test "zs_permanent is inherited and extended by subclasses" do
    parent = Class.new(ApplicationJob) { zs_permanent IOError }
    child = Class.new(parent) { zs_permanent KeyError }
    assert_equal [IOError], parent.zs_permanent_exceptions
    assert_equal [IOError, KeyError], child.zs_permanent_exceptions
  end

  test "the rake tasks are defined" do
    require "rake"
    Rails.application.load_tasks unless Rake::Task.task_defined?("z_strawberries:check")
    %w[z_strawberries:work z_strawberries:check z_strawberries:queues:sync z_strawberries:schedules:sync
       z_strawberries:sidekiq:migrate].each do |name|
      assert Rake::Task.task_defined?(name), name
    end
  end
end
