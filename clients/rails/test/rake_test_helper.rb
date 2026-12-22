# frozen_string_literal: true

require "test_helper"
require "rake"
require "tmpdir"

module RakeTestHelper
  def self.load_tasks
    return if @loaded

    Rails.application.load_tasks
    @loaded = true
  end

  def run_task(name, *args, env: {})
    RakeTestHelper.load_tasks
    task = Rake::Task[name]
    task.reenable
    previous = env.to_h { |key, _| [key, ENV.fetch(key, nil)] }
    env.each { |key, value| ENV[key] = value }
    out, err = capture_io { task.invoke(*args) }
    [out, err]
  ensure
    previous&.each { |key, value| ENV[key] = value }
  end
end
