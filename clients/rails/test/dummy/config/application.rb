# frozen_string_literal: true

require "rails"
require "action_controller/railtie"
require "active_job/railtie"
require "z_strawberries/rails"
require_relative "../lib/job_log"

module Dummy
  class Application < Rails::Application
    config.root = File.expand_path("..", __dir__)
    config.load_defaults "#{Rails::VERSION::MAJOR}.#{Rails::VERSION::MINOR}"
    config.eager_load = false
    config.api_only = true
    config.secret_key_base = "0" * 64
    config.hosts.clear
    config.logger = Logger.new(nil)
    config.active_job.queue_adapter = :z_strawberries
  end
end
