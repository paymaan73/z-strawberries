# frozen_string_literal: true

require_relative "lib/z_strawberries/rails/version"

Gem::Specification.new do |spec|
  spec.name = "z_strawberries-rails"
  spec.version = ZStrawberries::Rails::VERSION
  spec.authors = ["z-strawberries"]
  spec.summary = "ActiveJob adapter, perform endpoint and pull worker for z-strawberries"
  spec.description = "Runs ActiveJob jobs (and, optionally, plain Sidekiq workers) on a " \
                     "z-strawberries server, in push mode (the server calls the app) or pull " \
                     "mode (workers lease jobs over HTTP)."
  spec.license = "MIT"
  spec.homepage = "https://github.com/paymaan73/z-strawberries/tree/main/clients/rails"
  spec.required_ruby_version = ">= 3.1"
  spec.metadata["rubygems_mfa_required"] = "true"

  spec.files = Dir["app/**/*", "config/**/*", "lib/**/*", "exe/*", "README.md"]
  spec.bindir = "exe"
  spec.executables = ["z_strawberries-worker"]
  spec.require_paths = ["lib"]

  spec.add_dependency "activejob", ">= 7.0", "< 9"
  spec.add_dependency "railties", ">= 7.0", "< 9"
end
