# frozen_string_literal: true

module ZStrawberries
  module Rails
    # Helpers of the rake tasks.
    module RakeSupport
      module_function

      def flag?(args, name)
        %w[1 true yes].include?(ENV.fetch(name.to_s.upcase, "").downcase) ||
          args.to_a.map(&:to_s).include?(name.to_s)
      end

      def list(value)
        value.to_s.split(",").map(&:strip).reject(&:empty?)
      end
    end
  end
end

namespace :z_strawberries do
  desc "Run a pull worker: QUEUES=a,b CONCURRENCY=5 (defaults: config.pull_queues, config.concurrency)"
  task work: :environment do
    support = ZStrawberries::Rails::RakeSupport
    queues = support.list(ENV.fetch("QUEUES", nil))
    worker = ZStrawberries::Rails::Worker.new(
      queues: queues.empty? ? ZStrawberries::Rails.config.pull_queues : queues,
      concurrency: ENV["CONCURRENCY"].presence
    )
    require "z_strawberries/rails/cli"
    ZStrawberries::Rails::CLI.run_worker(worker)
  end

  desc "Check the settings, the server, the API key and the perform endpoint"
  task check: :environment do
    require "z_strawberries/rails/check"
    abort("z_strawberries:check failed") unless ZStrawberries::Rails::Check.new.call
  end

  namespace :queues do
    desc "Create the app's queues on the server (adds, never removes). DRY_RUN=1, QUEUES=extra,names"
    task :sync, [:mode] => :environment do |_task, args|
      require "z_strawberries/rails/queue_sync"
      support = ZStrawberries::Rails::RakeSupport
      dry_run = support.flag?(args, :dry_run)
      sync = ZStrawberries::Rails::QueueSync.new(dry_run: dry_run, extra: support.list(ENV.fetch("QUEUES", nil)))
      result = sync.call
      prefix = dry_run ? "would " : ""
      puts "Project #{result.project}#{" (dry run)" if dry_run}:"
      result.created.each { |name| puts "  #{prefix}create  #{name}" }
      result.updated.each { |name| puts "  #{prefix}update  #{name} (external: true)" }
      result.unchanged.each { |name| puts "  unchanged #{name}" }
      result.skipped.each { |name, why| puts "  skipped #{name}: #{why}" }
      puts "  nothing to change" if result.created.empty? && result.updated.empty?
    end
  end

  namespace :schedules do
    desc "Import sidekiq-scheduler / sidekiq-cron schedules as recurring jobs. DRY_RUN=1, PRUNE=1, SCHEDULE=path"
    task :sync, [:mode] => :environment do |_task, args|
      require "z_strawberries/rails/schedule_sync"
      support = ZStrawberries::Rails::RakeSupport
      dry_run = support.flag?(args, :dry_run)
      paths = support.list(ENV.fetch("SCHEDULE", nil))
      sync = ZStrawberries::Rails::ScheduleSync.new(dry_run: dry_run, prune: support.flag?(args, :prune),
                                                    paths: paths.empty? ? nil : paths)
      if sync.paths.empty?
        puts "No schedule file (config/sidekiq.yml with :scheduler:, config/schedule.yml); nothing to sync. " \
             "Pass SCHEDULE=path for another file."
        next
      end

      puts "Schedules from #{sync.paths.join(", ")}#{" (dry run: nothing is changed)" if dry_run}:"
      actions = sync.call
      actions.each do |action|
        line = format("  %-11<action>s %-30<name>s", action: action.action, name: action.name)
        line += " #{action.detail}" if action.detail
        line += " [#{action.job_id}]" if action.job_id
        puts line
      end
      counts = actions.group_by(&:action).transform_values(&:size)
      puts "  #{counts.map { |action, n| "#{n} #{action}" }.join(", ")}" if counts.any?
      abort("Some schedules failed") if counts.key?("failed")
    end
  end

  namespace :sidekiq do
    desc "Copy the jobs waiting in Sidekiq (queues, scheduled, retry) to z-strawberries. " \
         "DRY_RUN=1, DELETE=1, QUEUES=a,b, SETS=queues,scheduled,retry"
    task :migrate, [:mode] => :environment do |_task, args|
      require "z_strawberries/rails/sidekiq_migration"
      support = ZStrawberries::Rails::RakeSupport
      dry_run = support.flag?(args, :dry_run)
      sets = support.list(ENV.fetch("SETS", nil))
      migration = ZStrawberries::Rails::SidekiqMigration.new(
        queues: support.list(ENV.fetch("QUEUES", nil)), dry_run: dry_run, delete: support.flag?(args, :delete),
        sets: sets.empty? ? ZStrawberries::Rails::SidekiqMigration::SETS : sets
      )
      result = migration.call
      verb = dry_run ? "would copy" : "copied"
      result.by_source.each { |source, count| puts format("  %-30<source>s %<verb>s %<count>d", source:, verb:, count:) }
      puts "#{verb.capitalize} #{result.copied} job(s), #{result.failed} failed#{" (dry run)" if dry_run}."
      abort("Some jobs could not be copied; run again to retry them") if result.failed.positive?
    end
  end
end
