# frozen_string_literal: true

require "digest"
require "active_support/core_ext/digest/uuid"
require "z_strawberries/rails/yaml_file"

module ZStrawberries
  module Rails
    # z_strawberries:schedules:sync. Imports the recurring jobs of sidekiq-scheduler
    # (config/sidekiq.yml, :scheduler: :schedule: or :schedule:) and sidekiq-cron
    # (config/schedule.yml) as z-strawberries recurring jobs.
    #
    # Each schedule is one recurring job with the idempotency key "schedule:<name>" and the
    # payload fields schedule (the name), description and schedule_digest (a hash of what
    # the job runs). A sync compares every schedule with the server:
    #   create      no job with the key yet
    #   reschedule  only the timing changed (POST /jobs/{id}/reschedule)
    #   replace     class, args, queue or URL changed (the job is deleted and enqueued again)
    #   remove      the schedule is disabled and its job exists (deleted)
    #   unchanged   nothing to do
    # Jobs whose schedule is no longer in the files are reported as orphaned and deleted
    # only with prune.
    class ScheduleSync
      KEY_PREFIX = "schedule:"
      UUID_NAMESPACE = "6ba7b811-9dad-11d1-80b4-00c04fd430c8" # RFC 4122 URL namespace
      DURATION_UNITS = { "ms" => 0.001, "s" => 1, "m" => 60, "h" => 3600, "d" => 86_400, "w" => 604_800,
                         "y" => 31_536_000 }.freeze
      CRON_FIELD = %r{\A[\d*,/\-?LW#A-Za-z]+\z}
      TIME_ZONE = %r{\A(?:UTC|GMT|[A-Za-z][A-Za-z_+-]*(?:/[A-Za-z0-9_+-]+)+)\z}

      Entry = Struct.new(:name, :class_name, :queue, :args, :cron, :time_zone, :every_seconds,
                         :description, :enabled, :source, :problem, keyword_init: true)
      Action = Struct.new(:name, :action, :detail, :job_id, keyword_init: true)

      attr_reader :paths

      def initialize(config: ZStrawberries::Rails.config, client: ZStrawberries::Rails.client,
                     root: default_root, paths: nil, dry_run: false, prune: false)
        @config = config
        @client = client
        @root = root.to_s
        @paths = paths ? Array(paths) : default_paths
        @dry_run = dry_run
        @prune = prune
        @enqueuer = Enqueuer.new(config: config, client: client)
      end

      def entries
        @entries ||= paths.flat_map { |path| parse_file(path) }
      end

      # Compares the schedules with the server and, unless dry_run, applies the difference.
      # Answers one Action per schedule (and per orphaned job).
      def call
        existing = scheduled_jobs
        actions = entries.map { |entry| sync(entry, existing.delete(KEY_PREFIX + entry.name)) }
        actions + existing.map { |key, job| orphan(key, job) }
      end

      # Reads one file; answers its entries. Malformed entries carry a problem.
      def parse_file(path)
        file = File.expand_path(path, @root)
        data = YAMLFile.load(file)
        schedules_in(data).map { |name, spec| entry(name.to_s, spec, path.to_s) }
      end

      # The seconds of a sidekiq-scheduler "every": "30s", "1h", "2h30m", "1d", 90.
      def self.duration(value)
        value = value.first if value.is_a?(Array)
        return Integer(value) if value.is_a?(Numeric)

        text = value.to_s.strip.downcase.delete(" ")
        return Integer(text) if text.match?(/\A\d+\z/)

        parts = text.scan(/(\d+(?:\.\d+)?)(ms|s|m|h|d|w|y)/)
        raise ArgumentError, "unknown duration #{value.inspect}" if parts.empty? || parts.map(&:join).join != text

        seconds = parts.sum { |amount, unit| amount.to_f * DURATION_UNITS.fetch(unit) }.floor
        raise ArgumentError, "duration #{value.inspect} is shorter than a second" if seconds < 1

        seconds
      end

      # [cron, time zone] from "0 9 * * *", "0 9 * * * Europe/Berlin" or a 6-field
      # sidekiq-scheduler line with seconds ("0 0 9 * * *", seconds must be 0).
      def self.cron(value)
        value = value.first if value.is_a?(Array)
        fields = value.to_s.split
        zone = fields.size > 5 && fields.last.match?(TIME_ZONE) ? fields.pop : nil
        if fields.size == 6
          unless fields.first == "0"
            raise ArgumentError,
                  "cron #{value.inspect} runs at second #{fields.first}; only whole minutes are supported"
          end

          fields.shift
        end
        raise ArgumentError, "cron #{value.inspect} is not a 5-field cron line" unless fields.size == 5 && fields.all? do |f|
          f.match?(CRON_FIELD)
        end

        [fields.join(" "), zone]
      end

      private

      def schedules_in(data)
        schedules = if data["scheduler"].is_a?(Hash) && data["scheduler"]["schedule"].is_a?(Hash)
                      data["scheduler"]["schedule"]
                    elsif data["schedule"].is_a?(Hash)
                      data["schedule"]
                    elsif data.is_a?(Hash) && data[env].is_a?(Hash) && schedule_hash?(data[env])
                      data[env]
                    else
                      data
                    end
        return schedules.to_h { |spec| [spec["name"], spec] } if schedules.is_a?(Array)

        schedules.select { |_, spec| spec.is_a?(Hash) }
      end

      def schedule_hash?(hash)
        hash.values.all? { |spec| spec.is_a?(Hash) && (spec.key?("class") || spec.key?("cron") || spec.key?("every")) }
      end

      def entry(name, spec, source)
        result = Entry.new(name: name, class_name: (spec["class"] || spec["klass"] || name.camelize).to_s,
                           queue: spec["queue"]&.to_s, args: arguments(spec["args"]),
                           description: spec["description"]&.to_s, enabled: enabled?(spec), source: source)
        timing(result, spec)
        result
      rescue ArgumentError => e
        result.problem = e.message
        result
      end

      def timing(entry, spec)
        if spec["cron"]
          entry.cron, zone = self.class.cron(spec["cron"])
          entry.time_zone = (spec["time_zone"] || spec["timezone"] || zone)&.to_s
        elsif spec["every"]
          entry.every_seconds = self.class.duration(spec["every"])
        elsif spec["at"] || spec["in"] || spec["interval"]
          entry.problem = "one-off schedules (at, in) are not imported; enqueue them with wait_until"
        else
          entry.problem = "no cron or every"
        end
      end

      def arguments(args)
        case args
        when nil then []
        when Array then args
        else [args]
        end
      end

      def enabled?(spec)
        return false if spec["enabled"] == false || spec["enabled"].to_s == "false"
        return false if spec["status"].to_s.downcase == "disabled"

        true
      end

      def sync(entry, job)
        return Action.new(name: entry.name, action: "skipped", detail: entry.problem) if entry.problem
        return remove(entry, job) unless entry.enabled

        desired = request(entry)
        return create(entry, desired) if job.nil?
        return replace(entry, job, desired) if what_changed?(job, desired)
        return reschedule(entry, job, desired) if timing_changed?(job, desired)

        Action.new(name: entry.name, action: "unchanged", job_id: job["id"])
      rescue UnknownJobError, ConfigurationError, HTTPError, ConnectionError, ::ActiveJob::EnqueueError => e
        Action.new(name: entry.name, action: "failed", detail: e.message)
      end

      def create(entry, desired)
        job = @dry_run ? {} : @client.enqueue(desired)
        if !@dry_run && what_changed?(job, desired)
          # Another job holds the key (one the listing did not show): replace it.
          return replace(entry, job, desired)
        end

        Action.new(name: entry.name, action: "create", detail: describe(desired), job_id: job["id"])
      end

      def replace(entry, job, desired)
        unless @dry_run
          @client.delete_job(job["id"])
          job = @client.enqueue(desired)
        end
        Action.new(name: entry.name, action: "replace", detail: describe(desired), job_id: job["id"])
      end

      def reschedule(entry, job, desired)
        @client.reschedule(job["id"], timing_of(desired)) unless @dry_run
        Action.new(name: entry.name, action: "reschedule",
                   detail: "#{describe(job.transform_keys(&:to_sym))} -> #{describe(desired)}", job_id: job["id"])
      end

      def remove(entry, job)
        return Action.new(name: entry.name, action: "unchanged", detail: "disabled") if job.nil?

        @client.delete_job(job["id"]) unless @dry_run
        Action.new(name: entry.name, action: "remove", detail: "disabled", job_id: job["id"])
      end

      def orphan(key, job)
        name = key.delete_prefix(KEY_PREFIX)
        if @prune
          @client.delete_job(job["id"]) unless @dry_run
          Action.new(name: name, action: "remove", detail: "no longer in the schedule files", job_id: job["id"])
        else
          Action.new(name: name, action: "orphaned", detail: "not in the schedule files (delete with PRUNE=1)",
                     job_id: job["id"])
        end
      end

      def request(entry)
        payload, queue = job_payload(entry)
        body = @enqueuer.request_body(queue: queue, payload: payload)
        payload = body[:payload]
        payload["schedule"] = entry.name
        payload["schedule_key"] = KEY_PREFIX + entry.name
        payload["description"] = entry.description if entry.description.present?
        payload["schedule_digest"] = Digest::SHA256.hexdigest(JSON.generate([body[:queue], body[:handler], payload.sort]))[0, 16]
        body[:idempotencyKey] = KEY_PREFIX + entry.name
        if entry.cron
          body[:cron] = entry.cron
          body[:timeZone] = entry.time_zone if entry.time_zone.present?
        else
          body[:everySeconds] = entry.every_seconds
        end
        body
      end

      def job_payload(entry)
        klass = entry.class_name.safe_constantize
        raise UnknownJobError, "unknown class #{entry.class_name}" if klass.nil?

        if klass.is_a?(Class) && klass < ::ActiveJob::Base
          active_job_payload(klass, entry)
        elsif SidekiqCompat.job_class?(klass)
          queue = entry.queue.presence || klass.get_sidekiq_options["queue"].presence || "default"
          [Payload.sidekiq(job_class: klass.name, args: entry.args, service: klass.get_sidekiq_options["zs_service"]), queue]
        else
          raise UnknownJobError, "#{entry.class_name} is neither an ActiveJob job nor a Sidekiq job"
        end
      end

      # The job's serialization without what changes between two syncs, and with a job id
      # derived from the schedule name (each run gets its own id when it runs).
      def active_job_payload(klass, entry)
        job = klass.new(*entry.args)
        job.queue_name = entry.queue if entry.queue.present?
        data = job.serialize.except("enqueued_at", "scheduled_at", "provider_job_id")
        data["job_id"] = Digest::UUID.uuid_v5(UUID_NAMESPACE, "z-strawberries:#{KEY_PREFIX}#{entry.name}")
        service = klass.respond_to?(:zs_service_name) ? klass.zs_service_name : nil
        [Payload.active_job(job_class: klass.name, job_data: data, service: service), job.queue_name]
      end

      def what_changed?(job, desired)
        job["queue"] != desired[:queue] || job["handler"] != desired[:handler] ||
          job.dig("payload", "schedule_digest") != desired[:payload]["schedule_digest"] ||
          job.dig("payload", "description") != desired[:payload]["description"]
      end

      def timing_changed?(job, desired)
        zone = ->(z) { z.presence && z != "UTC" ? z : nil }
        job["cron"] != desired[:cron] || job["everySeconds"] != desired[:everySeconds] ||
          zone.call(job["timeZone"]) != zone.call(desired[:timeZone])
      end

      def timing_of(desired)
        desired.slice(:cron, :timeZone, :everySeconds)
      end

      def describe(body)
        timing = body[:cron] ? "cron #{body[:cron]}#{" #{body[:timeZone]}" if body[:timeZone]}" : "every #{body[:everySeconds]} s"
        "#{body.dig(:payload, "job_class") || body[:handler]} on #{body[:queue]}, #{timing}"
      end

      # The project's recurring jobs made by this task, by idempotency key.
      def scheduled_jobs
        jobs = {}
        offset = 0
        loop do
          page = Array(@client.jobs(status: "Scheduled", q: KEY_PREFIX, limit: 500, offset: offset))
          page.each do |job|
            key = job["idempotencyKey"].to_s
            jobs[key] = job if key.start_with?(KEY_PREFIX)
          end
          break if page.size < 500

          offset += page.size
        end
        jobs
      end

      def default_paths
        candidates = [@config.schedule_path, @config.sidekiq_config_path, "config/schedule.yml"].compact.uniq
        return [@config.schedule_path] if @config.schedule_path

        candidates.select do |path|
          file = File.expand_path(path, @root)
          File.file?(file) && schedule_file?(file)
        end
      end

      def schedule_file?(file)
        data = YAMLFile.load(file)
        data.is_a?(Hash) && (data.dig("scheduler", "schedule").is_a?(Hash) || data["schedule"].is_a?(Hash) ||
          !data.key?("queues"))
      end

      def env
        defined?(::Rails.env) ? ::Rails.env.to_s : ENV.fetch("RAILS_ENV", "development")
      end

      def default_root
        defined?(::Rails.root) && ::Rails.root ? ::Rails.root : Dir.pwd
      end
    end
  end
end
