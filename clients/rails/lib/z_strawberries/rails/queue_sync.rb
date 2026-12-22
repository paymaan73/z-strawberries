# frozen_string_literal: true

require "z_strawberries/rails/yaml_file"

module ZStrawberries
  module Rails
    # z_strawberries:queues:sync. Creates on the server the queues the app uses: those of
    # config/sidekiq.yml (:queues:), the queue_as of the loaded ActiveJob classes, the
    # queues of Sidekiq workers, config.pull_queues and extra names. Reads the project with
    # GET /projects/{name} and writes it back with PUT, so the server's queues and their
    # settings stay as they are: queues are only added, never removed. Pull queues get
    # external: true.
    class QueueSync
      Result = Struct.new(:project, :created, :updated, :unchanged, :skipped, :applied, keyword_init: true)

      def initialize(config: ZStrawberries::Rails.config, client: ZStrawberries::Rails.client,
                     root: default_root, env: default_env, extra: [], dry_run: false)
        @config = config
        @client = client
        @root = root.to_s
        @env = env.to_s
        @extra = Array(extra)
        @dry_run = dry_run
        @skipped = []
      end

      # The queue names the app uses, sorted.
      def queue_names
        names = sidekiq_yml_queues + active_job_queues + sidekiq_worker_queues + @config.pull_queues + @extra
        names.map(&:to_s).map(&:strip).reject(&:empty?).uniq.sort
      end

      def call
        project = @client.project_name
        if project == "default"
          raise ConfigurationError,
                "the project \"default\" can not be changed (its queues come from the server); set ZSTRAWBERRIES_PROJECT"
        end

        current = Array(@client.project_info(project)["queues"])
        queues, result = merge(current, queue_names)
        result.project = project
        result.skipped = @skipped
        if !@dry_run && (result.created.any? || result.updated.any?)
          @client.update_project(project, { queues: queues })
          result.applied = true
        end
        result
      end

      # Existing queues first, unchanged except external: true for pull queues; then new ones.
      def merge(current, names)
        result = Result.new(created: [], updated: [], unchanged: [], applied: false)
        queues = current.map(&:dup)
        by_name = queues.to_h { |queue| [queue["name"], queue] }
        names.each do |name|
          queue = by_name[name]
          if queue.nil?
            queues << new_queue(name)
            result.created << name
          elsif @config.pull?(name) && queue["external"] != true
            queue["external"] = true
            result.updated << name
          else
            result.unchanged << name
          end
        end
        [queues, result]
      end

      private

      def new_queue(name)
        queue = @config.queue_defaults.transform_keys(&:to_s).merge("name" => name)
        queue["external"] = true if @config.pull?(name)
        queue
      end

      def sidekiq_yml_queues
        path = File.expand_path(@config.sidekiq_config_path.to_s, @root)
        return [] unless File.file?(path)

        data = YAMLFile.load(path)
        data = data.merge(data[@env]) if data[@env].is_a?(Hash)
        Array(data["queues"]).map { |entry| entry.is_a?(Array) ? entry.first : entry }
      end

      def active_job_queues
        eager_load!
        ::ActiveJob::Base.descendants.filter_map do |klass|
          next if klass.name.nil?

          name = klass.queue_name
          if name.is_a?(Proc)
            @skipped << [klass.name, "queue_as with a block: add its queues with QUEUES="]
            next
          end
          name
        end
      end

      def sidekiq_worker_queues
        return [] unless defined?(::Sidekiq)

        SidekiqCompat.job_classes.filter_map do |klass|
          klass.get_sidekiq_options["queue"] if klass.respond_to?(:get_sidekiq_options)
        end
      end

      def eager_load!
        ::Rails.application.eager_load! if defined?(::Rails.application) && ::Rails.application
      end

      def default_root
        defined?(::Rails.root) && ::Rails.root ? ::Rails.root : Dir.pwd
      end

      def default_env
        defined?(::Rails.env) ? ::Rails.env : ENV.fetch("RAILS_ENV", "development")
      end
    end
  end
end
