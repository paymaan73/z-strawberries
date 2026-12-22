# frozen_string_literal: true

module ZStrawberries
  module Rails
    # Opt-in: plain Sidekiq workers (include Sidekiq::Job or Sidekiq::Worker) enqueue on
    # z-strawberries instead of Redis. perform_async, perform_in, perform_at,
    # set(queue:, wait:).perform_async, perform_bulk and Sidekiq::Client.push all end in
    # Sidekiq::Client#raw_push after Sidekiq has normalized the item and run its client
    # middleware; that one method is replaced. Each item becomes a job of kind "sidekiq"
    # (class + args as JSON) that the perform endpoint and the pull worker run with
    # klass.new.perform(*args).
    #
    # Sidekiq's server middleware does not run on z-strawberries, and the retry, dead and
    # scheduled sets are not used: z-strawberries' queue retry policy applies instead
    # (sidekiq_options retry: false or 0 fails the job at once).
    module SidekiqCompat
      # Prepended to Sidekiq::Client.
      module ClientPatch
        private

        def raw_push(payloads)
          routed, kept = payloads.partition { |item| SidekiqCompat.routes?(item) }
          routed.each { |item| ZStrawberries::Rails.enqueuer.enqueue_sidekiq(item) }
          kept.empty? || super(kept)
        end
      end

      class << self
        def install!
          unless defined?(::Sidekiq::Client)
            raise ConfigurationError, "Sidekiq is not loaded: require \"sidekiq\" before sidekiq_compat!"
          end
          return if installed?

          ::Sidekiq::Client.prepend(ClientPatch)
          ZStrawberries::Rails.logger.info("[z-strawberries] Sidekiq compatibility on: Sidekiq jobs enqueue on z-strawberries")
        end

        def installed?
          defined?(::Sidekiq::Client) && ::Sidekiq::Client.ancestors.include?(ClientPatch)
        end

        # Every push goes to z-strawberries while compatibility is on; a block can keep some
        # jobs on Redis during a gradual migration:
        #   ZStrawberries::Rails::SidekiqCompat.route_if = ->(item) { item["queue"] != "legacy" }
        attr_accessor :route_if

        def routes?(item)
          return false unless ZStrawberries::Rails.config.sidekiq_compat

          route_if.nil? || route_if.call(item) ? true : false
        end

        SUBCLASS = Module.instance_method(:<)
        private_constant :SUBCLASS

        # True for classes that include Sidekiq::Job (Sidekiq::Worker is the same module).
        # Module#< is called unbound: some classes (Enumerable ones) redefine include?.
        def job_class?(klass)
          return false unless klass.is_a?(Class)

          [defined?(::Sidekiq::Job) && ::Sidekiq::Job, defined?(::Sidekiq::Worker) && ::Sidekiq::Worker]
            .any? { |mod| mod.is_a?(Module) && SUBCLASS.bind_call(klass, mod) == true }
        end

        # Every loaded Sidekiq job class.
        def job_classes
          name = Module.instance_method(:name)
          ObjectSpace.each_object(Class).select { |klass| job_class?(klass) && name.bind_call(klass) }
        end
      end
    end
  end
end
