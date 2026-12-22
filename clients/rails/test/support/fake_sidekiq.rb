# frozen_string_literal: true

require "json"
require "securerandom"

# The part of Sidekiq's client API the compatibility layer relies on, for runs without the
# sidekiq gem: Sidekiq::Job (= Sidekiq::Worker) with sidekiq_options, perform_async,
# perform_in, perform_at and set; Sidekiq::Client#push normalizes the item and calls
# raw_push, which (like Sidekiq without Redis) can not deliver.
module Sidekiq
  FAKE = true

  class NoRedis < StandardError; end

  class Client
    def self.push(item)
      new.push(item)
    end

    def push(item)
      normed = item.transform_keys(&:to_s)
      normed["class"] = normed["class"].to_s
      klass = Object.const_get(normed["class"])
      normed["queue"] ||= klass.get_sidekiq_options["queue"] || "default"
      normed["jid"] ||= SecureRandom.hex(12)
      normed["args"] = JSON.parse(JSON.generate(normed["args"] || []))
      raw_push([normed])
      normed["jid"]
    end

    private

    def raw_push(_payloads)
      raise NoRedis, "no Redis in this test"
    end
  end

  module Job
    def self.included(base)
      base.extend(ClassMethods)
      base.attr_accessor :jid
    end

    # Sidekiq::Job::Setter
    class Setter
      def initialize(klass, options)
        @klass = klass
        @options = options.transform_keys(&:to_s)
      end

      def perform_async(*args)
        Client.new.push(@options.merge("class" => @klass, "args" => args))
      end

      def perform_in(interval, *args)
        seconds = interval.to_f
        at = seconds < 1_000_000_000 ? Time.now.to_f + seconds : seconds
        Client.new.push(@options.merge("class" => @klass, "args" => args, "at" => at))
      end
      alias perform_at perform_in
    end

    module ClassMethods
      def sidekiq_options(options = nil)
        @sidekiq_options = get_sidekiq_options.merge(options.transform_keys(&:to_s)) if options
        get_sidekiq_options
      end

      def get_sidekiq_options
        @sidekiq_options || { "retry" => true, "queue" => "default" }
      end

      def set(options)
        Setter.new(self, options)
      end

      def perform_async(*args)
        set({}).perform_async(*args)
      end

      def perform_in(interval, *args)
        set({}).perform_in(interval, *args)
      end
      alias perform_at perform_in
    end
  end

  Worker = Job
end
