# frozen_string_literal: true

require "active_support/concern"
require "active_support/core_ext/class/attribute"

module ZStrawberries
  module Rails
    # Class macros for ActiveJob classes, included into ActiveJob::Base by the railtie.
    #
    #   class SyncOrderJob < ApplicationJob
    #     zs_service "urmcore"                # circuit key: service:urmcore
    #     zs_permanent ActiveRecord::RecordNotFound, "Billing::CardDeclined"
    #   end
    module JobExtensions
      extend ActiveSupport::Concern

      included do
        class_attribute :zs_service_name, instance_accessor: false, instance_predicate: false
        class_attribute :zs_permanent_exceptions, instance_accessor: false, instance_predicate: false,
                                                  default: [].freeze
      end

      class_methods do
        # The upstream service the job depends on. The server keys the job's circuit by it
        # and holds the job while that circuit is open.
        def zs_service(name = nil)
          self.zs_service_name = name.to_s.presence unless name.nil?
          zs_service_name
        end

        # Errors (classes or class names) that fail the job at once: the server makes no
        # further attempt. Subclasses inherit and can add to the list.
        def zs_permanent(*exceptions)
          self.zs_permanent_exceptions = (zs_permanent_exceptions + exceptions.flatten).uniq.freeze
        end
      end
    end
  end
end
