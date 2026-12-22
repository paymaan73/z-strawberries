# frozen_string_literal: true

class DynamicQueueJob < ApplicationJob
  queue_as { arguments.first }

  def perform(*); end
end
