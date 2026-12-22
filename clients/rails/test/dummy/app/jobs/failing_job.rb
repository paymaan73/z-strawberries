# frozen_string_literal: true

class FailingJob < ApplicationJob
  def perform(message)
    raise "boom #{message}"
  end
end
