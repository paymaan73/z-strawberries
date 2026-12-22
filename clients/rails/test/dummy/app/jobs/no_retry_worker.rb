# frozen_string_literal: true

class NoRetryWorker
  include Sidekiq::Worker

  sidekiq_options retry: false

  def perform
    raise "no retry"
  end
end
