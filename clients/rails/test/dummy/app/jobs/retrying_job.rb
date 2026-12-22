# frozen_string_literal: true

class RetryingJob < ApplicationJob
  class Flaky < StandardError; end

  retry_on Flaky, wait: 0, attempts: 3

  def perform(fail_times)
    JobLog.record(self.class.name, [fail_times], executions: executions)
    raise Flaky, "flaky" if executions <= fail_times
  end
end
