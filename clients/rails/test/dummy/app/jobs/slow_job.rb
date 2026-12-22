# frozen_string_literal: true

# Runs until released by the test (JobLog.release!) or for at most `seconds`.
class SlowJob < ApplicationJob
  def perform(seconds)
    JobLog.record(self.class.name, [seconds], phase: "started")
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
    sleep 0.02 until JobLog.released? || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    JobLog.record(self.class.name, [seconds], phase: "finished")
  end
end
