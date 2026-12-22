# frozen_string_literal: true

class ReportJob < ApplicationJob
  queue_as :reports
  queue_with_priority 1

  def perform(name)
    JobLog.record(self.class.name, [name])
  end
end
