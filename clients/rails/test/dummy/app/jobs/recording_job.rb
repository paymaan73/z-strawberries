# frozen_string_literal: true

# Records its arguments and job id.
class RecordingJob < ApplicationJob
  def perform(*args)
    JobLog.record(self.class.name, args, job_id: job_id, provider_job_id: provider_job_id)
  end
end
