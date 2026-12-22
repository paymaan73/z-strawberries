# frozen_string_literal: true

class LegacyWorker
  include Sidekiq::Job

  sidekiq_options queue: "legacy", zs_service: "crm"

  def perform(first, second)
    JobLog.record(self.class.name, [first, second], jid: jid)
  end
end
