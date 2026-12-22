# frozen_string_literal: true

# A plain Sidekiq worker; with sidekiq_compat it runs on z-strawberries unchanged.
class LegacyExportWorker
  include Sidekiq::Job

  sidekiq_options queue: "imports", zs_service: "s3"

  def perform(export_id)
    Export.find(export_id).run!
  end
end
