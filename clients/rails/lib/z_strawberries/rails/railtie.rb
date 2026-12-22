# frozen_string_literal: true

require "rails"

module ZStrawberries
  module Rails
    # The perform endpoint (push mode). Mounted at config.mount_path ("/z_strawberries")
    # unless that is nil; then mount it yourself:
    #   mount ZStrawberries::Rails::Engine => "/jobs/zs"
    class Engine < ::Rails::Engine
      isolate_namespace ZStrawberries::Rails
      engine_name "z_strawberries"

      initializer "z_strawberries.active_job" do
        ActiveSupport.on_load(:active_job) do
          include ZStrawberries::Rails::JobExtensions
        end
      end

      initializer "z_strawberries.routes" do |app|
        app.routes.prepend do
          path = ZStrawberries::Rails.config.mount_path
          mount ZStrawberries::Rails::Engine => path if path.present?
        end
      end

      config.after_initialize do
        ZStrawberries::Rails.reset_client!
        if ZStrawberries::Rails.config.sidekiq_compat
          require "sidekiq" unless defined?(::Sidekiq::Client)
          ZStrawberries::Rails::SidekiqCompat.install!
        end
      end

      rake_tasks do
        load File.expand_path("../../tasks/z_strawberries.rake", __dir__)
      end
    end
  end
end
