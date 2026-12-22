# frozen_string_literal: true

class PermanentJob < ApplicationJob
  class Declined < ZStrawberries::Rails::PermanentError; end

  def perform
    raise Declined, "card declined"
  end
end
