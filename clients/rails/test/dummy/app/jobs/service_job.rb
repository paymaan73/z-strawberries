# frozen_string_literal: true

class ServiceJob < ApplicationJob
  zs_service "urmcore"
  zs_permanent ArgumentError, "KeyError"

  def perform(kind)
    case kind
    when "argument" then raise ArgumentError, "bad argument"
    when "key" then {}.fetch(:missing)
    else raise IOError, "upstream down"
    end
  end
end
