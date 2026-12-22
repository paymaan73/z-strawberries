# frozen_string_literal: true

Rails.application.routes.draw do
  get "up", to: proc { [200, {}, ["ok"]] }
end
