# frozen_string_literal: true

ZStrawberries::Rails::Engine.routes.draw do
  post "perform", to: "perform#create", as: :perform
end
