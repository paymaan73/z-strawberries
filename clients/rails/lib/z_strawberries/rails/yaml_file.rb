# frozen_string_literal: true

require "erb"
require "yaml"

module ZStrawberries
  module Rails
    # Reads Sidekiq style YAML files (ERB, symbol keys like :queues:) into string keys.
    module YAMLFile
      module_function

      def load(path)
        text = ERB.new(File.read(path)).result
        deep_strings(YAML.safe_load(text, permitted_classes: [Symbol], aliases: true) || {})
      end

      def deep_strings(value)
        case value
        when Hash then value.to_h { |k, v| [k.to_s.delete_prefix(":"), deep_strings(v)] }
        when Array then value.map { |v| deep_strings(v) }
        when Symbol then value.to_s
        else value
        end
      end
    end
  end
end
