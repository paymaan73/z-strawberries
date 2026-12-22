# frozen_string_literal: true

require "openssl"
require "active_support/security_utils"

module ZStrawberries
  module Rails
    # X-ZS-Signature: "v1=<hex hmac-sha256(secret, "<timestamp>.<raw body>")>", one v1= per
    # active secret of the project, separated by commas.
    module Signature
      SIGNATURE_HEADER = "X-ZS-Signature"
      TIMESTAMP_HEADER = "X-ZS-Timestamp"
      SCHEME = "v1"

      module_function

      def sign(secret, timestamp, body)
        OpenSSL::HMAC.hexdigest("SHA256", secret.to_s, "#{timestamp}.#{body}")
      end

      def header(secrets, timestamp, body)
        Array(secrets).map { |secret| "#{SCHEME}=#{sign(secret, timestamp, body)}" }.join(",")
      end

      # Raises SignatureError unless one of the header's v1= values is the signature of the
      # body with one of the secrets, and the timestamp is within the tolerance.
      def verify!(secrets:, header:, timestamp:, body:, tolerance: 300, now: Time.now.to_i)
        raise SignatureError, "no secret to verify #{SIGNATURE_HEADER} with" if secrets.blank?
        raise SignatureError, "#{SIGNATURE_HEADER} is missing" if header.blank?
        raise SignatureError, "#{TIMESTAMP_HEADER} is missing or not a number" unless timestamp.to_s.match?(/\A\d+\z/)

        age = now - timestamp.to_i
        raise SignatureError, "#{TIMESTAMP_HEADER} is #{age.abs} s off (tolerance #{tolerance} s)" if age.abs > tolerance

        candidates = signatures_in(header)
        raise SignatureError, "#{SIGNATURE_HEADER} has no #{SCHEME}= signature" if candidates.empty?

        expected = secrets.map { |secret| sign(secret, timestamp, body) }
        # Every pair is compared so the time taken does not depend on where a match is.
        matched = expected.product(candidates).count do |want, got|
          ActiveSupport::SecurityUtils.secure_compare(want, got)
        end
        raise SignatureError, "#{SIGNATURE_HEADER} does not match" if matched.zero?

        true
      end

      def signatures_in(header)
        header.to_s.split(",").filter_map do |part|
          scheme, value = part.strip.split("=", 2)
          value if scheme == SCHEME && value.present?
        end
      end
    end
  end
end
