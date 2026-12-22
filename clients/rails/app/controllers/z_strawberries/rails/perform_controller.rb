# frozen_string_literal: true

module ZStrawberries
  module Rails
    # POST <mount path>/perform: the server's webhook calls (push mode). The request is
    # verified with X-ZS-Signature, the raw body is parsed here (whatever Content-Type it
    # comes with), and the job runs in the request. 200 when it ran; 500 with the failure
    # report of the contract when it raised; 401 when the signature does not verify.
    class PerformController < ActionController::API
      wrap_parameters false if respond_to?(:wrap_parameters)

      def create
        body = request.raw_post.to_s
        verify!(body)
        payload = parse(body)
        return render(json: { ok: true, version: VERSION }) if Payload.kind_of(payload) == Payload::PING

        perform(payload)
      rescue SignatureError => e
        logger&.warn("[z-strawberries] perform request refused: #{e.message}")
        render json: refusal(e), status: :unauthorized
      rescue JSON::ParserError => e
        render json: refusal(e).merge("retry" => false), status: :bad_request
      end

      private

      def perform(payload)
        result = Runner.new.call(payload, job_id: request.headers["X-ZS-Job-Id"].presence || payload["job_id"],
                                          attempt: request.headers["X-ZS-Attempt"].presence || payload["attempt"])
        return render(json: { ok: true }) if result.success?

        response.headers["X-ZS-Service"] = result.failure["service"] if result.failure["service"]
        render json: result.failure, status: :internal_server_error
      end

      def config
        ZStrawberries::Rails.config
      end

      def verify!(body)
        secrets = config.webhook_secrets
        if secrets.empty?
          return if config.allow_unsigned_requests?

          raise SignatureError, "no webhook secret is set (ZSTRAWBERRIES_WEBHOOK_SECRET) and unsigned requests are not allowed"
        end

        Signature.verify!(secrets: secrets, header: request.headers[Signature::SIGNATURE_HEADER],
                          timestamp: request.headers[Signature::TIMESTAMP_HEADER], body: body,
                          tolerance: config.signature_tolerance)
      end

      def parse(body)
        payload = JSON.parse(body)
        raise JSON::ParserError, "the body is not a JSON object" unless payload.is_a?(Hash)

        payload
      end

      # Refusals keep retry true: a wrong secret is fixed by configuration, and the job
      # should run once it is.
      def refusal(error)
        { "error_class" => error.class.name, "error" => error.message, "retry" => true }
      end
    end
  end
end
