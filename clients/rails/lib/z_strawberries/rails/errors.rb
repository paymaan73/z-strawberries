# frozen_string_literal: true

module ZStrawberries
  module Rails
    # Base class of the errors this gem raises.
    class Error < StandardError; end

    # Missing or invalid settings (no server URL, no perform URL for a push queue, ...).
    class ConfigurationError < Error; end

    # A request to the z-strawberries server answered with a non-2xx status.
    class HTTPError < Error
      attr_reader :status, :body, :job_id

      def initialize(status, message, body: nil, job_id: nil)
        @status = status
        @body = body
        @job_id = job_id
        super("HTTP #{status}: #{message}")
      end
    end

    # 401: missing or wrong API key.
    class Unauthorized < HTTPError; end
    # 403: the key's role is too low for the call.
    class Forbidden < HTTPError; end
    # 404: no such job, queue or project.
    class NotFound < HTTPError; end
    # 409: the call conflicts with the job's state; also lease_lost.
    class Conflict < HTTPError; end
    # 429: a full Dropping queue refused the job.
    class Rejected < HTTPError; end

    # The server could not be reached (connection refused, DNS, timeout).
    class ConnectionError < Error; end

    # A perform request whose X-ZS-Signature or X-ZS-Timestamp does not verify.
    class SignatureError < Error; end

    # Raise it (or a subclass) from a job to fail the job at once, without further attempts.
    class PermanentError < StandardError; end

    # A payload names a job class this process does not know. Retried: during a deploy an
    # old process may get a job of a class that only the new code has.
    class UnknownJobError < Error; end

    # A payload that can never run: an unknown kind, or a class that is not a job.
    class InvalidPayloadError < PermanentError; end

    # Raised inside a running job by the pull worker. They inherit from Interrupt, not
    # StandardError, so a job's `rescue => e` does not swallow them.
    class Abort < Interrupt
      def initialize(message = self.class.name)
        super
      end
    end

    # The server asked to stop or interrupt the job (heartbeat answered stop: true).
    class JobStopped < Abort; end

    # The worker shuts down and the job did not end within the shutdown timeout.
    class WorkerShutdown < Abort; end

    # The lease expired or another worker took the job over.
    class LeaseLost < Abort; end
  end
end
