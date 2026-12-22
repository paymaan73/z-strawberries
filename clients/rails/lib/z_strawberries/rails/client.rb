# frozen_string_literal: true

require "json"
require "net/http"
require "openssl"
require "uri"

module ZStrawberries
  module Rails
    # The calls of the z-strawberries HTTP API this gem needs. Net::HTTP only. Each thread
    # keeps one connection alive per client; a request that is safe to repeat is sent once
    # more on a fresh connection when the kept one turns out to be closed.
    class Client
      RETRYABLE_CONNECTION_ERRORS = [EOFError, Errno::ECONNRESET, Errno::EPIPE, IOError].freeze
      CONNECTION_ERRORS = [SocketError, SystemCallError, Timeout::Error, OpenSSL::SSL::SSLError, IOError].freeze
      STATUS_ERRORS = { 401 => Unauthorized, 403 => Forbidden, 404 => NotFound, 409 => Conflict,
                        429 => Rejected }.freeze

      attr_reader :base_uri, :project

      def initialize(url:, api_key: nil, project: nil, open_timeout: 5, read_timeout: 15)
        raise ConfigurationError, "the z-strawberries URL is not set (ZSTRAWBERRIES_URL)" if url.blank?

        @base_uri = URI(url.to_s.chomp("/"))
        @api_key = api_key
        @project = project
        @open_timeout = open_timeout
        @read_timeout = read_timeout
        @connections_key = :"zs_rails_http_#{object_id}"
      end

      # POST /jobs. The body uses the API's field names (queue, handler, payload,
      # idempotencyKey, runAt, everySeconds, cron, timeZone, priority).
      def enqueue(body)
        request(:post, "/jobs", body, idempotent: body.key?(:idempotencyKey) || body.key?("idempotencyKey"))
      end

      def job(id)
        request(:get, "/jobs/#{escape(id)}")
      end

      def jobs(**query)
        request(:get, "/jobs?#{URI.encode_www_form(query.compact)}")
      end

      def delete_job(id)
        request(:delete, "/jobs/#{escape(id)}")
      end

      def reschedule(id, timing)
        request(:post, "/jobs/#{escape(id)}/reschedule", timing)
      end

      def queues
        request(:get, "/queues")
      end

      def project_info(name = project_name)
        request(:get, "/projects/#{escape(name)}", nil, project_header: false)
      end

      def update_project(name, body)
        request(:put, "/projects/#{escape(name)}", body, project_header: false)
      end

      def project_name
        project.presence || "default"
      end

      # POST /workers/lease, a long poll. It uses its own connection, handed to the block
      # before the request is sent, so a worker that shuts down can close it.
      def lease(worker:, queues:, max:, lease_seconds:, wait_seconds:, &on_connection)
        body = { worker: worker, queues: queues, max: max, leaseSeconds: lease_seconds,
                 waitSeconds: wait_seconds }
        http = build_http(read_timeout: wait_seconds + @read_timeout)
        http.start
        on_connection&.call(http)
        perform(http, build_request(:post, "/workers/lease", body))
      rescue *CONNECTION_ERRORS => e
        raise ConnectionError, "POST /workers/lease: #{e.class}: #{e.message}"
      ensure
        http.finish if http&.started?
      end

      def heartbeat(id, lease_token:, lease_seconds:, progress: nil)
        request(:post, "/jobs/#{escape(id)}/heartbeat",
                { leaseToken: lease_token, leaseSeconds: lease_seconds, progress: progress }.compact)
      end

      def complete(id, lease_token:, result: {})
        request(:post, "/jobs/#{escape(id)}/complete", { leaseToken: lease_token, result: result })
      end

      def fail_job(id, lease_token:, failure:)
        request(:post, "/jobs/#{escape(id)}/fail", failure.merge("leaseToken" => lease_token))
      end

      # Hands a leased job back to its queue without counting an attempt (server 0.15+).
      def release(id, lease_token:)
        request(:post, "/jobs/#{escape(id)}/release", { leaseToken: lease_token })
      end

      def request(method, path, body = nil, idempotent: method == :get, project_header: true)
        req = build_request(method, path, body, project_header: project_header)
        attempts = 0
        begin
          attempts += 1
          perform(connection, req)
        rescue *RETRYABLE_CONNECTION_ERRORS
          reset_connection
          retry if idempotent && attempts < 2
          raise ConnectionError, "#{method.upcase} #{path}: the connection to #{base_uri} closed"
        rescue *CONNECTION_ERRORS => e
          reset_connection
          raise ConnectionError, "#{method.upcase} #{path}: #{e.class}: #{e.message}"
        end
      end

      private

      def build_request(method, path, body, project_header: true)
        klass = { get: Net::HTTP::Get, post: Net::HTTP::Post, put: Net::HTTP::Put,
                  delete: Net::HTTP::Delete }.fetch(method)
        req = klass.new("#{base_uri.path}#{path}")
        req["Accept"] = "application/json"
        req["User-Agent"] = "z_strawberries-rails/#{VERSION}"
        req["Authorization"] = "Bearer #{@api_key}" if @api_key.present?
        req["X-Project"] = project if project_header && project.present?
        unless body.nil?
          req["Content-Type"] = "application/json"
          req.body = JSON.generate(body)
        end
        req
      end

      def perform(http, req)
        response = http.request(req)
        parse(response, req)
      end

      def parse(response, req)
        text = response.body.to_s
        data = begin
          text.empty? ? nil : JSON.parse(text)
        rescue JSON::ParserError
          text
        end
        return data if response.is_a?(Net::HTTPSuccess)

        status = response.code.to_i
        message = data.is_a?(Hash) ? (data["message"] || data["error"] || text) : text
        error = STATUS_ERRORS.fetch(status, HTTPError)
        raise error.new(status, "#{req.method} #{req.path}: #{message}",
                        body: data, job_id: data.is_a?(Hash) ? data["jobId"] : nil)
      end

      def connection
        connections = (Thread.current[@connections_key] ||= {})
        http = connections[:http]
        return http if http&.started?

        http = build_http
        http.start
        connections[:http] = http
      end

      def reset_connection
        http = Thread.current[@connections_key]&.delete(:http)
        http.finish if http&.started?
      rescue IOError
        nil
      end

      def build_http(read_timeout: @read_timeout)
        http = Net::HTTP.new(base_uri.host, base_uri.port)
        http.use_ssl = base_uri.scheme == "https"
        http.open_timeout = @open_timeout
        http.read_timeout = read_timeout
        http.keep_alive_timeout = 30
        http
      end

      def escape(segment)
        URI.encode_www_form_component(segment.to_s)
      end
    end
  end
end
