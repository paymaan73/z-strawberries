# frozen_string_literal: true

require "net/http"

module ZStrawberries
  module Rails
    # z_strawberries:check. Prints the settings (secrets masked), then checks that:
    #   - the server answers and accepts the API key (GET /projects/{name} or GET /queues),
    #   - the pull queues exist and are external,
    #   - the perform endpoint answers a signed ping with 200 and refuses a wrong signature.
    # Answers true when every check passed.
    class Check
      def initialize(config: ZStrawberries::Rails.config, client: ZStrawberries::Rails.client, out: $stdout)
        @config = config
        @client = client
        @out = out
        @ok = true
      end

      def call
        print_settings
        queues = check_server
        check_pull_queues(queues) if queues
        check_endpoint
        @out.puts(@ok ? "All checks passed." : "Some checks failed.")
        @ok
      end

      private

      def print_settings
        @out.puts("z_strawberries-rails #{VERSION}")
        @config.to_h.each { |key, value| @out.puts(format("  %-24<key>s %<value>s", key: key, value: value.inspect)) }
      end

      def check_server
        queues = if @client.project_name == "default"
                   Array(@client.queues).map { |q| q.is_a?(Hash) ? q : { "name" => q.to_s } }
                 else
                   Array(@client.project_info["queues"])
                 end
        pass("server #{@config.url} answers; API key accepted for project #{@client.project_name} " \
             "(#{queues.size} queues)")
        queues
      rescue Unauthorized, Forbidden => e
        failed("API key refused: #{e.message}")
        nil
      rescue NotFound
        failed("project #{@client.project_name} does not exist on #{@config.url}")
        nil
      rescue HTTPError, ConnectionError => e
        failed("server #{@config.url}: #{e.message}")
        nil
      end

      def check_pull_queues(queues)
        by_name = queues.to_h { |queue| [queue["name"], queue] }
        @config.pull_queues.each do |name|
          queue = by_name[name]
          if queue.nil?
            failed("pull queue #{name} does not exist (run z_strawberries:queues:sync)")
          elsif queue.key?("external") && queue["external"] != true
            failed("pull queue #{name} is not external (run z_strawberries:queues:sync)")
          else
            pass("pull queue #{name} exists")
          end
        end
      end

      def check_endpoint
        return @out.puts("SKIP perform endpoint: every queue is a pull queue") if @config.default_mode == :pull
        return failed("perform_url is not set (ZSTRAWBERRIES_PERFORM_URL)") if @config.perform_url.blank?

        response = ping(@config.webhook_secrets)
        if response.is_a?(Net::HTTPSuccess)
          pass("perform endpoint #{@config.perform_url} runs signed requests")
        else
          failed("perform endpoint #{@config.perform_url} answered #{response.code} to a signed ping: #{response.body.to_s[0,
                                                                                                                           200]}")
        end
        check_refusal
      rescue SystemCallError, SocketError, Timeout::Error, IOError, OpenSSL::SSL::SSLError => e
        failed("perform endpoint #{@config.perform_url}: #{e.class}: #{e.message}")
      end

      def check_refusal
        if @config.webhook_secrets.empty?
          message = "no webhook secret is set: the endpoint accepts unsigned requests"
          @config.allow_unsigned_requests? ? @out.puts("WARN #{message}") : failed(message)
          return
        end
        response = ping(["not-the-secret"])
        if response.code.to_i == 401
          pass("perform endpoint refuses a wrong signature")
        else
          failed("perform endpoint answered #{response.code} to a wrong signature (expected 401)")
        end
      end

      def ping(secrets)
        uri = URI(@config.perform_url)
        body = JSON.generate("kind" => Payload::PING)
        timestamp = Time.now.to_i.to_s
        request = Net::HTTP::Post.new(uri)
        request["Content-Type"] = "application/json"
        request[Signature::TIMESTAMP_HEADER] = timestamp
        request[Signature::SIGNATURE_HEADER] = Signature.header(secrets, timestamp, body) if secrets.any?
        request.body = body
        Net::HTTP.start(uri.host, uri.port, use_ssl: uri.scheme == "https",
                                            open_timeout: @config.open_timeout, read_timeout: @config.read_timeout) do |http|
          http.request(request)
        end
      end

      def pass(message)
        @out.puts("OK   #{message}")
      end

      def failed(message)
        @ok = false
        @out.puts("FAIL #{message}")
      end
    end
  end
end
