# A tiny Ruby client for the z-strawberries HTTP API. Plain Net::HTTP, no gems.
#
#   require_relative "z_strawberries"
#   zs  = ZStrawberries::Client.new("http://localhost:8080", api_key: ENV["ZSTRAWBERRIES_API_KEY"])
#   job = zs.enqueue(queue: "emails", handler: "send_email", payload: { to: "a@b.c" })
#   zs.job(job["id"])["timeline"]
require "json"
require "net/http"
require "uri"

module ZStrawberries
  # Any non-2xx answer. `status` is the HTTP status, `message` the server's reason.
  class Error < StandardError
    attr_reader :status, :job_id # job_id: a 409 for a unique key names the job that holds it

    def initialize(status, message, job_id = nil)
      @status = status
      @job_id = job_id
      super("HTTP #{status}: #{message}")
    end
  end

  class Unauthorized < Error; end # 401: missing or wrong API key
  class NotFound < Error; end   # 404: no such job, queue or topic
  class Conflict < Error; end   # 409: e.g. deleting a running job, a unique key in use
  class Rejected < Error; end   # 429: a full Dropping queue dropped the job
  class LeaseLost < Conflict; end # 409 lease_lost: stop working on the job (docs/workers.md)

  class Client
    # api_key is needed when the server has ZSTRAWBERRIES_API_KEYS set.
    # project picks the project of the organization; without it, "default".
    def initialize(base_url = ENV.fetch("ZSTRAWBERRIES_URL", "http://localhost:8080"),
                   api_key: ENV["ZSTRAWBERRIES_API_KEY"], project: ENV["ZSTRAWBERRIES_PROJECT"])
      @base = URI(base_url)
      @api_key = api_key
      @project = project
    end

    # A client for another project of the same server.
    def for_project(project)
      Client.new(@base.to_s, api_key: @api_key, project: project)
    end

    # Options: key:, delay_seconds:, run_at: (a Time), every_seconds:, cron:,
    # run_at_local: ("2026-12-31 09:30", a wall-clock time), time_zone: ("Asia/Tehran",
    # for run_at_local and cron; default UTC), idempotency_key: (the same key returns the
    # same job), retry: (rules by error code, like
    # [{ error: "user_not_found", action: "FixThenRetry", maxAttempts: 3,
    #    followUp: { queue: "default", handler: "create_customer" } }]), priority: (0 to 9,
    # higher starts first), unique_key: or unique: ({ fields: [...], scope: "Active",
    # onConflict: "ReturnExisting" }; a taken key raises Conflict with job_id),
    # max_runtime_seconds:, stuck_after_seconds:
    def enqueue(queue:, handler:, payload: {}, **options)
      post("/jobs", request(queue, handler, payload, options))
    end

    # Uploads a file for stream_import (POST /files), streamed, never read into memory: a
    # path or an IO. Returns { "id", "name", "bytes", "sha256" }; the job's source is then
    # "upload:#{id}". In a cluster, give stream_import a URL instead (docs/stream-imports.md).
    def upload(path_or_io, name: nil)
      given = path_or_io.respond_to?(:read)
      io = given ? path_or_io : File.open(path_or_io, "rb")
      name ||= given ? "upload" : File.basename(path_or_io)
      req = Net::HTTP::Post.new("/files?#{URI.encode_www_form(name: name)}")
      req["Content-Type"] = "application/octet-stream"
      req.body_stream = io
      size = io.respond_to?(:size) ? io.size : nil
      if size
        req["Content-Length"] = size.to_s
      else
        req["Transfer-Encoding"] = "chunked"
      end
      call(req)
    ensure
      io.close if io && !given
    end

    # The files uploaded to the project (on the node called), newest first.
    def files
      get("/files")
    end

    def delete_file(id)
      call(Net::HTTP::Delete.new("/files/#{id}"))
    end

    # One job that reads a whole CSV or JSON Lines file and POSTs its rows to `url` in
    # chunks. source: "upload:<id>" or an http(s) URL. Other payload values: undo_url:,
    # format: ("csv" or "jsonl"), chunk_rows:, header:, delimiter:, rows_per_second:,
    # service:, and any of the app's own (they are sent with every chunk).
    def stream_import(source:, url:, queue:, **payload)
      enqueue(queue: queue, handler: "stream_import", payload: payload.merge(source: source, url: url))
    end

    # The rows a stream_import job rejected, as CSV text (row,error,data).
    def rejects(job_id)
      call(Net::HTTP::Get.new("/jobs/#{job_id}/rejects"), raw: true)
    end

    # The whole state (or one queue's) as a Hash; keep it with JSON.generate.
    def backup(queue: nil)
      get("/backup#{queue ? "?#{URI.encode_www_form(queue: queue)}" : ""}")
    end

    # Makes the server (or one queue) exactly as in `backup` (a Hash from backup).
    def restore(backup, queue: nil)
      post("/restore#{queue ? "?#{URI.encode_www_form(queue: queue)}" : ""}", backup)
    end

    def job(id)
      get("/jobs/#{id}")
    end

    def jobs(queue: nil, status: nil, limit: 100)
      query = URI.encode_www_form({ queue: queue, status: status, limit: limit }.compact)
      get("/jobs?#{query}")
    end

    def delete(id)
      call(Net::HTTP::Delete.new("/jobs/#{id}"))
    end

    # Stop = interrupt and revert the side effects. Interrupt = keep them.
    def stop(id)
      post("/jobs/#{id}/stop")
    end

    # Kill = end a job that does not respond at once (Failed, code killed, not run again).
    def kill(id)
      post("/jobs/#{id}/kill")
    end

    def interrupt(id)
      post("/jobs/#{id}/interrupt")
    end

    # Gives a scheduled job a new time, with one of the timing options of enqueue
    # (delay_seconds:, run_at:, run_at_local:, every_seconds:, cron:) and time_zone:.
    def reschedule(id, **options)
      post("/jobs/#{id}/reschedule", timing(options))
    end

    # Runs a scheduled job now; a recurring one gets one extra run and keeps its schedule.
    def run_now(id)
      post("/jobs/#{id}/run-now")
    end

    def publish(topic, payload)
      post("/topics/#{topic}/publish", { payload: strings(payload) })
    end

    # a and b are hashes like { queue:, handler:, payload: }
    def race(a, b)
      post("/races", { a: request_from(a), b: request_from(b) })
    end

    def flow(parent, children)
      post("/flows", { parent: request_from(parent), children: children.map { |c| request_from(c) } })
    end

    def queues
      get("/queues")
    end

    # Pull workers (docs/workers.md). Leases up to max jobs of external queues, waiting up
    # to wait_seconds (at most 30) for the first; returns the list of leased jobs.
    def lease(worker:, queues:, max: 1, lease_seconds: 60, wait_seconds: 20)
      post("/workers/lease", { worker: worker, queues: Array(queues), max: max,
                               leaseSeconds: lease_seconds, waitSeconds: wait_seconds })["jobs"]
    end

    # Extends the lease; the answer's "stop" is true when the job was stopped: abort it.
    # Raises LeaseLost when the lease is no longer this worker's.
    def heartbeat(id, token, lease_seconds: nil, progress: nil)
      post("/jobs/#{id}/heartbeat", { leaseToken: token, leaseSeconds: lease_seconds,
                                      progress: progress }.compact)
    end

    def complete(id, token, result: nil)
      post("/jobs/#{id}/complete", { leaseToken: token, result: result }.compact)
    end

    # retryable: false sends retry false: the job fails now, without further attempts.
    # service: names the upstream that failed.
    def fail_job(id, token, error_class:, error:, backtrace: [], retryable: true, service: nil)
      post("/jobs/#{id}/fail", { leaseToken: token, error_class: error_class, error: error,
                                 backtrace: Array(backtrace).first(50), retry: retryable,
                                 service: service }.compact)
    end

    # Hands the job back without finishing it (on shutdown): the attempt does not count and
    # the job goes back to its queue. Raises LeaseLost when the lease is no longer this
    # worker's.
    def release(id, token)
      post("/jobs/#{id}/release", { leaseToken: token })
    end

    def workers
      get("/workers")
    end

    private

    def request_from(hash)
      options = hash.reject { |k, _| [:queue, :handler, :payload].include?(k) }
      request(hash[:queue], hash[:handler], hash[:payload] || {}, options)
    end

    def request(queue, handler, payload, options)
      body = { queue: queue, handler: handler, payload: strings(payload) }
      body[:key] = options[:key].to_s if options[:key]
      body[:idempotencyKey] = options[:idempotency_key].to_s if options[:idempotency_key]
      body[:retry] = options[:retry] if options[:retry]
      { priority: :priority, uniqueKey: :unique_key, unique: :unique,
        maxRuntimeSeconds: :max_runtime_seconds, stuckAfterSeconds: :stuck_after_seconds }
        .each { |field, name| body[field] = options[name] unless options[name].nil? }
      body.merge(timing(options))
    end

    def timing(options)
      body = {}
      body[:delaySeconds] = options[:delay_seconds] if options[:delay_seconds]
      body[:runAt] = (options[:run_at].to_f * 1000).to_i if options[:run_at]
      body[:runAtLocal] = options[:run_at_local].to_s if options[:run_at_local]
      body[:everySeconds] = options[:every_seconds] if options[:every_seconds]
      body[:cron] = options[:cron] if options[:cron]
      body[:timeZone] = options[:time_zone].to_s if options[:time_zone]
      body
    end

    # The payload is a map of strings to strings.
    def strings(hash)
      hash.map { |k, v| [k.to_s, v.to_s] }.to_h
    end

    def get(path)
      call(Net::HTTP::Get.new(path))
    end

    def post(path, body = nil)
      req = Net::HTTP::Post.new(path)
      req.body = JSON.generate(body) if body
      call(req)
    end

    def call(req, raw: false)
      req["Content-Type"] ||= "application/json"
      req["Accept"] = raw ? "*/*" : "application/json"
      req["Authorization"] = "Bearer #{@api_key}" if @api_key
      req["X-Project"] = @project if @project
      res = Net::HTTP.start(@base.host, @base.port, use_ssl: @base.scheme == "https") do |http|
        http.request(req)
      end
      return res.body.to_s if raw && res.is_a?(Net::HTTPSuccess)

      data = res.body.to_s.empty? ? nil : (JSON.parse(res.body) rescue res.body)
      return data if res.is_a?(Net::HTTPSuccess)

      message = data.is_a?(Hash) ? data["message"] : res.body
      job_id = data.is_a?(Hash) ? data["jobId"] : nil
      error = { 401 => Unauthorized, 404 => NotFound, 409 => Conflict, 429 => Rejected }.fetch(res.code.to_i, Error)
      error = LeaseLost if data.is_a?(Hash) && data["error"] == "lease_lost"
      raise error.new(res.code.to_i, message, job_id)
    end
  end
end
