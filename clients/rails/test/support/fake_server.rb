# frozen_string_literal: true

require "json"
require "securerandom"
require "webrick"

# An in-process z-strawberries server implementing the parts of the HTTP API and the 0.15
# adapter contract the gem uses: POST/GET/DELETE /jobs, reschedule, GET /queues,
# GET/PUT /projects/{name}, and the pull-worker routes (long-poll lease, heartbeat with
# stop and lease_lost, complete, fail). It also builds the signed webhook requests the
# server sends in push mode.
class FakeServer
  attr_reader :requests, :jobs, :projects, :completions, :failures, :heartbeats, :releases, :url
  attr_accessor :release_supported, :api_key

  def initialize(api_key: "test-key")
    @api_key = api_key
    @mutex = Mutex.new
    @changed = ConditionVariable.new
    reset!
    @server = WEBrick::HTTPServer.new(BindAddress: "127.0.0.1", Port: 0, Logger: WEBrick::Log.new(nil, 0),
                                      AccessLog: [])
    @server.mount("/", Servlet, self)
    @url = "http://127.0.0.1:#{@server.config[:Port]}"
    @thread = Thread.new { @server.start }
  end

  def reset!
    @mutex.synchronize do
      @generation = (@generation || 0) + 1
      @changed&.broadcast
      @requests = []
      @jobs = {}
      @keys = {}
      @projects = { "shop" => { "name" => "shop", "title" => "Shop", "builtIn" => false,
                                "queues" => [{ "name" => "default", "partitions" => 2, "maxAttempts" => 5 }] } }
      @completions = []
      @failures = []
      @releases = []
      @release_supported = true
      @heartbeats = []
      @stop_requested = {}
      @lost = {}
    end
  end

  def shutdown
    @server.shutdown
    @thread.join(5)
  end

  def synchronize(&)
    @mutex.synchronize(&)
  end

  # Adds a job as if enqueued by another app (pull tests).
  def add_job(queue:, handler:, payload:, attempt: 1)
    synchronize do
      job = new_job("queue" => queue, "handler" => handler, "payload" => payload)
      job["attempt"] = attempt
      @changed.broadcast
      job
    end
  end

  def request_stop(id)
    synchronize { @stop_requested[id] = true }
  end

  def lose_lease(id)
    synchronize { @lost[id] = true }
  end

  def job_requests
    synchronize { @requests.select { |r| r[:method] == "POST" && r[:path] == "/jobs" } }
  end

  # The webhook v2 request for a job: [body, headers].
  def webhook_request(job, secrets:, timestamp: Time.now.to_i, attempt: 1)
    payload = job.fetch("payload").except("url", "undo_url")
    body = JSON.generate(payload.merge("job_id" => job.fetch("id"), "attempt" => attempt, "queue" => job.fetch("queue")))
    headers = { "Content-Type" => "application/json", "X-ZS-Job-Id" => job["id"], "X-ZS-Attempt" => attempt.to_s,
                "X-ZS-Project" => "shop", "X-ZS-Timestamp" => timestamp.to_s }
    headers["X-ZS-Signature"] = ZStrawberries::Rails::Signature.header(secrets, timestamp, body) unless Array(secrets).empty?
    [body, headers]
  end

  def handle(method, path, query, headers, body)
    synchronize { @requests << { method: method, path: path, query: query, headers: headers, body: body } }
    return [401, { "message" => "missing or invalid API key" }] if api_key && headers["authorization"] != "Bearer #{api_key}"

    data = body.to_s.empty? ? {} : JSON.parse(body)
    route(method, path, query, data)
  rescue JSON::ParserError
    [400, { "message" => "send the body as JSON" }]
  end

  private

  def route(method, path, query, data)
    case [method, *path.split("/").drop(1)]
    in ["POST", "jobs"] then enqueue(data)
    in ["GET", "jobs"] then list(query)
    in ["GET", "queues"] then [200, synchronize { @projects["shop"]["queues"] }]
    in ["POST", "workers", "lease"] then lease(data)
    in ["GET", "jobs", id] then find(id)
    in ["DELETE", "jobs", id] then delete(id)
    in ["POST", "jobs", id, "reschedule"] then reschedule(id, data)
    in ["POST", "jobs", id, "heartbeat"] then heartbeat(id, data)
    in ["POST", "jobs", id, "complete"] then complete(id, data)
    in ["POST", "jobs", id, "fail"] then fail_job(id, data)
    in ["POST", "jobs", id, "release"] then release(id, data)
    in ["GET", "projects", name] then project(name)
    in ["PUT", "projects", name] then update_project(name, data)
    else [404, { "message" => "no route #{method} #{path}" }]
    end
  end

  def enqueue(data)
    return [400, { "message" => "queue is missing" }] if data["queue"].to_s.empty?
    return [400, { "message" => "handler is missing" }] if data["handler"].to_s.empty?

    bad = (data["payload"] || {}).find { |_, v| !v.is_a?(String) }
    return [400, { "message" => "payload values are strings: '#{bad[0]}' is not" }] if bad
    return [400, { "message" => "a time in the past" }] if data["runAt"] && data["runAt"] < (Time.now.to_f * 1000) - 60_000
    return [400, { "message" => "priority 0 to 9" }] if data["priority"] && !(0..9).cover?(data["priority"])

    synchronize do
      key = data["idempotencyKey"]
      return [200, @jobs.fetch(@keys[key])] if key && @keys[key] && @jobs[@keys[key]]

      job = new_job(data)
      @keys[key] = job["id"] if key
      @changed.broadcast
      [200, job]
    end
  end

  def new_job(data)
    recurring = data["everySeconds"] || data["cron"]
    job = data.slice("queue", "handler", "payload", "runAt", "everySeconds", "cron", "timeZone", "priority",
                     "idempotencyKey").merge(
                       "id" => SecureRandom.uuid, "attempts" => 0,
                       "status" => recurring || data["runAt"] ? "Scheduled" : "Enqueued"
                     )
    job["payload"] ||= {}
    @jobs[job["id"]] = job
  end

  def list(query)
    synchronize do
      jobs = @jobs.values
      jobs = jobs.select { |j| j["status"] == query["status"] } if query["status"]
      if query["q"]
        q = query["q"].downcase
        jobs = jobs.select { |j| ([j["id"], j["handler"]] + j["payload"].values).any? { |v| v.to_s.downcase.include?(q) } }
      end
      offset = query.fetch("offset", 0).to_i
      [200, jobs.drop(offset).first(query.fetch("limit", 100).to_i)]
    end
  end

  def find(id)
    synchronize { @jobs[id] ? [200, @jobs[id]] : [404, { "message" => "no job #{id}" }] }
  end

  def delete(id)
    synchronize do
      job = @jobs.delete(id)
      return [404, { "message" => "no job #{id}" }] unless job

      @keys.delete(job["idempotencyKey"]) if job["idempotencyKey"]
      [200, job]
    end
  end

  def reschedule(id, data)
    synchronize do
      job = @jobs[id]
      return [404, { "message" => "no job #{id}" }] unless job

      job.delete("cron")
      job.delete("everySeconds")
      job.delete("timeZone")
      job.merge!(data.slice("cron", "everySeconds", "timeZone"))
      [200, job]
    end
  end

  def lease(data)
    wait = [data.fetch("waitSeconds", 20).to_f, 30].min
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + wait
    synchronize do
      generation = @generation
      loop do
        # A poll from an earlier test (its worker is gone) leases nothing.
        return [200, { "jobs" => [] }] if generation != @generation

        ready = @jobs.values.select do |j|
          j["status"] == "Enqueued" && data["queues"].include?(j["queue"]) && j["handler"] != "webhook"
        end.first(data.fetch("max", 1))
        unless ready.empty?
          leased = ready.map do |job|
            job.merge!("status" => "Running", "leaseToken" => SecureRandom.hex(8), "worker" => data["worker"])
            job["attempt"] ||= 1
            job.slice("id", "queue", "handler", "payload", "attempt", "leaseToken").merge(
              "maxAttempts" => 3, "leaseExpiresAt" => ((Time.now.to_f + data.fetch("leaseSeconds", 60)) * 1000).to_i,
              "timeoutSeconds" => 300
            )
          end
          return [200, { "jobs" => leased }]
        end
        left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
        return [200, { "jobs" => [] }] if left <= 0

        @changed.wait(@mutex, left)
      end
    end
  end

  def leased?(id, token)
    job = @jobs[id]
    job && job["status"] == "Running" && job["leaseToken"] == token && !@lost[id]
  end

  def heartbeat(id, data)
    synchronize do
      @heartbeats << id
      return [409, { "error" => "lease_lost" }] unless leased?(id, data["leaseToken"])

      [200, { "ok" => true, "stop" => @stop_requested[id] == true, "leaseExpiresAt" => 0 }]
    end
  end

  def complete(id, data)
    synchronize do
      return [409, { "error" => "lease_lost" }] unless leased?(id, data["leaseToken"])

      @jobs[id]["status"] = "Succeeded"
      @completions << id
      [200, @jobs[id]]
    end
  end

  def fail_job(id, data)
    synchronize do
      return [409, { "error" => "lease_lost" }] unless leased?(id, data["leaseToken"])

      # A retry waits for its backoff; tests look at it before it would run again.
      @jobs[id]["status"] = data["retry"] == false ? "Failed" : "RetryWaiting"
      @failures << data.merge("id" => id)
      @changed.broadcast
      [200, @jobs[id]]
    end
  end

  # Hands the job back: Enqueued again, the attempt not counted.
  def release(id, data)
    synchronize do
      return [404, { "message" => "no route" }] unless @release_supported
      return [409, { "error" => "lease_lost" }] unless leased?(id, data["leaseToken"])

      @jobs[id]["status"] = "Released"
      @releases << id
      @changed.broadcast
      [200, { "ok" => true, "stopped" => false }]
    end
  end

  def project(name)
    synchronize { @projects[name] ? [200, @projects[name]] : [404, { "message" => "no project #{name}" }] }
  end

  def update_project(name, data)
    synchronize do
      return [409, { "message" => "default can not be changed" }] if name == "default"
      return [404, { "message" => "no project #{name}" }] unless @projects[name]

      @projects[name]["queues"] = data.fetch("queues")
      [200, @projects[name]]
    end
  end

  # Routes every method to FakeServer#handle.
  class Servlet < WEBrick::HTTPServlet::AbstractServlet
    def initialize(server, fake)
      super(server)
      @fake = fake
    end

    %w[GET POST PUT DELETE].each do |verb|
      define_method(:"do_#{verb}") do |req, res|
        headers = req.header.transform_values(&:first)
        query = URI.decode_www_form(req.query_string.to_s).to_h
        status, body = @fake.handle(verb, req.path, query, headers, req.body)
        res.status = status
        res["Content-Type"] = "application/json"
        res.body = JSON.generate(body)
      end
    end
  end
end
