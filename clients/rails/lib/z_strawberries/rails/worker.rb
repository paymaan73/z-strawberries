# frozen_string_literal: true

require "socket"

module ZStrawberries
  module Rails
    # Pull mode: leases jobs of external queues with POST /workers/lease (a long poll), runs
    # each in its own thread (at most `concurrency` at once), keeps the leases alive with
    # heartbeats and reports complete or fail.
    #
    # Stop (TERM, INT, #stop): no new leases; running jobs get `shutdown_timeout` seconds to
    # end. Jobs still running then are released (handed back to their queue with
    # POST /jobs/{id}/release, which does not count an attempt; on a server without it they
    # are reported failed with retry: true) and interrupted with WorkerShutdown. A long poll
    # in flight is let finish (it ends within wait_seconds), and jobs it brings are released
    # unstarted, so no lease is left with a closed connection. A second TERM or INT
    # (#stop(now: true)) closes the poll and releases running jobs at once. A heartbeat
    # answered with stop: true interrupts the job with JobStopped and reports it failed with
    # retry: false; a lost lease interrupts it with LeaseLost and reports nothing.
    class Worker
      # One leased job.
      class Execution
        attr_reader :job, :mutex
        attr_accessor :thread, :done, :released, :lost

        def initialize(job)
          @job = job
          @mutex = Mutex.new
          @done = false
          @released = false
          @lost = false
        end

        def id
          job.fetch("id")
        end

        def lease_token
          job.fetch("leaseToken")
        end
      end

      attr_reader :name, :queues, :concurrency

      def initialize(queues:, concurrency: nil, name: nil, lease_seconds: nil, wait_seconds: nil,
                     shutdown_timeout: nil, config: ZStrawberries::Rails.config,
                     client: ZStrawberries::Rails.client, runner: nil)
        @config = config
        @client = client
        @queues = Array(queues).map(&:to_s).reject(&:empty?)
        raise ConfigurationError, "the worker needs at least one queue (--queues or config.pull_queues)" if @queues.empty?

        @concurrency = Integer(concurrency || config.concurrency)
        raise ConfigurationError, "concurrency must be at least 1" if @concurrency < 1

        @name = name.presence || config.worker_name.presence || "#{Socket.gethostname}:#{Process.pid}"
        @lease_seconds = Integer(lease_seconds || config.lease_seconds)
        @wait_seconds = Integer(wait_seconds || config.wait_seconds).clamp(0, 30)
        @shutdown_timeout = Float(shutdown_timeout || config.shutdown_timeout)
        @runner = runner || Runner.new(config: config)
        @mutex = Mutex.new
        @changed = ConditionVariable.new
        @running = {}
        @stopping = false
        @now = false
        @stopped_at = nil
        @poll_http = nil
      end

      def logger
        @config.logger
      end

      # Runs until #stop; then shuts down as described above and returns.
      def run
        logger.info("[z-strawberries] worker #{name}: queues #{queues.join(", ")}, concurrency #{concurrency}")
        heartbeats = Thread.new { heartbeat_loop }
        heartbeats.report_on_exception = false
        poll_loop
        shut_down
      ensure
        @finished = true
        signal
        heartbeats&.join(2)
        heartbeats&.kill
        logger.info("[z-strawberries] worker #{name}: stopped")
      end

      # Thread-safe, not signal-safe: from a trap, call it in a new thread.
      def stop(now: false)
        first = @mutex.synchronize do
          was_stopping = @stopping
          @stopping = true
          @stopped_at ||= monotonic
          @now = true if now
          @changed.broadcast
          !was_stopping
        end
        ZStrawberries::Rails.stopping = true
        abort_poll if now
        if now
          logger.warn("[z-strawberries] worker #{name}: stopping now, releasing #{running_count} job(s)")
        elsif first
          logger.info("[z-strawberries] worker #{name}: stopping, waiting up to #{@shutdown_timeout} s " \
                      "for #{running_count} job(s)")
        end
      end

      def stopping?
        @stopping
      end

      def running_count
        @mutex.synchronize { @running.size }
      end

      private

      attr_reader :client, :runner

      def poll_loop
        failures = 0
        until stopping?
          free = wait_for_capacity
          break if free.zero?

          begin
            jobs = lease(free)
            failures = 0
          rescue Unauthorized, Forbidden => e
            failures += 1
            logger.error("[z-strawberries] worker #{name}: lease refused: #{e.message}")
            pause(backoff(failures, max: 60))
            next
          rescue HTTPError, ConnectionError => e
            break if stopping?

            failures += 1
            logger.warn("[z-strawberries] worker #{name}: lease failed: #{e.class}: #{e.message}")
            pause(backoff(failures, max: 30))
            next
          end
          jobs.each { |job| stopping? ? release_unstarted(job) : start(job) }
        end
      end

      def lease(max)
        response = client.lease(worker: name, queues: queues, max: max, lease_seconds: @lease_seconds,
                                wait_seconds: @wait_seconds) do |http|
          @mutex.synchronize { @poll_http = http }
          abort_poll if @now
        end
        Array(response && response["jobs"])
      ensure
        @mutex.synchronize { @poll_http = nil }
      end

      # Closes the connection of a long poll in flight, so a stop does not wait for it.
      # A job the server leased in that instant is retried when its lease expires.
      def abort_poll
        http = @mutex.synchronize { @poll_http }
        http&.finish if http&.started?
      rescue IOError, SystemCallError
        nil
      end

      def wait_for_capacity
        @mutex.synchronize do
          @changed.wait(@mutex, 1) while !@stopping && @running.size >= concurrency
          @stopping ? 0 : concurrency - @running.size
        end
      end

      def start(job)
        execution = Execution.new(job)
        @mutex.synchronize { @running[execution.id] = execution }
        execution.thread = Thread.new { perform(execution) }
        execution.thread.report_on_exception = false
        execution.thread.name = "zs-job-#{execution.id}" if execution.thread.respond_to?(:name=)
      end

      # Abort errors arrive only while the job itself runs; reporting is not interrupted.
      def perform(execution)
        Thread.handle_interrupt(Abort => :never) do
          result = nil
          abort = nil
          begin
            Thread.handle_interrupt(Abort => :immediate) do
              result = runner.call(execution.job.fetch("payload", {}), job_id: execution.id,
                                                                       attempt: execution.job["attempt"])
            end
          rescue Abort => e
            abort = e
          end
          report(execution, result, abort)
        end
      rescue Abort
        nil # arrived after the job had ended; its outcome is reported already
      ensure
        finish(execution)
      end

      def report(execution, result, abort)
        stopped = abort.is_a?(JobStopped)
        skip = execution.mutex.synchronize do
          execution.done = true
          execution.released || execution.lost
        end
        return if skip

        if stopped
          fail_job(execution, { "error_class" => JobStopped.name,
                                "error" => "stopped by the server while it ran on #{name}", "retry" => false })
        elsif abort
          fail_job(execution, { "error_class" => abort.class.name, "error" => abort.message, "retry" => true })
        elsif result.success?
          complete(execution)
        else
          fail_job(execution, result.failure)
        end
      end

      def complete(execution)
        client.complete(execution.id, lease_token: execution.lease_token, result: {})
      rescue Conflict
        logger.warn("[z-strawberries] job #{execution.id}: lease lost before it completed; the server runs it again")
      rescue HTTPError, ConnectionError => e
        logger.error("[z-strawberries] job #{execution.id}: could not report completion: #{e.message}")
      end

      def fail_job(execution, failure)
        client.fail_job(execution.id, lease_token: execution.lease_token, failure: failure)
      rescue Conflict
        logger.warn("[z-strawberries] job #{execution.id}: lease lost before the failure was reported")
      rescue HTTPError, ConnectionError => e
        logger.error("[z-strawberries] job #{execution.id}: could not report the failure: #{e.message}")
      end

      def finish(execution)
        @mutex.synchronize do
          @running.delete(execution.id)
          @changed.broadcast
        end
      end

      # Interrupts a running job (unless it has ended) with an Abort error.
      def interrupt(execution, error_class, mark)
        execution.mutex.synchronize do
          return false if execution.done || execution.released || execution.lost

          execution.public_send(:"#{mark}=", true) if mark
          execution.thread&.raise(error_class)
          true
        end
      end

      def heartbeat_loop
        interval = [@lease_seconds / 3.0, 1.0].max
        until @finished
          @mutex.synchronize { @changed.wait(@mutex, interval) unless @finished }
          break if @finished

          executions = @mutex.synchronize { @running.values }
          executions.each { |execution| heartbeat(execution) }
        end
      end

      def heartbeat(execution)
        return if execution.done || execution.released

        response = client.heartbeat(execution.id, lease_token: execution.lease_token, lease_seconds: @lease_seconds)
        return unless response.is_a?(Hash) && response["stop"] == true

        logger.info("[z-strawberries] job #{execution.id}: stop requested by the server")
        interrupt(execution, JobStopped, nil)
      rescue Conflict
        logger.warn("[z-strawberries] job #{execution.id}: lease lost; interrupting it")
        interrupt(execution, LeaseLost, :lost)
      rescue HTTPError, ConnectionError => e
        logger.warn("[z-strawberries] job #{execution.id}: heartbeat failed: #{e.message}")
      end

      def shut_down
        deadline = (@stopped_at || monotonic) + @shutdown_timeout
        @mutex.synchronize do
          while @running.any?
            left = @now ? 0 : deadline - monotonic
            break if left <= 0

            @changed.wait(@mutex, [left, 1].min)
          end
        end
        leftovers = @mutex.synchronize { @running.values }
        leftovers.each { |execution| release(execution) }
        leftovers.filter_map(&:thread).each { |thread| thread.join(5) }
      end

      def release(execution)
        return unless interrupt(execution, WorkerShutdown, :released)

        logger.warn("[z-strawberries] job #{execution.id}: still running after #{@shutdown_timeout} s; released")
        hand_back(execution, shutdown_failure("did not end within the shutdown timeout of #{name}"))
      end

      def release_unstarted(job)
        execution = Execution.new(job)
        hand_back(execution, shutdown_failure("leased while #{name} shut down; not started"))
      end

      # Gives a job back without using an attempt. A server older than 0.15 has no release
      # route (404): the job is then reported failed with retry: true instead.
      def hand_back(execution, failure)
        client.release(execution.id, lease_token: execution.lease_token)
      rescue NotFound
        fail_job(execution, failure)
      rescue Conflict
        logger.warn("[z-strawberries] job #{execution.id}: lease lost before it was released")
      rescue HTTPError, ConnectionError => e
        logger.error("[z-strawberries] job #{execution.id}: could not release it: #{e.message}")
      end

      def shutdown_failure(message)
        { "error_class" => WorkerShutdown.name, "error" => message, "retry" => true }
      end

      def pause(seconds)
        @mutex.synchronize { @changed.wait(@mutex, seconds) unless @stopping }
      end

      def backoff(failures, max:)
        [2**[failures - 1, 6].min, max].min.to_f
      end

      def signal
        @mutex.synchronize { @changed.broadcast }
      end

      def monotonic
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end
    end
  end
end
