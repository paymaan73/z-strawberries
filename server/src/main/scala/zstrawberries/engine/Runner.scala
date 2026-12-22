// Runs one job from start to end: attempts with timeout, retry rules by error code (retry,
// fail, or run a fix job and retry), follow-up jobs, stop/interrupt, revert. Attempts are
// counted on the job, so a job run again after a crash goes on counting.
package zstrawberries.engine

import zstrawberries.model.Words.{count, verb}
import zio.*
import zstrawberries.model.*
import zstrawberries.model.JobStatus.*
import zstrawberries.store.JobStore
import zstrawberries.telemetry.Telemetry
import io.opentelemetry.api.trace.SpanKind

final class JobTimedOut(seconds: Long) extends Exception(s"timed out after $seconds s")

/** A retry may not start: the circuits of these hosts are open. The job is held. */
final class CircuitHeld(val hosts: Set[String])
    extends Exception(s"held: the circuit for ${hosts.toList.sorted.mkString(", ")} is open")

/** A pull worker handed its leased job back (POST /jobs/{id}/release, docs/workers.md): the
  * attempt does not count and the job goes back to its queue. */
final class LeaseReleased(val worker: String)
    extends Exception(s"handed back by pull worker $worker")

final class Runner(
    store: JobStore,
    recorder: Recorder,
    running: RunningJobs,
    completions: Completions,
    handlers: Handlers,
    tools: Tools,
    jobsLater: Promise[Nothing, Jobs], // Jobs is built after the runner; used for follow-ups
    circuits: Circuits,
    errors: ErrorGroups                // every failed attempt is grouped (docs/errors.md)
):
  /**
   * Runs the job until it has a final status. Succeeds only if the job Succeeded.
   * `whenInterrupted` says what an interruption means when nobody called stop/interrupt.
   */
  def run(job: Job, config: QueueConfig, whenInterrupted: StopMode,
      beforeRetry: UIO[Unit] = ZIO.unit, remote: Option[JobHandler] = None): IO[String, Unit] =
    // `remote`: a job of an external queue, run by a pull worker (see Leases).
    remote.orElse(handlers.get(job.handler)) match
      case None          =>
        val text = s"unknown handler '${job.handler}'"
        errors.ended(job, job.attempts.max(1), "unknown_handler", text) *>
          close(job, Failed, Some(text), 0)
      case Some(handler) =>
        traced(job)(runHandler(job, handler, config, whenInterrupted, beforeRetry)) @@
          ZIOAspect.annotated("job_id", job.id)

  private def telemetry = tools.telemetry

  // The job span: from when the job became ready (its "wait" child) to its final status,
  // the child of its enqueue span, so it joins the caller's trace. Each attempt and each
  // side effect is a span under it. A run after a restart is a new job span.
  private def traced(job: Job)(run: IO[String, Unit]): IO[String, Unit] =
    if !telemetry.enabled then run
    else
      val ready  = job.runAt.fold(job.updatedAt)(_ max job.updatedAt)
      val attrs  = Telemetry.attrs("messaging.system" -> "z-strawberries",
        "messaging.operation" -> "process", "messaging.destination.name" -> job.queue,
        "zs.project" -> tools.project, "zs.job.id" -> job.id, "zs.handler" -> job.handler,
        "zs.node" -> tools.node)
      val parent = job.trace.flatMap(Telemetry.parse)
      telemetry.span(s"job ${job.handler}", SpanKind.CONSUMER, parent, attrs, Some(ready),
        isError = (_: Cause[String]) => false)(
        Time.now.flatMap(now => telemetry.record("wait", ready, now)) *> run)

  // `beforeRetry` runs before every attempt after the first: the queue's rate limit, so a
  // retry is a start like any other and counts against it.
  private def runHandler(job: Job, handler: JobHandler, config: QueueConfig, when: StopMode, beforeRetry: UIO[Unit]) =
    for
      start  <- Time.now
      first   = job.runStartedAt.getOrElse(start)
      started = job.copy(status = Running, updatedAt = start, runStartedAt = Some(first))
      limit   = job.maxRuntimeSeconds.orElse(config.maxRuntimeSeconds)
      left    = limit.map(s => s * 1000 - (start - first))
      result <- (limit, left) match
                  // Run again after a restart, but its time is up already: do not start it.
                  case (Some(s), Some(ms)) if ms <= 0 =>
                    errors.ended(started, job.attempts.max(1), Runner.limitCode,
                      Runner.limitText(s)) *>
                    close(started, Failed, Some(Runner.limitText(s)), job.attempts,
                      Some(Runner.limitCode))
                  case _ => runWatched(started, handler, config, when, beforeRetry, limit.zip(left))
    yield result

  private def runWatched(started: Job, handler: JobHandler, config: QueueConfig, when: StopMode,
      beforeRetry: UIO[Unit], limit: Option[(Long, Long)]) =
    val job = started
    for
      start    <- Time.now
      _        <- store.update(started)
      _        <- JobMetrics.jobStarted(tools.labels, job.queue)
      ctx      <- JobContext.make(started, tools, recorder, store, Some(circuits))
      tries    <- Ref.make(job.attempts)
      code     <- Ref.make(Option.empty[String])
      mode     <- Ref.make(Option.empty[StopMode])
      finished <- Promise.make[Nothing, Unit]
      kill     <- Promise.make[Nothing, Kill]
      activity <- Ref.make(start)
      stuck    <- Ref.make(Option.empty[Long])
      killAfter = config.killAfterSeconds.max(1).seconds
      // A daemon: a force kill leaves it behind on purpose (see `killed`).
      fiber    <- ResourceUse.forJob(job.id)(
                    attempts(started, handler, ctx, config, tries, code, beforeRetry, kill,
                      killAfter)).forkDaemon
      _        <- running.add(
                    RunningJob(started, fiber, mode, finished, kill, activity, stuck, killAfter))
      limiter  <- ZIO.foreach(limit)((s, ms) =>
                    limitAfter(job, s, ms, fiber, mode, kill, killAfter).forkDaemon)
      // The fiber's end, or a force kill, whichever comes first. When the engine stops, the
      // job is interrupted and left Running: the next leader or start runs it again.
      outcome  <- fiber.await.raceEither(kill.await)
                    .onInterrupt(fiber.interrupt *> running.remove(job.id))
                    .ensuring(ZIO.foreachDiscard(limiter)(_.interrupt))
      chosen   <- mode.get
      n        <- tries.get
      end      <- Time.now
      result   <- outcome match
                    case Right(why) => killed(started, fiber, why, n, end - start, finished)
                    case Left(exit) =>
                      heldBy(exit, chosen) match
                        case Some(hosts) =>
                          held(started, hosts, n, config)
                            .ensuring(running.remove(job.id) *> finished.succeed(()))
                        case None if releasedBy(exit, chosen).isDefined =>
                          handedBack(started, n, releasedBy(exit, chosen).getOrElse(""))
                            .ensuring(running.remove(job.id) *> finished.succeed(()))
                        case None =>
                          ended(started, exit, chosen, when, limit, ctx, code, n, end - start)
                            .ensuring(running.remove(job.id) *> finished.succeed(()))
    yield result

  // A retry found a circuit open and no stop was asked for: the job is held, not ended.
  private def heldBy(exit: Exit[Throwable, Unit], chosen: Option[StopMode]): Option[Set[String]] =
    if chosen.isDefined then None
    else exit.causeOption.flatMap(_.failureOption).collect { case h: CircuitHeld => h.hosts }

  // A pull worker handed the job back and no stop was asked for: the worker's name.
  private def releasedBy(exit: Exit[Throwable, Unit], chosen: Option[StopMode]): Option[String] =
    if chosen.isDefined then None
    else exit.causeOption.flatMap(_.failureOption).collect { case r: LeaseReleased => r.worker }

  // Back to Enqueued with the attempts before the released one; the caller (QueueManager)
  // puts it back in its queue once its lane is free.
  private def handedBack(job: Job, tries: Int, worker: String) =
    for
      _      <- JobMetrics.jobHeld(tools.labels, job.queue)
      _      <- ResourceUse.finish(job.id)
      now    <- Time.now
      latest <- store.get(job.id).map(_.getOrElse(job))
      _      <- store.update(latest.copy(status = Enqueued, attempts = tries, updatedAt = now))
      _      <- recorder.event(job.id, EventKind.Log, s"pull worker $worker handed the job back " +
                  "before it finished: back in its queue, the attempt does not count")
      _      <- ZIO.fail(Runner.handedBack(job.id))
    yield ()

  // Back to Enqueued with its attempts as they were, held by the circuits until they let it
  // through (docs/circuit-breaker.md). Its saved steps stay; the next run goes on counting.
  private def held(job: Job, hosts: Set[String], tries: Int, config: QueueConfig) =
    for
      _      <- JobMetrics.jobHeld(tools.labels, job.queue)
      _      <- ResourceUse.finish(job.id)
      now    <- Time.now
      latest <- store.get(job.id).map(_.getOrElse(job))
      back    = latest.copy(status = Enqueued, attempts = tries, updatedAt = now)
      _      <- store.update(back)
      all    <- circuits.hostsOf(back, config)
      _      <- circuits.park(back, all ++ hosts)
      _      <- ZIO.fail(s"${job.id} is held by a circuit")
    yield ()

  // The fiber ended: the status, the error and its code, a revert after a stop.
  private def ended(job: Job, exit: Exit[Throwable, Unit], chosen: Option[StopMode],
      when: StopMode, limit: Option[(Long, Long)], ctx: JobContext,
      code: Ref[Option[String]], n: Int, millis: Long) =
    val status  = statusOf(exit, chosen, when)
    val byLimit =
      chosen.contains(StopMode.Limit) && exit.causeOption.exists(_.isInterruptedOnly)
    val error   =
      if byLimit then limit.map((s, _) => Runner.limitText(s))
      else exit.causeOption.filterNot(_.isInterruptedOnly).map(c => Redact.text(messageOf(c)))
    for
      _        <- JobMetrics.jobFinished(tools.labels, job.queue, status, millis)
      _        <- ZIO.when(byLimit)(ZIO.foreachDiscard(limit)((s, _) =>
                    errors.ended(job, n.max(1), Runner.limitCode, Runner.limitText(s))))
      // A revert undoes this run's side effects; the steps it saved go with them.
      _        <- ZIO.when(status == Stopped || status == Cancelled)(telemetry.span("revert")(
                    ctx.revert).flatMap(undone => ZIO.when(undone > 0)(ctx.forgetThisRun)))
      lastCode <- if byLimit then ZIO.some(Runner.limitCode) else code.get
      result   <- close(job, status, error, n, if status == Failed then lastCode else None)
    yield result

  // The total runtime limit: when it is up, the job is interrupted (it ends Failed with the
  // code runtime_limit, not retried); a fiber that does not end in time is force killed.
  private def limitAfter(job: Job, seconds: Long, millis: Long, fiber: Fiber[Throwable, Unit],
      mode: Ref[Option[StopMode]], kill: Promise[Nothing, Kill], killAfter: Duration): UIO[Unit] =
    val text = Runner.limitText(seconds)
    val late = Kill(Runner.limitCode,
      s"$text, and it did not respond to the interruption within ${killAfter.toSeconds} s")
    for
      _     <- ZIO.sleep(millis.millis)
      mine  <- mode.modify(m => if m.isEmpty then (true, Some(StopMode.Limit)) else (false, m))
      _     <- ZIO.when(mine)(
                 recorder.event(job.id, EventKind.TimedOut, s"$text; ending it") *>
                   fiber.interruptFork *>
                   fiber.await.timeout(killAfter).flatMap(ended =>
                     ZIO.when(ended.isEmpty)(kill.succeed(late))))
    yield ()

  // A force kill: the job is closed as Failed at once and not run again (another copy could
  // run beside the old fiber). The fiber is interrupted and left behind; until it ends it
  // counts as a zombie, and a side effect it started may still finish.
  private def killed(job: Job, fiber: Fiber.Runtime[Throwable, Unit], why: Kill, tries: Int,
      millis: Long, finished: Promise[Nothing, Unit]) =
    val gated = tools.clusterVersion() >= zstrawberries.cluster.Protocol.uniqueAndStuck
    val text  = s"${why.message}. It is closed as Failed and not run again. Its fiber was left " +
      "behind and may still finish a side effect it had started (an HTTP call, a query): " +
      "check that before you run the job again"
    for
      _      <- JobMetrics.jobFinished(tools.labels, job.queue, Failed, millis)
      _      <- JobMetrics.killed(tools.labels, job.queue, why.code)
      // Tracing: the job span says it was killed, and a "killed" span marks the moment.
      _      <- telemetry.annotate("zs.killed", why.code) *>
                  Time.now.flatMap(now => telemetry.record("killed", now, now,
                    Telemetry.attrs("zs.kill.code" -> why.code)))
      _      <- fiber.interruptFork
      _      <- JobMetrics.zombieStarted(tools.labels) *>
                  (fiber.await *> JobMetrics.zombieEnded(tools.labels) *>
                    ZIO.logInfo(s"the fiber of killed job ${job.id} has ended")).forkDaemon
      _      <- if gated then recorder.event(job.id, EventKind.Killed, text)
                else recorder.event(job.id, EventKind.Log, s"killed: $text")
      _      <- errors.ended(job, tries.max(1), why.code, why.message)
      result <- close(job, Failed, Some(why.message), tries, Some(why.code))
                  .ensuring(running.remove(job.id) *> finished.succeed(()))
    yield result

  // One attempt = the handler with a timeout. After a failed attempt the retry rules
  // decide: wait and try again, run a fix job and try again, or give up (maybe enqueueing
  // a follow-up job). Steps saved by earlier attempts are skipped (see JobContext.step).
  private def attempts(job: Job, h: JobHandler, ctx: JobContext, c: QueueConfig, tries: Ref[Int],
      code: Ref[Option[String]], beforeRetry: UIO[Unit], kill: Promise[Nothing, Kill],
      killAfter: Duration): Task[Unit] =
    def again: Task[Unit] = beforeRetry *> admitted *> attempt

    // A retry of a job whose host's circuit is open does not start: the job is held.
    def admitted: Task[Unit] =
      circuits.admit(job, c).flatMap(hosts =>
        if hosts.isEmpty then ZIO.unit else ZIO.fail(CircuitHeld(hosts)))

    def attempt: Task[Unit] =
      for
        n    <- tries.updateAndGet(_ + 1)
        _    <- ctx.startAttempt(n)
        // Every attempt starts with a Started event, so the timeline shows where each begins.
        _    <- recorder.event(job.id, EventKind.Started,
                  s"${job.handler} in ${job.queue}" + (if n > 1 then s", attempt $n" else ""))
        _    <- store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(attempts = n))))
        // A handler that ignores the timeout's interruption is force killed a while later.
        late  = Kill("timeout", "force killed: the attempt passed its timeout of " +
                  s"${c.timeoutSeconds} s " +
                  s"and did not respond to the interruption within ${killAfter.toSeconds} s")
        watch <- (ZIO.sleep(c.timeoutSeconds.seconds + killAfter) *> kill.succeed(late)).forkDaemon
        exit  <- telemetry.span(s"attempt $n", attributes = Telemetry.attrs("zs.attempt" -> n))(
                   h.run(ctx).timeoutFail(JobTimedOut(c.timeoutSeconds))(c.timeoutSeconds.seconds)
                 ).exit.ensuring(watch.interrupt *> circuits.done(job.id))
        _    <- exit match
                  case Exit.Success(_) => ZIO.unit
                  case Exit.Failure(cause) =>
                    cause.failureOption match
                      // Handed back by its pull worker: not a failure, and not counted.
                      case Some(r: LeaseReleased) if !cause.isInterrupted =>
                        tries.set(n - 1) *> ZIO.fail(r)
                      case Some(error) if !cause.isInterrupted => afterFailure(error, n)
                      case _                                   => ZIO.failCause(cause)
      yield ()

    def afterFailure(error: Throwable, n: Int): Task[Unit] =
      val errorCode = RetryPolicy.codeOf(error)
      val message   = Redact.text(Option(error.getMessage).getOrElse(error.toString))
      val rule      = RetryPolicy.ruleFor(job, c, error)
      val max       = RetryPolicy.maxAttempts(rule, c)
      val why       = s"attempt $n of $max failed with ${Runner.withCode(errorCode, message)}" +
                        rule.fold("")(r => s" (rule: ${RetryPolicy.describe(r)})")
      // The app said the failure is permanent (retry: false in a webhook's failure answer or
      // a pull worker's fail call): no further attempt. A matching rule's follow-up job is
      // still enqueued (not a fix job: nothing is retried).
      val permanent = RetryPolicy.permanent(error)
      val decision  =
        if permanent then
          RetryPolicy.Decision.GiveUp(rule.filter(_.action != OnError.FixThenRetry).flatMap(_.followUp))
        else RetryPolicy.decide(rule, c, n)
      code.set(Some(errorCode)) *>
        errors.attemptFailed(job, n, error) *>
        ZIO.when(error.isInstanceOf[JobTimedOut])(
          recorder.event(job.id, EventKind.TimedOut, message) *>
            ctx.callTimedOut(c.timeoutSeconds)) *>
        ZIO.when(permanent)(recorder.event(job.id, EventKind.Log,
          s"attempt $n failed with $errorCode and " + (if error.isInstanceOf[AppError]
            then "the app said retry: false" else "another attempt can not fix it") +
            "; no further attempt")) *> {
          decision match
            case RetryPolicy.Decision.RetryAfter(wait) =>
              recorder.event(job.id, EventKind.Retrying, s"$why; next attempt in ${wait.render}") *>
                ZIO.sleep(wait) *> again
            case RetryPolicy.Decision.Fix(followUp, wait) =>
              recorder.event(job.id, EventKind.Retrying, why) *>
                fix(followUp, errorCode, message, n).foldZIO(
                  problem => recorder.event(job.id, EventKind.FollowUp, s"the fix did not work: $problem") *> ZIO.fail(error),
                  _ => ZIO.sleep(wait) *> again
                )
            case RetryPolicy.Decision.GiveUp(followUp) =>
              ZIO.foreachDiscard(followUp)(f => enqueueFollowUp(f, errorCode, message, n)) *> ZIO.fail(error)
        }

    // Runs the fix job and waits for its end. Its idempotency key makes it run once per
    // failed attempt, also when this job is run again after a crash.
    def fix(f: FollowUp, errorCode: String, message: String, n: Int): IO[String, Unit] =
      for
        jobs           <- jobsLater.await
        req             = followUpRequest(job, f, errorCode, message, n)
        started        <- jobs.enqueueAndWatch(req).mapError(_.message)
        (fixJob, done)  = started
        _              <- recorder.event(job.id, EventKind.FollowUp,
                            s"running ${f.handler} in ${f.queue} to fix $errorCode: job ${fixJob.id}")
        _              <- done.await
        _              <- recorder.event(job.id, EventKind.FollowUp, s"fix job ${fixJob.id} succeeded; trying again")
      yield ()

    def enqueueFollowUp(f: FollowUp, errorCode: String, message: String, n: Int): UIO[Unit] =
      jobsLater.await.flatMap(_.enqueue(followUpRequest(job, f, errorCode, message, n))).foldZIO(
        e => recorder.event(job.id, EventKind.FollowUp, s"could not enqueue ${f.handler} in ${f.queue}: ${e.message}"),
        j => recorder.event(job.id, EventKind.FollowUp, s"gave up; enqueued ${f.handler} in ${f.queue}: job ${j.id}")
      )

    attempt

  private def followUpRequest(job: Job, f: FollowUp, errorCode: String, message: String, n: Int) =
    EnqueueRequest(
      f.queue, f.handler,
      job.payload ++ f.payload ++ Map("failed_job_id" -> job.id, "error_code" -> errorCode, "error" -> message),
      idempotencyKey = Some(s"${job.id}:follow-up:$n")
    )

  // Write the final status (keeping changes made while running, like progress).
  private def close(job: Job, status: JobStatus, error: Option[String], tries: Int, code: Option[String] = None) =
    for
      now    <- Time.now
      latest <- store.get(job.id).map(_.getOrElse(job))
      usage  <- ResourceUse.finish(job.id)
      _      <- circuits.forget(job.id)
      done    = latest.copy(status = status, error = error, attempts = tries, updatedAt = now, errorCode = code,
                  usage = usage.orElse(latest.usage))
      _      <- store.update(done)
      _      <- telemetry.annotate("zs.job.status", status.toString) *>
                  telemetry.annotate("zs.attempts", tries.toLong)
      _      <- ZIO.when(status == Failed)(telemetry.markError(error.getOrElse("failed")))
      // A failure names its code too ("memory_limit: ..."), like the retry rules see it.
      text    = error.fold(s"after ${count(tries, "attempt")}")(e => code.fold(e)(Runner.withCode(_, e)))
      _      <- recorder.event(job.id, eventOf(status), text)
      _      <- completions.finished(done)
      _      <- ZIO.when(status != Succeeded)(ZIO.fail(s"${job.id} ended $status"))
    yield ()

  private def statusOf(exit: Exit[Throwable, Unit], chosen: Option[StopMode], when: StopMode) =
    exit match
      case Exit.Success(_)                        => Succeeded
      case Exit.Failure(c) if c.isInterruptedOnly =>
        chosen.getOrElse(when) match
          case StopMode.Stop      => Stopped
          case StopMode.Cancel    => Cancelled
          case StopMode.Interrupt => Interrupted
          case StopMode.Limit     => Failed
      case Exit.Failure(_) => Failed

  private def messageOf(cause: Cause[Throwable]): String =
    cause.failureOption.map(e => Option(e.getMessage).getOrElse(e.toString))
      .getOrElse(cause.prettyPrint.linesIterator.nextOption.getOrElse("died"))

  private def eventOf(status: JobStatus): EventKind = status match
    case Succeeded   => EventKind.Succeeded
    case Stopped     => EventKind.Stopped
    case Interrupted => EventKind.Interrupted
    case Cancelled   => EventKind.Cancelled
    case Dropped     => EventKind.Dropped
    case _           => EventKind.Failed

object Runner:
  /** What `run` fails with when a pull worker handed the job back (it is Enqueued again). */
  def handedBack(jobId: String): String = s"$jobId was handed back to its queue"

  /** The error code of a job that ran longer than its total runtime limit. */
  val limitCode = "runtime_limit"

  /** "code: message", without saying the code twice when the message starts with it (a
    * reported failure's error reads "ErrorClass: message" and its code is ErrorClass). */
  def withCode(code: String, message: String): String =
    if message == code || message.startsWith(s"$code: ") then message else s"$code: $message"

  def limitText(seconds: Long): String =
    s"ran longer than its runtime limit of $seconds s (all attempts together)"
