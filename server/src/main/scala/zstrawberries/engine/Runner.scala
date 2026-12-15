// Runs one job from start to end: attempts with timeout, retry rules by error code (retry,
// fail, or run a fix job and retry), follow-up jobs, stop/interrupt, revert. Attempts are
// counted on the job, so a job run again after a crash goes on counting.
package zstrawberries.engine

import zstrawberries.model.Words.{count, verb}
import zio.*
import zstrawberries.model.*
import zstrawberries.model.JobStatus.*
import zstrawberries.store.JobStore

final class JobTimedOut(seconds: Long) extends Exception(s"timed out after $seconds s")

final class Runner(
    store: JobStore,
    recorder: Recorder,
    running: RunningJobs,
    completions: Completions,
    handlers: Handlers,
    tools: Tools,
    jobsLater: Promise[Nothing, Jobs] // Jobs is built after the runner; used for follow-ups
):
  /**
   * Runs the job until it has a final status. Succeeds only if the job Succeeded.
   * `whenInterrupted` says what an interruption means when nobody called stop/interrupt.
   */
  def run(job: Job, config: QueueConfig, whenInterrupted: StopMode): IO[String, Unit] =
    handlers.get(job.handler) match
      case None          => close(job, Failed, Some(s"unknown handler '${job.handler}'"), 0)
      case Some(handler) =>
        runHandler(job, handler, config, whenInterrupted) @@ ZIOAspect.annotated("job_id", job.id)

  private def runHandler(job: Job, handler: JobHandler, config: QueueConfig, when: StopMode) =
    for
      start    <- Time.now
      started   = job.copy(status = Running, updatedAt = start)
      _        <- store.update(started)
      _        <- recorder.event(job.id, EventKind.Started, s"${job.handler} in ${job.queue}")
      _        <- JobMetrics.jobStarted(job.queue)
      ctx      <- JobContext.make(started, tools, recorder, store)
      tries    <- Ref.make(job.attempts)
      code     <- Ref.make(Option.empty[String])
      mode     <- Ref.make(Option.empty[StopMode])
      finished <- Promise.make[Nothing, Unit]
      fiber    <- ResourceUse.forJob(job.id)(attempts(started, handler, ctx, config, tries, code)).fork
      _        <- running.add(RunningJob(started, fiber, mode, finished))
      exit     <- fiber.await
      chosen   <- mode.get
      n        <- tries.get
      end      <- Time.now
      status    = statusOf(exit, chosen, when)
      error     = exit.causeOption.filterNot(_.isInterruptedOnly).map(messageOf)
      _        <- JobMetrics.jobFinished(job.queue, status, end - start)
      _        <- ZIO.when(status == Stopped || status == Cancelled)(ctx.revert)
      lastCode <- code.get
      result   <- close(started, status, error, n, if status == Failed then lastCode else None)
                    .ensuring(running.remove(job.id) *> finished.succeed(()))
    yield result

  // One attempt = the handler with a timeout. After a failed attempt the retry rules
  // decide: wait and try again, run a fix job and try again, or give up (maybe enqueueing
  // a follow-up job). Steps saved by earlier attempts are skipped (see JobContext.step).
  private def attempts(job: Job, h: JobHandler, ctx: JobContext, c: QueueConfig, tries: Ref[Int],
      code: Ref[Option[String]]): Task[Unit] =
    def attempt: Task[Unit] =
      for
        n    <- tries.updateAndGet(_ + 1)
        _    <- ctx.startAttempt(n)
        _    <- store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(attempts = n))))
        exit <- h.run(ctx).timeoutFail(JobTimedOut(c.timeoutSeconds))(c.timeoutSeconds.seconds).exit
        _    <- exit match
                  case Exit.Success(_) => ZIO.unit
                  case Exit.Failure(cause) =>
                    cause.failureOption match
                      case Some(error) if !cause.isInterrupted => afterFailure(error, n)
                      case _                                   => ZIO.failCause(cause)
      yield ()

    def afterFailure(error: Throwable, n: Int): Task[Unit] =
      val errorCode = RetryPolicy.codeOf(error)
      val message   = Option(error.getMessage).getOrElse(error.toString)
      val rule      = RetryPolicy.ruleFor(job, c, error)
      val max       = RetryPolicy.maxAttempts(rule, c)
      val why       = s"attempt $n of $max failed with $errorCode: $message" +
                        rule.fold("")(r => s" (rule: ${RetryPolicy.describe(r)})")
      code.set(Some(errorCode)) *>
        ZIO.when(error.isInstanceOf[JobTimedOut])(recorder.event(job.id, EventKind.TimedOut, message)) *> {
          RetryPolicy.decide(rule, c, n) match
            case RetryPolicy.Decision.RetryAfter(wait) =>
              recorder.event(job.id, EventKind.Retrying, s"$why; next attempt in ${wait.render}") *>
                ZIO.sleep(wait) *> attempt
            case RetryPolicy.Decision.Fix(followUp, wait) =>
              recorder.event(job.id, EventKind.Retrying, why) *>
                fix(followUp, errorCode, message, n).foldZIO(
                  problem => recorder.event(job.id, EventKind.FollowUp, s"the fix did not work: $problem") *> ZIO.fail(error),
                  _ => ZIO.sleep(wait) *> attempt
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
      done    = latest.copy(status = status, error = error, attempts = tries, updatedAt = now, errorCode = code,
                  usage = usage.orElse(latest.usage))
      _      <- store.update(done)
      _      <- recorder.event(job.id, eventOf(status), error.getOrElse(s"after ${count(tries, "attempt")}"))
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
