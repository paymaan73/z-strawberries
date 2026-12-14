// Runs one job from start to end: attempts with retry and timeout, stop/interrupt, revert.
package zstrawberries.engine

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
    tools: Tools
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
      tries    <- Ref.make(0)
      mode     <- Ref.make(Option.empty[StopMode])
      finished <- Promise.make[Nothing, Unit]
      fiber    <- attempts(started, handler, ctx, config, tries).fork
      _        <- running.add(RunningJob(started, fiber, mode, finished))
      exit     <- fiber.await
      chosen   <- mode.get
      n        <- tries.get
      end      <- Time.now
      status    = statusOf(exit, chosen, when)
      error     = exit.causeOption.filterNot(_.isInterruptedOnly).map(messageOf)
      _        <- JobMetrics.jobFinished(job.queue, status, end - start)
      _        <- ZIO.when(status == Stopped || status == Cancelled)(ctx.revert)
      result   <- close(started, status, error, n)
                    .ensuring(running.remove(job.id) *> finished.succeed(()))
    yield result

  // One attempt = the handler with a timeout. Failed attempts are retried with
  // exponential backoff, until maxAttempts attempts were made.
  private def attempts(job: Job, h: JobHandler, ctx: JobContext, c: QueueConfig, tries: Ref[Int]) =
    val once =
      for
        n <- tries.updateAndGet(_ + 1)
        _ <- h.run(ctx)
               .timeoutFail(JobTimedOut(c.timeoutSeconds))(c.timeoutSeconds.seconds)
               .tapError(e => onAttemptFailed(job, n, c.maxAttempts, e))
      yield ()
    val retryPolicy =
      Schedule.exponential(c.backoffMillis.millis) && Schedule.recurs(c.maxAttempts - 1)
    once.retry(retryPolicy)

  private def onAttemptFailed(job: Job, n: Int, max: Int, error: Throwable): UIO[Unit] =
    val timedOut = ZIO.when(error.isInstanceOf[JobTimedOut])(
      recorder.event(job.id, EventKind.TimedOut, error.getMessage)
    )
    val retrying = ZIO.when(n < max)(
      recorder.event(job.id, EventKind.Retrying, s"attempt $n of $max failed: ${error.getMessage}")
    )
    timedOut *> retrying.unit

  // Write the final status (keeping changes made while running, like progress).
  private def close(job: Job, status: JobStatus, error: Option[String], tries: Int) =
    for
      now    <- Time.now
      latest <- store.get(job.id).map(_.getOrElse(job))
      done    = latest.copy(status = status, error = error, attempts = tries, updatedAt = now)
      _      <- store.update(done)
      _      <- recorder.event(job.id, eventOf(status), error.getOrElse(s"after $tries attempt(s)"))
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
