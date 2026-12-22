// Replays of finished jobs, for debugging (docs/replay.md). Called "rehearsals" in the code
// so they are not mixed up with the log replay on start (store/Replay).
//
// A replay runs the job's handler once, with the job's payload or an edited one, in a
// sandbox: its HTTP calls and SQL statements are answered from the calls the job recorded
// (Sandbox, CallMatcher); its saved steps, progress, events and side effects go to a store
// of its own that is thrown away. So it writes nothing to the app database or the job's
// log, adds no undo, does not count as an attempt, is not in the job metrics (so no alert
// sees it) and leaves the job as it was. Results are kept in memory on this node, at most
// `keep` of them, each for `ttl`; nothing is written to disk.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.{InMemoryStore, JobStore}
import zstrawberries.telemetry.Telemetry

final class Rehearsals private (
    store: JobStore,
    handlers: Handlers,
    queues: QueueManager,
    jobs: Jobs,
    tools: Tools,
    results: Ref[Map[String, Rehearsal]],
    slots: Semaphore,
    ttl: Duration,
    keep: Int
):
  /** Replays a finished job and returns the result (also kept for `get`). */
  def run(jobId: String, req: RehearsalRequest, by: String): IO[ApiError, Rehearsal] =
    for
      job     <- find(jobId)
      _       <- ZIO.when(!job.status.isFinished)(ZIO.fail(Conflict(
                   s"job $jobId is ${job.status}; only a job that has ended can be replayed")))
      name     = req.handler.map(_.trim).filter(_.nonEmpty).getOrElse(job.handler)
      handler <- ZIO.fromOption(handlers.get(name))
                   .orElseFail(BadRequest(s"no handler named '$name'"))
      _       <- ZIO.when(!handlers.inCode(name) && !req.allowLive)(ZIO.fail(Conflict(
                   s"'$name' is a script worker: it reaches the outside world by itself, so a " +
                     "replay can not answer its calls from the recording. Replay it with " +
                     "allowLive to run it for real")))
      payload  = req.payload.getOrElse(job.payload)
      result  <- slots.withPermit(sandboxed(job, handler, payload, req, by))
      _       <- remember(result)
    yield result

  /** The recorded calls of a job, in order. */
  def calls(jobId: String): IO[ApiError, List[RecordedCall]] =
    find(jobId) *> store.recordedCalls(jobId)

  /** The replays of a job still kept, newest first. */
  def list(jobId: String): IO[ApiError, List[RehearsalSummary]] =
    find(jobId) *> kept.map(_.filter(_.jobId == jobId).sortBy(-_.startedAt)
      .map(RehearsalSummary.of))

  def get(jobId: String, id: String): IO[ApiError, Rehearsal] =
    kept.map(_.find(r => r.id == id && r.jobId == jobId))
      .someOrFail(NotFound(s"no replay $id of job $jobId (replays are kept for " +
        s"${ttl.toMinutes} minutes, on the node that ran them)"))

  /** Runs the job again for real with the payload (and handler) of a replay that succeeded
    * with an edited payload or another handler. */
  def promote(jobId: String, id: String): IO[ApiError, Job] =
    for
      r   <- get(jobId, id)
      _   <- ZIO.when(r.status != RehearsalStatus.Succeeded)(ZIO.fail(Conflict(
               s"replay $id ended ${r.status}; only a replay that succeeded can be promoted")))
      _   <- ZIO.when(!r.edited)(ZIO.fail(Conflict(
               s"replay $id used the job's own payload and handler; run the job again instead")))
      _   <- ZIO.when(r.promotedAt.isDefined)(
               ZIO.fail(Conflict(s"replay $id was promoted already")))
      changed = if r.editedKeys.isEmpty then ""
                else s" (changed: ${r.editedKeys.mkString(", ")})"
      job <- jobs.retryWith(jobId, r.payload, r.handler, r.fresh,
               s"run again by hand with the payload of replay $id$changed" +
                 (if r.handlerChanged then s" and handler ${r.handler}" else ""))
      now <- Time.now
      _   <- results.update(_.updatedWith(id)(_.map(_.copy(promotedAt = Some(now)))))
    yield job

  private def find(id: String): IO[ApiError, Job] =
    store.get(id).someOrFail(NotFound(s"no job with id $id"))

  private def kept: UIO[List[Rehearsal]] =
    Time.now.flatMap(now => results.updateAndGet(_.filter(_._2.expiresAt > now)))
      .map(_.values.toList)

  private def remember(r: Rehearsal): UIO[Unit] =
    results.update { all =>
      val now = all.filter(_._2.expiresAt > r.startedAt) + (r.id -> r)
      if now.size <= keep then now
      else now.toList.sortBy(-_._2.startedAt).take(keep).toMap
    }

  // One attempt of the handler in the sandbox, with the queue's timeout.
  private def sandboxed(job: Job, handler: JobHandler, payload: Map[String, String],
      req: RehearsalRequest, by: String): UIO[Rehearsal] =
    for
      id      <- Random.nextUUID.map(_.toString)
      start   <- Time.now
      calls   <- store.recordedCalls(job.id)
      own     <- InMemoryStore.make()
      copy     = job.copy(handler = handler.name, payload = payload, status = JobStatus.Running,
                   attempts = 1, progress = 0, error = None, errorCode = None, updatedAt = start,
                   runStartedAt = Some(start), usage = None,
                   checkpoints = if req.fresh then Map.empty else job.checkpoints)
      _       <- own.save(copy).orDie
      events  <- Recorder.make(own)
      box     <- Sandbox.make(calls, Option.when(req.allowLive)(tools))
      ctx     <- JobContext.make(copy, box.wrap(tools), events, own, record = false)
      // The replay runs as the job's last attempt (ctx.attempt), so what the handler sends
      // (a webhook's body carries the attempt) matches what that attempt recorded.
      _       <- ctx.startAttempt(job.attempts.max(1))
      _       <- events.event(job.id, EventKind.Started, s"replay $id of ${handler.name} in " +
                   s"${job.queue}, in a sandbox" +
                   (if req.allowLive then ", live calls allowed" else ""))
      seconds  = queues.config(job.queue).map(_.timeoutSeconds).getOrElse(300L)
      attrs    = Telemetry.attrs("zs.replay" -> true, "zs.replay.id" -> id, "zs.job.id" -> job.id,
                   "zs.handler" -> handler.name, "zs.project" -> tools.project)
      exit    <- tools.telemetry.span(s"replay ${handler.name}", attributes = attrs)(
                   CallRecording.replaying.locally(true)(
                     handler.run(ctx).disconnect
                       .timeoutFail(JobTimedOut(seconds))(seconds.seconds))
                 ).exit @@ ZIOAspect.annotated("replay_id", id) @@
                   ZIOAspect.annotated("job_id", job.id)
      end     <- Time.now
      error    = exit.causeOption.map(c => c.failureOption.map(CallRecording.errorOf)
                   .getOrElse(if c.isInterruptedOnly then "interrupted" else
                     c.prettyPrint.linesIterator.nextOption.getOrElse("died")))
      code     = exit.causeOption.flatMap(_.failureOption).map(RetryPolicy.codeOf)
      late     = exit.causeOption.flatMap(_.failureOption).exists(_.isInstanceOf[JobTimedOut])
      status   = if exit.isSuccess then RehearsalStatus.Succeeded
                 else if late then RehearsalStatus.TimedOut
                 else RehearsalStatus.Failed
      kind     = if exit.isSuccess then EventKind.Succeeded else EventKind.Failed
      _       <- events.event(job.id, kind,
                   error.fold("replay succeeded")(e => code.fold(e)(c => s"$c: $e")))
      _       <- JobMetrics.replayed(tools.labels, job.queue, status.toString)
      steps   <- box.made
      missing <- box.missing
      line    <- own.timeline(job.id)
      lastTry  = CallMatcher.lastAttempt(calls)
      original = RehearsalOriginal(job.status, job.error, job.errorCode, job.attempts,
                   job.runStartedAt.map(job.updatedAt - _), lastTry,
                   calls.count(c => !c.undo && lastTry.contains(c.attempt)))
      edited   = (payload.keySet ++ job.payload.keySet)
                   .filter(k => payload.get(k) != job.payload.get(k)).toList.sorted
    yield Rehearsal(id, job.id, handler.name, payload, edited, handler.name != job.handler,
      req.allowLive, req.fresh, by, start, end - start, status, error,
      if status == RehearsalStatus.Succeeded then None else code, steps, missing, original,
      line, end + ttl.toMillis)

object Rehearsals:
  /** How long a result is kept, and how many at most (per engine). */
  val defaultTtl: Duration = 1.hour
  val defaultKeep: Int     = 200

  /** At most this many replays run at the same time (per engine); more wait. */
  val parallel: Int = 4

  def make(store: JobStore, handlers: Handlers, queues: QueueManager, jobs: Jobs, tools: Tools,
      ttl: Duration = defaultTtl, keep: Int = defaultKeep): UIO[Rehearsals] =
    for
      results <- Ref.make(Map.empty[String, Rehearsal])
      slots   <- Semaphore.make(parallel.toLong)
    yield Rehearsals(store, handlers, queues, jobs, tools, results, slots, ttl, keep)
