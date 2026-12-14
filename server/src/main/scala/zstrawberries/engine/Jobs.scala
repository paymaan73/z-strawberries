// The main job operations behind the API: enqueue, read, delete, stop, interrupt.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class Jobs(
    store: JobStore,
    queues: QueueManager,
    scheduler: JobScheduler,
    running: RunningJobs,
    recorder: Recorder,
    handlers: Handlers,
    completions: Completions,
    once: Semaphore // enqueues with an idempotency key, one at a time
):
  /** Checks the request and builds the job (not stored yet). */
  def build(req: EnqueueRequest): IO[ApiError, Job] =
    for
      _   <- ZIO.when(queues.config(req.queue).isEmpty)(
               ZIO.fail(NotFound(s"no queue named '${req.queue}'"))
             )
      _   <- ZIO.when(handlers.get(req.handler).isEmpty)(
               ZIO.fail(BadRequest(s"no handler named '${req.handler}'"))
             )
      _   <- ZIO.fromEither(RetryPolicy.check(req.retry, req.queue, queues.config(_).isDefined,
               handlers.get(_).isDefined)).mapError(BadRequest(_))
      job <- JobFactory.fromRequest(withKey(req)).mapError(BadRequest(_))
    yield job

  // A queue may take the partition key from a payload field (emails: app_id).
  private def withKey(req: EnqueueRequest): EnqueueRequest =
    val field = queues.config(req.queue).flatMap(_.keyField)
    if req.key.isDefined then req
    else req.copy(key = field.flatMap(req.payload.get))

  /** Enqueues (or schedules) a job. With an idempotency key that a job already has, that
    * job is returned and nothing new is enqueued. */
  def enqueue(req: EnqueueRequest): IO[ApiError, Job] =
    req.idempotencyKey.map(_.trim).filter(_.nonEmpty) match
      case None => build(req).flatMap(submit)
      case Some(key) =>
        once.withPermit(store.byIdempotencyKey(key).flatMap {
          case Some(existing) => ZIO.succeed(existing)
          case None           => build(req).flatMap(submit)
        })

  /** Enqueues one job per payload, for example the rows of a CSV file. Everything is
    * checked before the first job is enqueued, so a bad request enqueues nothing. The jobs
    * can start now, at a time, or be spread evenly over a period. */
  def enqueueMany(req: BulkEnqueue): IO[ApiError, BulkResult] =
    val n = req.payloads.size
    for
      _     <- ZIO.when(n == 0)(ZIO.fail(BadRequest("there are no payloads")))
      _     <- ZIO.when(n > Jobs.maxBulk)(ZIO.fail(BadRequest(s"at most ${Jobs.maxBulk} jobs at a time")))
      _     <- ZIO.when(req.runAt.isDefined && req.delaySeconds.isDefined)(
                 ZIO.fail(BadRequest("give runAt or delaySeconds, not both")))
      _     <- ZIO.when(req.spreadSeconds.exists(_ < 0) || req.delaySeconds.exists(_ < 0))(
                 ZIO.fail(BadRequest("delaySeconds and spreadSeconds can not be negative")))
      _     <- ZIO.foreachDiscard(req.keyField)(f =>
                 ZIO.when(!req.payloads.exists(_.contains(f)))(ZIO.fail(BadRequest(s"no payload has the field '$f'"))))
      now   <- Time.now
      first  = req.runAt.getOrElse(now + req.delaySeconds.getOrElse(0L) * 1000)
      spread = req.spreadSeconds.getOrElse(0L) * 1000
      times  = (0 until n).map(i => if n <= 1 || spread == 0 then first else first + spread * i / (n - 1))
      reqs   = req.payloads.zip(times).zipWithIndex.map { case ((payload, at), i) =>
                 EnqueueRequest(
                   queue = req.queue,
                   handler = req.handler,
                   payload = payload,
                   key = req.keyField.flatMap(payload.get).filter(_.nonEmpty),
                   runAt = Option.when(at > now)(at),
                   retry = req.retry,
                   idempotencyKey = req.idempotencyPrefix.map(_.trim).filter(_.nonEmpty).map(p => s"$p-${i + 1}"))
               }
      _     <- build(reqs.head) // the queue, handler and retry rules are the same for all
      jobs  <- ZIO.foreachPar(reqs)(enqueue).withParallelism(64)
      old    = jobs.count(_.createdAt < now)
    yield BulkResult(n - old, old, jobs.headOption.map(_.id), jobs.lastOption.map(_.id), times.headOption, times.lastOption)

  /** Enqueues a job and returns a promise of its end (used to wait for a fix job). */
  def enqueueAndWatch(req: EnqueueRequest): IO[ApiError, (Job, Promise[String, Unit])] =
    def watched(job: Job) =
      for
        promise <- completions.watch(job.id)
        latest  <- store.get(job.id).map(_.getOrElse(job))
        // It may have ended before we watched it: then answer now.
        _       <- ZIO.when(latest.status.isFinished)(
                     if latest.status == JobStatus.Succeeded then promise.succeed(())
                     else promise.fail(s"${latest.id} ${latest.status}${latest.error.fold("")(e => s": $e")}"))
      yield (latest, promise)
    req.idempotencyKey.map(_.trim).filter(_.nonEmpty) match
      case Some(key) =>
        once.withPermit(store.byIdempotencyKey(key).flatMap {
          case Some(existing) => watched(existing)
          case None => build(req).flatMap(job => completions.watch(job.id) *> submit(job).flatMap(watched))
        })
      case None => build(req).flatMap(job => completions.watch(job.id) *> submit(job).flatMap(watched))

  private def submit(job: Job): IO[ApiError, Job] =
    {
      if job.status == JobStatus.Scheduled then
        store.save(job).orDie *> scheduler.schedule(job).as(job)
      else
        queues.enqueue(job).orDie.flatMap { result =>
          if result.status == JobStatus.Dropped then
            ZIO.fail(Rejected(s"queue '${job.queue}' is full; job ${job.id} was dropped"))
          else ZIO.succeed(result)
        }
    }

  def details(id: String): IO[ApiError, JobDetails] =
    for
      job      <- find(id)
      timeline <- store.timeline(id)
      effects  <- store.sideEffects(id)
      children <- store.children(id)
    yield JobDetails(job, timeline, effects, children)

  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]] =
    store.list(queue, status, limit)

  /** Rule 1: a running job can NOT be deleted (409). Stop or interrupt it first. */
  def delete(id: String): IO[ApiError, Unit] =
    for
      job  <- find(id)
      busy <- running.isRunning(id)
      _    <- ZIO.when(busy || job.status == JobStatus.Running)(
                ZIO.fail(Conflict(s"job $id is running; stop or interrupt it first"))
              )
      _    <- scheduler.cancel(id)
      _    <- store.delete(id).orDie
    yield ()

  /** Stop = interrupt the job, then undo its side effects in reverse order. */
  def stop(id: String): IO[ApiError, Job] = halt(id, StopMode.Stop)

  /** Interrupt = just interrupt the job; its side effects stay. */
  def interrupt(id: String): IO[ApiError, Job] = halt(id, StopMode.Interrupt)

  private def halt(id: String, mode: StopMode): IO[ApiError, Job] =
    for
      _       <- find(id)
      stopped <- running.stop(id, mode)
      _       <- ZIO.when(!stopped)(ZIO.fail(Conflict(s"job $id is not running")))
      job     <- find(id)
    yield job

  /** Gives a scheduled job (once or recurring) a new time; the new timing replaces the old.
    * A job that is no longer scheduled (it started, or was deleted) is a 409. */
  def reschedule(id: String, req: RescheduleRequest): IO[ApiError, Job] =
    for
      job  <- find(id)
      _    <- ZIO.when(job.status != JobStatus.Scheduled)(
                ZIO.fail(Conflict(s"job $id is ${job.status}; only scheduled jobs can be rescheduled")))
      now  <- Time.now
      plan <- ZIO.fromEither(Timing.plan(req.delaySeconds, req.runAt, req.runAtLocal, req.everySeconds,
                req.cron, req.timeZone, now)).mapError(BadRequest(_))
      p    <- ZIO.fromOption(plan).orElseFail(BadRequest(
                "give the new time: delaySeconds, runAt, runAtLocal, everySeconds or cron"))
      held <- scheduler.cancel(id)
      _    <- ZIO.when(!held)(ZIO.fail(Conflict(s"job $id is starting right now; it can not be rescheduled")))
      moved = job.copy(runAt = Some(p.runAt), everySeconds = p.everySeconds, cron = p.cron,
                timeZone = p.timeZone, updatedAt = now)
      _    <- store.update(moved)
      _    <- recorder.event(id, EventKind.Rescheduled, s"was ${Timing.describe(job)}; now ${Timing.describe(moved)}")
      _    <- scheduler.schedule(moved)
    yield moved

  /** Runs a scheduled job now. A job that runs once runs now instead of later; a recurring
    * one gets one extra run now and keeps its schedule. Returns the job that runs. */
  def runNow(id: String): IO[ApiError, Job] =
    find(id).flatMap { job =>
      if job.status != JobStatus.Scheduled then
        ZIO.fail(Conflict(s"job $id is ${job.status}; only scheduled jobs can be run now"))
      else if job.isRecurring then scheduler.runOnce(job)
      else reschedule(id, RescheduleRequest(delaySeconds = Some(0)))
    }

  private def find(id: String): IO[ApiError, Job] =
    store.get(id).someOrFail(NotFound(s"no job with id $id"))

object Jobs:
  val maxBulk = 100000
