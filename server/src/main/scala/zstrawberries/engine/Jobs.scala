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
    handlers: Handlers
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
      _   <- ZIO.foreachDiscard(req.cron)(c => ZIO.fromEither(Timing.checkCron(c)))
               .mapError(e => BadRequest(s"bad cron: $e"))
      job <- JobFactory.fromRequest(withKey(req))
    yield job

  // A queue may take the partition key from a payload field (emails: app_id).
  private def withKey(req: EnqueueRequest): EnqueueRequest =
    val field = queues.config(req.queue).flatMap(_.keyField)
    if req.key.isDefined then req
    else req.copy(key = field.flatMap(req.payload.get))

  def enqueue(req: EnqueueRequest): IO[ApiError, Job] =
    build(req).flatMap { job =>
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

  private def find(id: String): IO[ApiError, Job] =
    store.get(id).someOrFail(NotFound(s"no job with id $id"))
