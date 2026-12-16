// Builds new Job values: from an API request, or as one run of a recurring job.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

object JobFactory:
  /** Left = the request's timing is wrong (bad zone, cron or date). */
  def fromRequest(req: EnqueueRequest): IO[String, Job] =
    for
      id   <- Random.nextUUID
      now  <- Time.now
      plan <- ZIO.fromEither(Timing.firstRun(req, now))
      once <- ZIO.fromEither(Unique.of(req))
      prio <- ZIO.fromEither(req.priority.fold(Right(Priority.normal))(Priority.check))
      at    = plan.map(_.runAt)
    yield Job(
      id = id.toString,
      queue = req.queue,
      handler = req.handler,
      payload = req.payload,
      key = req.key,
      status = if at.isDefined then JobStatus.Scheduled else JobStatus.Enqueued,
      attempts = 0,
      progress = 0,
      parentId = None,
      runAt = at,
      everySeconds = plan.flatMap(_.everySeconds),
      cron = plan.flatMap(_.cron),
      error = None,
      createdAt = now,
      updatedAt = now,
      timeZone = plan.flatMap(_.timeZone),
      retry = req.retry,
      idempotencyKey = req.idempotencyKey.map(_.trim).filter(_.nonEmpty),
      priority = prio,
      unique = once,
      maxRuntimeSeconds = req.maxRuntimeSeconds,
      stuckAfterSeconds = req.stuckAfterSeconds
    )

  /** One run of a recurring job: a normal job that remembers its template as parent. It
    * keeps the template's priority, limits and unique key (see JobScheduler). */
  def runOf(template: Job): UIO[Job] =
    for
      id  <- Random.nextUUID
      now <- Time.now
    yield template.copy(
      id = id.toString,
      status = JobStatus.Enqueued,
      parentId = Some(template.id),
      runAt = None,
      everySeconds = None,
      cron = None,
      timeZone = None,
      idempotencyKey = None, // each run is its own job
      checkpoints = Map.empty,
      runStartedAt = None,
      createdAt = now,
      updatedAt = now
    )
