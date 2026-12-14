// Builds new Job values: from an API request, or as one run of a recurring job.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

object JobFactory:
  def fromRequest(req: EnqueueRequest): UIO[Job] =
    for
      id  <- Random.nextUUID
      now <- Time.now
      at   = Timing.firstRun(req, now)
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
      everySeconds = req.everySeconds,
      cron = req.cron,
      error = None,
      createdAt = now,
      updatedAt = now
    )

  /** One run of a recurring job: a normal job that remembers its template as parent. */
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
      createdAt = now,
      updatedAt = now
    )
