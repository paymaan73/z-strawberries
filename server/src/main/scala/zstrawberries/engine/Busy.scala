// What one engine runs right now, for the Busy page: every running job with its start,
// attempt, progress, newest timeline line and the CPU and memory it used so far, and the
// pull worker that holds it when it is a job of an external queue.
package zstrawberries.engine

import zio.*
import zstrawberries.model.{BusyJob, EventKind}

object Busy:
  def rows(engine: Engine): UIO[List[BusyJob]] =
    for
      now  <- Time.now
      all  <- engine.running.all
      used  = ResourceUse.live
      rows <- ZIO.foreach(all) { r =>
                val started = r.job
                for
                  job   <- engine.store.get(started.id).map(_.getOrElse(started))
                  line  <- engine.store.timeline(started.id)
                  last  <- r.activity.get
                  stuck <- r.stuckSince.get
                  held  <- engine.leases.workerOf(started.id)
                yield
                  val u   = used.get(started.id)
                  // Progress has its own column: "doing now" is the newest other line.
                  val said = line.filterNot(_.kind == EventKind.Progress).lastOption
                  val max = engine.queues.config(job.queue).fold(job.attempts)(_.maxAttempts)
                  BusyJob(
                    id = job.id,
                    project = engine.project,
                    queue = job.queue,
                    handler = job.handler,
                    node = engine.node,
                    startedAt = started.updatedAt, // the run's start: Runner set it when it began
                    runningMillis = (now - started.updatedAt).max(0L),
                    attempt = job.attempts.max(1),
                    maxAttempts = max.max(job.attempts),
                    progress = job.progress,
                    key = job.key,
                    activity = said.map(e =>
                      (if e.kind == EventKind.Log then e.message else s"${e.kind}: ${e.message}")
                        .take(300)),
                    activityAt = line.lastOption.map(_.at),
                    cpuMillis = u.fold(0L)(_.cpuMillis),
                    allocatedBytes = u.fold(0L)(_.allocatedBytes),
                    peakRssBytes = u.fold(0L)(_.peakRssBytes),
                    priority = job.priority,
                    idleSeconds = ((now - last) / 1000).max(0L),
                    stuck = stuck.isDefined,
                    stuckAfterSeconds = StuckWatch.limitOf(job, engine.queues.config(job.queue)),
                    maxRuntimeSeconds = job.maxRuntimeSeconds
                      .orElse(engine.queues.config(job.queue).flatMap(_.maxRuntimeSeconds)),
                    worker = held
                  )
              }
    yield rows.sortBy(r => (-r.runningMillis, r.id))
