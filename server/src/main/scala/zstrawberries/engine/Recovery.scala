// Crash recovery on start: put back every job that still had work to do.
// Jobs that were Running are run AGAIN (at least once, like Sidekiq).
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.JobStatus.*
import zstrawberries.store.JobStore

object Recovery:
  def run(
      store: JobStore,
      queues: QueueManager,
      scheduler: JobScheduler,
      flows: Flows,
      recorder: Recorder
  ): UIO[Int] =
    for
      jobs <- store.unfinished
      // Flow parents first, so their children's results are watched before they run.
      _    <- ZIO.foreachDiscard(jobs.filter(_.status == Waiting))(flows.resume)
      _    <- ZIO.foreachDiscard(jobs) { job =>
                job.status match
                  case Scheduled => scheduler.schedule(job)
                  case Enqueued  => queues.push(job).unit
                  case Running   =>
                    val again = job.copy(status = Enqueued)
                    recorder.event(job.id, EventKind.Recovered,
                      "was running when the server stopped; enqueued again") *>
                      store.update(again) *> queues.push(again).unit
                  case _ => ZIO.unit
              }
      _    <- ZIO.when(jobs.nonEmpty)(ZIO.logInfo(s"recovery: ${jobs.size} unfinished jobs back"))
    yield jobs.size
