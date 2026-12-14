// Scheduled jobs: one sleeping fiber per job that wakes up at runAt and enqueues it.
package zstrawberries.engine

import java.time.Instant
import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class JobScheduler(
    sleepers: Ref[Map[String, Fiber.Runtime[Nothing, Unit]]],
    store: JobStore,
    recorder: Recorder,
    queues: QueueManager
):
  /** The job is already stored with status Scheduled and a runAt time. */
  def schedule(job: Job): UIO[Unit] =
    val at = job.runAt.getOrElse(0L)
    for
      _     <- recorder.event(job.id, EventKind.Scheduled, Timing.describe(job))
      fiber <- (Time.sleepUntil(at) *> fire(job)).forkDaemon
      _     <- sleepers.update(_ + (job.id -> fiber))
    yield ()

  /** Cancels a scheduled job (used by delete). False if it was not scheduled. */
  def cancel(id: String): UIO[Boolean] =
    sleepers.modify(all => (all.get(id), all - id)).flatMap {
      case Some(fiber) => fiber.interrupt.as(true)
      case None        => ZIO.succeed(false)
    }

  /** One extra run of a recurring job, now; its schedule stays as it is. Returns the run. */
  def runOnce(template: Job): UIO[Job] =
    for
      run <- JobFactory.runOf(template)
      _   <- recorder.event(template.id, EventKind.ChildAdded, s"run ${run.id}, started by hand")
      _   <- queues.enqueue(run).ignoreLogged
    yield run

  private def fire(job: Job): UIO[Unit] =
    sleepers.update(_ - job.id) *> (if job.isRecurring then fireRecurring(job) else fireOnce(job))

  private def fireOnce(job: Job): UIO[Unit] = queues.enqueue(job).ignoreLogged

  // A recurring job is a template: each time it fires we enqueue a new run
  // (a child of the template), then schedule the template again.
  private def fireRecurring(template: Job): UIO[Unit] =
    for
      run  <- JobFactory.runOf(template)
      _    <- recorder.event(template.id, EventKind.ChildAdded, s"run ${run.id}")
      _    <- queues.enqueue(run).ignoreLogged
      now  <- Time.now
      next  = Timing.nextRun(template, template.runAt.getOrElse(now), now)
      again = template.copy(runAt = Some(next), updatedAt = now)
      _    <- store.update(again)
      _    <- schedule(again)
    yield ()

object JobScheduler:
  def make(store: JobStore, recorder: Recorder, queues: QueueManager): UIO[JobScheduler] =
    Ref.make(Map.empty[String, Fiber.Runtime[Nothing, Unit]])
      .map(sleepers => JobScheduler(sleepers, store, recorder, queues))
