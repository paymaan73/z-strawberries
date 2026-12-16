// The registry of running jobs: who runs right now, and how to stop or interrupt them.
package zstrawberries.engine

import zio.*
import zstrawberries.model.Job

/** What an interruption means for the job. */
enum StopMode:
  case Stop      // revert the side effects, status Stopped
  case Interrupt // keep the side effects, status Interrupted
  case Cancel    // revert the side effects, status Cancelled (lost a race, sibling failed)

final case class RunningJob(
    job: Job,
    fiber: Fiber.Runtime[Throwable, Unit], // the fiber that runs the handler
    mode: Ref[Option[StopMode]],           // set by stop/interrupt before interrupting
    finished: Promise[Nothing, Unit]       // completed after the revert is done
)

final class RunningJobs(ref: Ref[Map[String, RunningJob]], work: WorkSwitch):
  // The server-wide count (for a graceful stop) follows this engine's map.
  def add(r: RunningJob): UIO[Unit] =
    ref.modify(m => (!m.contains(r.job.id), m + (r.job.id -> r))).flatMap(n => ZIO.succeed(if n then work.started()))
  def remove(id: String): UIO[Unit] =
    ref.modify(m => (m.contains(id), m - id)).flatMap(had => ZIO.succeed(if had then work.ended()))
  def isRunning(id: String): UIO[Boolean] = ref.get.map(_.contains(id))
  /** Every running job, as it was when its run started. */
  def all: UIO[List[RunningJob]]          = ref.get.map(_.values.toList)
  def count(queue: String): UIO[Int]      = ref.get.map(_.values.count(_.job.queue == queue))
  /** The running jobs of one queue, or of all queues. */
  def ids(queue: Option[String]): UIO[List[String]] =
    ref.get.map(_.values.filter(r => queue.forall(_ == r.job.queue)).map(_.job.id).toList)

  /** Interrupts a running job and waits until it is fully finished. False if not running. */
  def stop(id: String, mode: StopMode): UIO[Boolean] =
    ref.get.map(_.get(id)).flatMap {
      case None          => ZIO.succeed(false)
      case Some(running) =>
        for
          _ <- running.mode.set(Some(mode))
          _ <- running.fiber.interrupt
          _ <- running.finished.await
        yield true
    }

object RunningJobs:
  def make(work: WorkSwitch): UIO[RunningJobs] = Ref.make(Map.empty[String, RunningJob]).map(RunningJobs(_, work))
