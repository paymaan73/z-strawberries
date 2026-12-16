// The registry of running jobs: who runs right now, what each did last, and how to stop,
// interrupt or force kill them.
package zstrawberries.engine

import zio.*
import zstrawberries.model.Job

/** What an interruption means for the job. */
enum StopMode:
  case Stop      // revert the side effects, status Stopped
  case Interrupt // keep the side effects, status Interrupted
  case Cancel    // revert the side effects, status Cancelled (lost a race, sibling failed)
  case Limit     // its total runtime limit ended it: keep the side effects, status Failed

/** Why a job is ended without waiting for its fiber: the error code and the job's error. */
final case class Kill(code: String, message: String)

final case class RunningJob(
    job: Job,
    fiber: Fiber.Runtime[Throwable, Unit], // the fiber that runs the handler
    mode: Ref[Option[StopMode]],           // set by stop/interrupt before interrupting
    finished: Promise[Nothing, Unit],      // completed after the revert is done
    kill: Promise[Nothing, Kill],          // completed to close the job at once (force kill)
    activity: Ref[Long],                   // its newest timeline line or heartbeat, epoch millis
    stuckSince: Ref[Option[Long]],         // set while it has had no activity for too long
    killAfter: Duration                    // how long a stop waits before it force kills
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
  def get(id: String): UIO[Option[RunningJob]] = ref.get.map(_.get(id))
  def count(queue: String): UIO[Int]      = ref.get.map(_.values.count(_.job.queue == queue))
  /** The running jobs of one queue, or of all queues. */
  def ids(queue: Option[String]): UIO[List[String]] =
    ref.get.map(_.values.filter(r => queue.forall(_ == r.job.queue)).map(_.job.id).toList)

  /** The job did something (a timeline line, a heartbeat): it is not stuck. */
  def touch(id: String, at: Long): UIO[Unit] =
    ref.get.flatMap(_.get(id).fold(ZIO.unit)(_.activity.update(_.max(at))))

  /** Interrupts a running job and waits until it is fully finished. False if not running.
    * A job whose fiber has not ended `killAfter` after the interruption is force killed:
    * closed as Failed at once, its fiber left behind (see Runner). */
  def stop(id: String, mode: StopMode): UIO[Boolean] =
    ref.get.map(_.get(id)).flatMap {
      case None          => ZIO.succeed(false)
      case Some(running) =>
        for
          _     <- running.mode.set(Some(mode))
          _     <- running.fiber.interruptFork
          ended <- running.fiber.await.timeout(running.killAfter)
          what   = mode.toString.toLowerCase
          _     <- ZIO.when(ended.isEmpty)(running.kill.succeed(Kill(RunningJobs.killedCode,
                     s"force killed: it did not respond to the $what within " +
                       s"${running.killAfter.toSeconds} s")))
          _     <- running.finished.await
        yield true
    }

  /** Ends a running job at once, as Failed, without waiting for its fiber. False if it is
    * not running. */
  def kill(id: String, why: String): UIO[Boolean] =
    ref.get.map(_.get(id)).flatMap {
      case None => ZIO.succeed(false)
      case Some(running) =>
        running.kill.succeed(Kill(RunningJobs.killedCode, s"force killed: $why")) *>
          running.finished.await.as(true)
    }

object RunningJobs:
  /** The error code of a job that was force killed. */
  val killedCode = "killed"

  def make(work: WorkSwitch): UIO[RunningJobs] = Ref.make(Map.empty[String, RunningJob]).map(RunningJobs(_, work))
