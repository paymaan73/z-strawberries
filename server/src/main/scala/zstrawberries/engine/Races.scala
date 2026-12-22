// Race two jobs: the first to succeed wins; the loser is cancelled and its effects reverted.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class Races(
    jobs: Jobs,
    queues: QueueManager,
    runner: Runner,
    running: RunningJobs,
    store: JobStore,
    recorder: Recorder,
    work: WorkSwitch
):
  /** Stores both jobs, starts the race in the background and answers at once. */
  def start(req: RaceRequest): IO[ApiError, RaceResponse] =
    for
      a <- jobs.buildPart(req.a)
      b <- jobs.buildPart(req.b)
      // Both jobs must start at the same moment in the server: a pull worker can not race.
      _ <- ZIO.foreachDiscard(List(a, b).filter(j => queues.config(j.queue).exists(_.external)))(j =>
             ZIO.fail(ApiError.BadRequest(s"queue ${j.queue} is external: a race runs both " +
               "jobs in the server; race jobs of internal queues")))
      _ <- store.save(a).orDie *> recorder.event(a.id, EventKind.Enqueued, s"races ${b.id}")
      _ <- store.save(b).orDie *> recorder.event(b.id, EventKind.Enqueued, s"races ${a.id}")
      _ <- race(a, b).forkDaemon
    yield RaceResponse(a, b)

  // Race jobs do not wait in a lane: both must start at the same moment (once the server is
  // not quiet).
  private def race(a: Job, b: Job): UIO[Unit] =
    for
      _      <- work.awake
      fiberA <- run(a).fork
      fiberB <- run(b).fork
      winner <- fiberA.join.as(a).race(fiberB.join.as(b)).option
      _      <- winner match
                  case Some(w) =>
                    val loser = if w.id == a.id then b else a
                    recorder.event(w.id, EventKind.Log, s"won the race against ${loser.id}") *>
                      cancelLoser(loser.id)
                  case None => ZIO.logWarning(s"race ${a.id} vs ${b.id}: both failed")
    yield ()

  private def run(job: Job): IO[String, Unit] =
    val config = queues.config(job.queue).getOrElse(QueueConfig.simple(job.queue))
    runner.run(job, config, StopMode.Cancel)

  // The loser may not be registered as running yet; then try again a moment later.
  private def cancelLoser(id: String): UIO[Unit] =
    running.stop(id, StopMode.Cancel).flatMap { stopped =>
      ZIO.unless(stopped)(
        store.get(id).flatMap { job =>
          ZIO.unless(job.forall(_.status.isFinished))(ZIO.sleep(10.millis) *> cancelLoser(id))
        }
      ).unit
    }
