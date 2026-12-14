// All queues: puts jobs into the right lane and runs one worker fiber per lane.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

final class QueueManager(
    queues: Map[String, JobQueue],
    store: JobStore,
    recorder: Recorder,
    runner: Runner,
    running: RunningJobs
):
  def config(name: String): Option[QueueConfig] = queues.get(name).map(_.config)

  /** Stores the job as Enqueued (waits for the disk), then puts it in its lane. */
  def enqueue(job: Job): Task[Job] =
    for
      now     <- Time.now
      ready    = job.copy(status = JobStatus.Enqueued, updatedAt = now)
      _       <- store.save(ready)
      _       <- recorder.event(job.id, EventKind.Enqueued, laneText(ready))
      _       <- JobMetrics.jobEnqueued(job.queue)
      added   <- push(ready)
      dropped  = ready.copy(status = JobStatus.Dropped)
      result  <- if added then ZIO.succeed(ready)
                 else markDropped(ready, "the queue is full").as(dropped)
    yield result

  /** Puts an already stored job in its lane. False if a full Dropping queue dropped it. */
  def push(job: Job): UIO[Boolean] =
    queues.get(job.queue) match
      case None        => markFailed(job, s"unknown queue '${job.queue}'").as(false)
      case Some(queue) =>
        for
          lane  <- queue.laneFor(job)
          _     <- ZIO.when(queue.config.strategy == FullStrategy.Sliding)(makeRoom(lane))
          added <- lane.offer(job) // a full BackPressure lane makes us wait here
        yield added

  // A sliding queue drops the oldest job silently. We want to mark it Dropped,
  // so we take the oldest out ourselves when the lane is full.
  private def makeRoom(lane: Queue[Job]): UIO[Unit] =
    ZIO.whenZIO(lane.isFull)(
      lane.poll.flatMap(ZIO.foreachDiscard(_)(old => markDropped(old, "pushed out by a newer job")))
    ).unit

  /** Every queue with its lane sizes, running jobs and job counts by status. */
  def infos: UIO[List[QueueInfo]] =
    ZIO.foreach(queues.values.toList.sortBy(_.config.name)) { queue =>
      val name = queue.config.name
      for
        lanes <- queue.laneSizes
        busy  <- running.count(name)
        jobs  <- store.list(Some(name), None, Int.MaxValue)
        counts = jobs.groupBy(_.status.toString).map((status, list) => status -> list.size)
      yield QueueInfo(queue.config, lanes.sum, busy, lanes, counts)
    }

  /** Empties the lanes of one queue, or of all: the jobs waiting there are not run. */
  def drain(queue: Option[String]): UIO[Unit] =
    ZIO.foreachDiscard(queues.values.filter(q => queue.forall(_ == q.config.name)))(q =>
      ZIO.foreachDiscard(q.lanes)(_.takeAll))

  /** One worker fiber per lane: take a job, run it, take the next one. Forever. */
  def startWorkers: URIO[Scope, Unit] =
    ZIO.foreachDiscard(queues.values) { queue =>
      ZIO.foreachDiscard(queue.lanes) { lane =>
        lane.take.flatMap(job => runIfStillWanted(job, queue.config)).forever.forkScoped
      }
    }

  // The job may have been deleted or cancelled while it waited in the lane.
  private def runIfStillWanted(job: Job, config: QueueConfig): UIO[Unit] =
    store.get(job.id).flatMap {
      case Some(current) if current.status == JobStatus.Enqueued =>
        runner.run(current, config, StopMode.Interrupt).ignore
      case _ => ZIO.unit
    }

  private def markDropped(job: Job, why: String): UIO[Unit] =
    store.update(job.copy(status = JobStatus.Dropped, error = Some(why))) *>
      recorder.event(job.id, EventKind.Dropped, why)

  private def markFailed(job: Job, why: String): UIO[Unit] =
    store.update(job.copy(status = JobStatus.Failed, error = Some(why))) *>
      recorder.event(job.id, EventKind.Failed, why)

  private def laneText(job: Job): String =
    s"queue ${job.queue}" + job.key.fold("")(key => s", key $key")

object QueueManager:
  def make(
      configs: List[QueueConfig],
      store: JobStore,
      recorder: Recorder,
      runner: Runner,
      running: RunningJobs
  ): UIO[QueueManager] =
    ZIO.foreach(configs)(c => JobQueue.make(c).map(c.name -> _))
      .map(pairs => QueueManager(pairs.toMap, store, recorder, runner, running))
