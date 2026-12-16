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
    running: RunningJobs,
    completions: Completions,
    work: WorkSwitch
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
                 else markDropped(ready, fullText(job.queue)).as(dropped)
    yield result

  /** Puts an ended job back in its queue to run again, from its first attempt (its saved
    * steps are kept). Returns the job as it is now: Enqueued, or Dropped by a full queue. */
  def requeue(job: Job, why: String): UIO[Job] =
    for
      now    <- Time.now
      again   = job.copy(status = JobStatus.Enqueued, attempts = 0, progress = 0, error = None,
                  errorCode = None, updatedAt = now)
      _      <- store.update(again)
      _      <- recorder.event(job.id, EventKind.Retrying, why)
      _      <- JobMetrics.jobRetried(job.queue)
      added  <- push(again)
      result <- if added then ZIO.succeed(again)
                else store.get(job.id).flatMap {
                  case Some(j) if j.status != JobStatus.Enqueued => ZIO.succeed(j)
                  case _ => markDropped(again, fullText(job.queue)).as(again.copy(status = JobStatus.Dropped))
                }
    yield result

  /** Puts an already stored job in its lane. False if a full Dropping queue dropped it.
    * With a memory limit the job first gets room for its payload, as the queue's strategy
    * says: wait for it, give up, or push the oldest waiting jobs out. */
  def push(job: Job): UIO[Boolean] =
    queues.get(job.queue) match
      case None        => markFailed(job, s"unknown queue '${job.queue}'").as(false)
      case Some(queue) =>
        for
          lane  <- queue.laneFor(job)
          room  <- queue.budget.fold(ZIO.succeed(true))(b => reserve(queue, lane, b, job))
          added <- if !room then ZIO.succeed(false)
                   else
                     (ZIO.when(queue.config.strategy == FullStrategy.Sliding)(makeRoom(queue, lane)) *>
                       lane.offer(job)) // a full BackPressure lane makes us wait here
                       .tap(ok => ZIO.unless(ok)(giveBack(queue, job)))
          _     <- bytesGauge(queue)
        yield added

  private def reserve(queue: JobQueue, lane: Queue[Job], budget: ByteBudget, job: Job): UIO[Boolean] =
    queue.config.strategy match
      case FullStrategy.BackPressure => budget.take(job).as(true)
      case FullStrategy.Dropping     => budget.tryTake(job)
      case FullStrategy.Sliding      =>
        // The oldest jobs go first: of this job's lane, then of the others.
        def loop(lanes: List[Queue[Job]]): UIO[Boolean] =
          budget.tryTake(job).flatMap {
            case true  => ZIO.succeed(true)
            case false =>
              lanes match
                case Nil => ZIO.succeed(false)
                case l :: rest =>
                  l.poll.flatMap {
                    case Some(old) =>
                      giveBack(queue, old) *> markDropped(old, "pushed out by a newer job (memory limit)") *> loop(lanes)
                    case None => loop(rest)
                  }
          }
        loop(lane :: queue.lanes.filterNot(_ eq lane).toList)

  private def giveBack(queue: JobQueue, job: Job): UIO[Unit] =
    ZIO.foreachDiscard(queue.budget)(_.give(job))

  private def bytesGauge(queue: JobQueue): UIO[Unit] =
    ZIO.foreachDiscard(queue.budget)(b => b.used.flatMap(JobMetrics.waitingBytes(queue.config.name, _)))

  private def fullText(name: String): String =
    config(name).flatMap(_.memoryMb) match
      case Some(mb) => s"the queue is full (its job limit, or its memory limit of $mb MB)"
      case None     => "the queue is full"

  // A sliding queue drops the oldest job silently. We want to mark it Dropped,
  // so we take the oldest out ourselves when the lane is full.
  private def makeRoom(queue: JobQueue, lane: Queue[Job]): UIO[Unit] =
    ZIO.whenZIO(lane.isFull)(
      lane.poll.flatMap(ZIO.foreachDiscard(_)(old =>
        giveBack(queue, old) *> markDropped(old, "pushed out by a newer job")))
    ).unit

  /** Every queue with its lane sizes, running jobs and job counts by status. */
  def infos: UIO[List[QueueInfo]] =
    ZIO.foreach(queues.values.toList.sortBy(_.config.name)) { queue =>
      val name = queue.config.name
      for
        lanes <- queue.laneSizes
        held  <- queue.held // taken from a lane, waiting for the rate limit: still waiting
        busy  <- running.count(name)
        jobs  <- store.list(Some(name), None, Int.MaxValue)
        bytes <- queue.waitingBytes
        counts = jobs.groupBy(_.status.toString).map((status, list) => status -> list.size)
      yield QueueInfo(queue.config, lanes.sum + held, busy, lanes, counts, bytes, held)
    }

  /** Empties the lanes of one queue, or of all: the jobs waiting there are not run. */
  def drain(queue: Option[String]): UIO[Unit] =
    ZIO.foreachDiscard(queues.values.filter(q => queue.forall(_ == q.config.name)))(q =>
      ZIO.foreachDiscard(q.lanes)(_.takeAll.flatMap(ZIO.foreachDiscard(_)(giveBack(q, _)))) *> bytesGauge(q))

  /** One worker fiber per lane: take a job, wait while the server is quiet and for the rate
    * limit, run it, take the next one. Forever. A job taken while the server is quiet stays
    * with its worker (still Enqueued, counted as held), so the lane keeps its order. */
  def startWorkers: URIO[Scope, Unit] =
    ZIO.foreachDiscard(queues.values) { queue =>
      ZIO.foreachDiscard(queue.lanes) { lane =>
        lane.take
          .tap(job => giveBack(queue, job) *> bytesGauge(queue))
          .flatMap(job => queue.passGate(work.awake) *> runIfStillWanted(job, queue))
          .forever.forkScoped
      }
    }

  // The job may have been deleted or cancelled while it waited in the lane.
  // Its retries wait for the rate limit too (the job is running, so it is not counted held),
  // and while the server is quiet no new attempt starts.
  private def runIfStillWanted(job: Job, queue: JobQueue): UIO[Unit] =
    store.get(job.id).flatMap {
      case Some(current) if current.status == JobStatus.Enqueued =>
        runner.run(current, queue.config, StopMode.Interrupt,
          work.awake *> ZIO.foreachDiscard(queue.gate)(_.pass)).ignore
      case _ => ZIO.unit
    }

  private def markDropped(job: Job, why: String): UIO[Unit] =
    val dropped = job.copy(status = JobStatus.Dropped, error = Some(why))
    store.update(dropped) *> recorder.event(job.id, EventKind.Dropped, why) *> completions.touched(dropped)

  private def markFailed(job: Job, why: String): UIO[Unit] =
    val failed = job.copy(status = JobStatus.Failed, error = Some(why))
    store.update(failed) *> recorder.event(job.id, EventKind.Failed, why) *> completions.touched(failed)

  private def laneText(job: Job): String =
    s"queue ${job.queue}" + job.key.fold("")(key => s", key $key")

object QueueManager:
  def make(
      configs: List[QueueConfig],
      store: JobStore,
      recorder: Recorder,
      runner: Runner,
      running: RunningJobs,
      completions: Completions,
      work: WorkSwitch
  ): UIO[QueueManager] =
    ZIO.foreach(configs)(c => JobQueue.make(c).map(c.name -> _))
      .map(pairs => QueueManager(pairs.toMap, store, recorder, runner, running, completions, work))
