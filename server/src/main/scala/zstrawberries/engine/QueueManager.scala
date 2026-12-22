// All queues: puts jobs into their queue and runs the queue's workers (`partitions` fibers
// sharing its waiting jobs). Queues may be added, changed and removed while the engine runs
// (see reconfigure): running jobs are never interrupted by that.
package zstrawberries.engine

import java.util.concurrent.atomic.AtomicReference
import zio.*
import zio.stm.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class QueueManager(
    queues: AtomicReference[Map[String, JobQueue]],
    store: JobStore,
    recorder: Recorder,
    runner: Runner,
    running: RunningJobs,
    completions: Completions,
    work: WorkSwitch,
    labels: JobMetrics.Labels,
    clusterVersion: () => Int,
    tracks: Ref[Map[String, (Saturation.Track, QueueSaturation)]],
    workerScope: Ref[Option[Scope]], // the engine's scope: workers run there (set by startWorkers)
    changing: Semaphore,             // one change of the queues at a time
    circuits: Circuits               // jobs whose host's circuit is open are held there
):
  private def all: List[JobQueue] = queues.get.values.toList

  def config(name: String): Option[QueueConfig] = queues.get.get(name).map(_.config)

  /** The settings of every queue now, by name. */
  def configs: List[QueueConfig] = all.map(_.config).sortBy(_.name)

  /** Stores the job as Enqueued (waits for the disk), then puts it in its queue. */
  def enqueue(job: Job): Task[Job] =
    for
      now     <- Time.now
      ready    = job.copy(status = JobStatus.Enqueued, updatedAt = now)
      _       <- store.save(ready)
      _       <- recorder.event(job.id, EventKind.Enqueued, laneText(ready))
      _       <- JobMetrics.jobEnqueued(labels, job.queue)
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
                  errorCode = None, updatedAt = now, runStartedAt = None)
      _      <- store.update(again)
      _      <- recorder.event(job.id, EventKind.Retrying, why)
      _      <- JobMetrics.jobRetried(labels, job.queue)
      added  <- push(again)
      result <- if added then ZIO.succeed(again)
                else store.get(job.id).flatMap {
                  case Some(j) if j.status != JobStatus.Enqueued => ZIO.succeed(j)
                  case _ => markDropped(again, fullText(job.queue)).as(again.copy(status = JobStatus.Dropped))
                }
    yield result

  /** Puts an already stored job in its queue. False if a full Dropping queue dropped it. A
    * full BackPressure queue makes the caller wait; a full Sliding queue drops its oldest. */
  def push(job: Job): UIO[Boolean] =
    queues.get.get(job.queue) match
      case None        => markFailed(job, s"unknown queue '${job.queue}'").as(false)
      case Some(queue) =>
        queue.offer(job).flatMap {
          case JobQueue.Offer.Added(dropped) =>
            ZIO.foreachDiscard(dropped)((old, why) => markDropped(old, why)).as(true)
          case JobQueue.Offer.Full => ZIO.succeed(false)
        } <* bytesGauge(queue)

  private def bytesGauge(queue: JobQueue): UIO[Unit] =
    ZIO.when(queue.config.memoryMb.isDefined)(
      queue.waitingBytes.flatMap(JobMetrics.waitingBytes(labels, queue.config.name, _))).unit

  private def fullText(name: String): String =
    config(name).flatMap(_.memoryMb) match
      case Some(mb) => s"the queue is full (its job limit, or its memory limit of $mb MB)"
      case None     => "the queue is full"

  /** Every queue with its lane sizes, running jobs and job counts by status. */
  def infos: UIO[List[QueueInfo]] =
    ZIO.foreach(all.sortBy(_.config.name))(info)

  private def info(queue: JobQueue): UIO[QueueInfo] =
    val name = queue.config.name
    for
      lanes  <- queue.laneSizes
      held   <- queue.held // taken from a lane, waiting for the rate limit: still waiting
      parked <- circuits.heldIn(name) // held while a host's circuit is open: still waiting
      busy   <- running.count(name)
      jobs   <- store.list(Some(name), None, Int.MaxValue)
      bytes  <- queue.waitingBytes
      paused <- queue.pausedSince
      seen   <- tracks.get.map(_.get(name).map(_._2))
      stuck  <- StuckWatch.count(running, name)
      counts  = jobs.groupBy(_.status.toString).map((status, list) => status -> list.size)
    yield QueueInfo(queue.config, lanes.sum + held + parked, busy, lanes, counts, bytes, held,
      paused.isDefined, paused, seen, stuck, parked)

  /** Pauses (no job of the queue starts, running ones go on to their end, new jobs are still
    * accepted) or resumes a queue. Kept in the project's log, so it survives a restart and,
    * in a cluster, a new leader. A cluster writes it only once every node knows it. */
  def pause(name: String, on: Boolean): IO[ApiError, QueueInfo] =
    queues.get.get(name) match
      case None => ZIO.fail(NotFound(s"no queue named '$name'"))
      case Some(queue) =>
        val reached = clusterVersion()
        val needed  = zstrawberries.cluster.Protocol.queuePause
        for
          _   <- ZIO.when(reached < needed)(ZIO.fail(Conflict(
                   "the cluster is being upgraded: pausing a queue works once every node runs " +
                     s"0.10.0 or newer (cluster version $needed, now $reached)")))
          was <- queue.pausedSince
          now <- Time.now
          _   <- ZIO.when(was.isDefined != on)(
                   store.savePaused(name, on, now)
                     .mapError(e => Conflict(s"the change was not stored: ${e.getMessage}; retry"))
                     *> queue.setPaused(Option.when(on)(now))
                     *> ZIO.logInfo(s"queue $name of project ${labels.project} " +
                       (if on then "paused: no job of it starts"
                        else "resumed: its jobs start again")))
          out <- info(queue)
        yield out

  /** The paused queues of this engine, with the time each was paused. */
  def paused: UIO[List[(String, Long)]] =
    ZIO.foreach(all)(q => q.pausedSince.map(_.map(q.config.name -> _)))
      .map(_.flatten.sortBy(_._1))

  /** One saturation sample of every queue: remembered for the hints and set as gauges. */
  def sample: UIO[Unit] =
    for
      now   <- Time.now
      since <- store.waitingSince
      _     <- ZIO.foreachDiscard(all) { queue =>
                 val c = queue.config
                 for
                   waiting <- queue.waiting
                   held    <- queue.held
                   busy    <- running.count(c.name)
                   paused  <- queue.pausedSince
                   oldest   = since.get(c.name).fold(0L)((_, at) => (now - at).max(0L))
                   s        = Saturation.Sample(now, c.partitions, busy.min(c.partitions), waiting,
                                held, oldest, paused.isDefined, c.rateLimit.map(_.describe))
                   track   <- tracks.get.map(_.get(c.name).fold(Saturation.Track())(_._1).next(s))
                   view     = QueueSaturation(s.workers, s.busy, waiting, oldest / 1000,
                                track.saturatedMillis(now) / 1000, Saturation.hint(s, track))
                   _       <- tracks.update(_.updated(c.name, track -> view))
                   _       <- gauges(c.name, s, view)
                 yield ()
               }
    yield ()

  private def gauges(name: String, s: Saturation.Sample, view: QueueSaturation): UIO[Unit] =
    val m = JobMetrics
    def set(g: zio.metrics.Metric.Gauge[Double], v: Double) = m.gauge(g, labels, name, v)
    set(m.workers, s.workers.toDouble) *> set(m.busyWorkers, s.busy.toDouble) *>
      set(m.waiting, s.waiting.toDouble) *> set(m.held, s.held.toDouble) *>
      set(m.oldestWait, (s.oldestWaitMs / 1000).toDouble) *>
      set(m.paused, if s.paused then 1.0 else 0.0) *>
      set(m.saturatedFor, view.saturatedSeconds.toDouble)

  /** Sets this engine's gauges to 0 when it stops, so a node that no longer runs the project
    * does not go on reporting its last numbers (sum the series over nodes). */
  def zeroGauges: UIO[Unit] = ZIO.foreachDiscard(queues.get.keys)(zeroGauges)

  private def zeroGauges(name: String): UIO[Unit] =
    gauges(name, Saturation.Sample(0, 0, 0, 0, 0, 0, paused = false, None),
      QueueSaturation(0, 0, 0, 0, 0)) *> JobMetrics.gauge(JobMetrics.stuck, labels, name, 0)

  /** Empties one queue, or all: the jobs waiting there are not run. */
  def drain(queue: Option[String]): UIO[Unit] =
    ZIO.foreachDiscard(all.filter(q => queue.forall(_ == q.config.name)))(q =>
      q.takeAll *> bytesGauge(q)) *> circuits.drop(queue)

  /** Starts the workers of every queue, in the engine's scope. */
  def startWorkers: URIO[Scope, Unit] =
    ZIO.scope.flatMap(scope => workerScope.set(Some(scope))) *>
      ZIO.foreachDiscard(all)(q => resize(q, q.config.partitions))

  // Starts workers up to `n`, or tells the ones above `n` to stop: such a worker ends once
  // it has finished the job it runs (or holds), so no running job is interrupted.
  private def resize(queue: JobQueue, n: Int): UIO[Unit] =
    workerScope.get.flatMap {
      case None => ZIO.unit // not started yet: startWorkers starts them
      case Some(scope) =>
        queue.workers.get.flatMap { now =>
          if n > now.size then
            ZIO.foreach(Vector.fill(n - now.size)(()))(_ =>
              TRef.make(false).commit.tap(stop => worker(queue, stop).forkIn(scope)))
              .flatMap(added => queue.workers.set(now ++ added))
          else if n < now.size then
            ZIO.foreachDiscard(now.drop(n))(_.set(true).commit) *> queue.workers.set(now.take(n))
          else ZIO.unit
        }
    }

  /**
   * Applies a project's new queues without restarting its engine:
   *   - a new queue gets its workers (a pause left from a queue of the same name that was
   *     removed is cleared, so it does not come back paused);
   *   - a changed queue takes its new settings at once (limits and order for the next job
   *     in, the rate limit for the next start, timeouts and attempts for the next job that
   *     starts), and gets more workers or lets the extra ones end after their job;
   *   - a removed queue's workers end after their job. The API refuses to remove a queue
   *     that has unfinished jobs; a job that slipped in meanwhile fails with a clear error.
   * Running jobs keep the settings they started with and are never interrupted.
   */
  def reconfigure(next: List[QueueConfig]): UIO[Unit] =
    changing.withPermit {
      val now     = queues.get
      val wanted  = next.map(_.name).toSet
      val added   = next.filterNot(c => now.contains(c.name))
      val changed = next.filter(c => now.get(c.name).exists(_.config != c))
      val removed = now.values.filterNot(q => wanted(q.config.name)).toList
      for
        _ <- ZIO.foreachDiscard(added) { c =>
               for
                 q <- JobQueue.make(c)
                 _ <- clearPause(c.name, "it was added again")
                 _ <- ZIO.succeed(queues.updateAndGet(_ + (c.name -> q)))
                 _ <- resize(q, c.partitions)
                 _ <- ZIO.logInfo(s"queue ${c.name} of project ${labels.project} added")
               yield ()
             }
        _ <- ZIO.foreachDiscard(changed) { c =>
               val q = now(c.name)
               ZIO.logInfo(s"queue ${c.name} of project ${labels.project} changed, without a " +
                 s"restart: ${QueueManager.differences(q.config, c)}") *>
                 q.change(c) *> resize(q, c.partitions)
             }
        _ <- ZIO.foreachDiscard(removed)(remove)
      yield ()
    }

  private def remove(q: JobQueue): UIO[Unit] =
    val name = q.config.name
    for
      _    <- ZIO.succeed(queues.updateAndGet(_ - name))
      _    <- resize(q, 0)
      left <- q.takeAll
      _    <- ZIO.foreachDiscard(left)(j =>
                markFailed(j, s"queue $name was removed while this job waited in it; " +
                  "run it again in another queue"))
      _    <- clearPause(name, "it was removed")
      _    <- tracks.update(_ - name)
      _    <- zeroGauges(name)
      _    <- ZIO.logInfo(s"queue $name of project ${labels.project} removed" +
                (if left.isEmpty then ""
                 else s"; ${left.size} job(s) that had just come in failed"))
    yield ()

  // A pause belongs to the queue it was made for, not to its name.
  private def clearPause(name: String, why: String): UIO[Unit] =
    store.pausedQueues.map(_.contains(name)).flatMap(paused =>
      ZIO.when(paused)(
        Time.now.flatMap(now => store.savePaused(name, paused = false, now))
          .tapBoth(e =>
              ZIO.logWarning(s"queue $name: its old pause was not cleared: ${e.getMessage}"),
            _ => ZIO.logInfo(s"queue $name: its old pause was cleared ($why)"))
          .ignore)).unit

  /** One worker fiber: wait while the server is quiet or the queue is paused, take the next
    * job, wait for the rate limit, run it, take the next one, until told to stop. A job taken
    * just before the server went quiet stays with its worker (still Enqueued, counted as
    * held). */
  private def worker(queue: JobQueue, stop: TRef[Boolean]): UIO[Unit] =
    def open: UIO[Boolean] =
      stop.get.commit.flatMap { stopped =>
        if stopped then ZIO.succeed(false)
        else
          work.isQuiet.zipWith(queue.pausedSince)((q, p) => q || p.isDefined).flatMap(shut =>
            if shut then ZIO.sleep(100.millis) *> open else ZIO.succeed(true))
      }
    def loop: UIO[Unit] =
      open.flatMap {
        case false => ZIO.unit
        case true =>
          queue.take(stop).flatMap {
            case None => ZIO.unit
            case Some(job) =>
              (bytesGauge(queue) *> queue.passGate(work.awake *> queue.unpaused) *>
                admitted(job, queue)).ensuring(queue.release(job) *> circuits.done(job.id)) *> loop
          }
      }
    loop

  // A job whose host's circuit is open is held aside (docs/circuit-breaker.md), so it does
  // not hold the worker; the circuit sends it back to its queue later.
  private def admitted(job: Job, queue: JobQueue): UIO[Unit] =
    circuits.admit(job, queue.config).flatMap { blocked =>
      if blocked.isEmpty then runIfStillWanted(job, queue)
      else
        store.get(job.id).flatMap {
          case Some(current) if current.status == JobStatus.Enqueued =>
            circuits.hostsOf(current, queue.config).flatMap(all => circuits.park(current, all))
          case _ => ZIO.unit
        }
    }

  // The job may have been deleted or cancelled while it waited in the queue.
  // Its retries wait for the rate limit too (the job is running, so it is not counted held),
  // and while the server is quiet or the queue is paused no new attempt starts.
  private def runIfStillWanted(job: Job, queue: JobQueue): UIO[Unit] =
    store.get(job.id).flatMap {
      case Some(current) if current.status == JobStatus.Enqueued =>
        runner.run(current, queue.config, StopMode.Interrupt,
          work.awake *> queue.unpaused *> queue.passRate).ignore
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
      work: WorkSwitch,
      labels: JobMetrics.Labels,
      clusterVersion: () => Int,
      circuits: Circuits
  ): UIO[QueueManager] =
    for
      pairs  <- ZIO.foreach(configs)(c => JobQueue.make(c).map(c.name -> _))
      // Paused queues stay paused after a restart or on a new leader: before any worker starts.
      paused <- store.pausedQueues
      _      <- ZIO.foreachDiscard(pairs)((name, q) => q.setPaused(paused.get(name)))
      // The pause of a queue that is gone would come back with a new queue of that name.
      now    <- Time.now
      _      <- ZIO.foreachDiscard(paused.keySet -- configs.map(_.name))(name =>
                  store.savePaused(name, paused = false, now).ignoreLogged)
      tracks <- Ref.make(Map.empty[String, (Saturation.Track, QueueSaturation)])
      scope  <- Ref.make(Option.empty[Scope])
      lock   <- Semaphore.make(1)
    yield QueueManager(AtomicReference(pairs.toMap), store, recorder, runner, running, completions,
      work, labels, clusterVersion, tracks, scope, lock, circuits)

  /** What changed between two settings of a queue, in words, for the log. */
  def differences(a: QueueConfig, b: QueueConfig): String =
    val pairs = a.productElementNames.zip(a.productIterator).zip(b.productIterator)
      .collect { case ((field, x), y) if x != y => s"$field $x -> $y" }.toList
    if pairs.isEmpty then "nothing" else pairs.mkString(", ")
