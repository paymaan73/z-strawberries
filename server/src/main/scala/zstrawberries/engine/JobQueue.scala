// One named queue: its waiting jobs (one pool its workers share, see WaitingJobs), its settings,
// which may change while it runs, a rate limit (a gate the workers pass before a job starts)
// and a pause switch. `partitions` is the number of workers; jobs with the same key never
// run at the same time, whichever worker takes them.
package zstrawberries.engine

import java.util.concurrent.atomic.AtomicReference
import zio.*
import zio.stm.*
import zstrawberries.model.*

final class JobQueue(
    configRef: AtomicReference[QueueConfig],
    state: TRef[WaitingJobs],
    gateRef: Ref[(Option[RateGate], Promise[Nothing, Unit])], // the gate; done when replaced
    heldRef: Ref[Int], // jobs a worker took and holds until the rate limit lets them start
    pausedRef: Ref[Option[Long]], // paused since (epoch millis): no job of this queue starts
    val workers: Ref[Vector[TRef[Boolean]]] // one stop switch per worker fiber
):
  import JobQueue.*

  /** The settings now; a running job keeps those it started with. */
  def config: QueueConfig = configRef.get

  /** Puts a job in the queue. A full BackPressure queue waits for room; a full Dropping one
    * answers Full; a full Sliding one drops its oldest waiting jobs to make room. */
  def offer(job: Job): UIO[Offer] =
    val size = PayloadSize.of(job.payload)
    Time.now.flatMap { now =>
      state.get.flatMap { w =>
        if w.fits(size) then state.set(w.add(job, size, now)).as(Offer.Added(Nil))
        else
          w.limits.strategy match
            case FullStrategy.BackPressure => STM.retry
            case FullStrategy.Dropping     => STM.succeed(Offer.Full)
            case FullStrategy.Sliding      =>
              val (room, dropped) = makeRoom(w, size, Nil)
              state.set(room.add(job, size, now)).as(Offer.Added(dropped))
      }.commit
    }

  // Drops the oldest jobs until the new one fits (an empty queue always fits).
  @annotation.tailrec
  private def makeRoom(w: WaitingJobs, size: Long, dropped: List[(Job, String)])
      : (WaitingJobs, List[(Job, String)]) =
    if w.fits(size) then (w, dropped.reverse)
    else
      w.oldest match
        case None => (w, dropped.reverse)
        case Some((old, rest)) =>
          val why = if w.limits.capacity.exists(w.size >= _) then "pushed out by a newer job"
                    else "pushed out by a newer job (memory limit)"
          makeRoom(rest, size, (old, why) :: dropped)

  /** The next job to start, waiting until there is one; None once `stop` is set. */
  def take(stop: TRef[Boolean]): UIO[Option[Job]] =
    stop.get.flatMap { stopped =>
      if stopped then STM.succeed(None)
      else
        state.get.flatMap(_.take match
          case Some((job, next)) => state.set(next).as(Some(job))
          case None              => STM.retry)
    }.commit

  /** The next job to start if there is one now, without waiting (a pull worker's lease). */
  def tryTake: UIO[Option[Job]] =
    state.modify(w => w.take.fold((Option.empty[Job], w))((job, next) => (Some(job), next))).commit

  /** True once a job could be taken: retries until then (STM), for a lease that waits. */
  def hasNext: USTM[Boolean] = state.get.map(_.take.isDefined)

  /** Reserves a start under the rate limit if one is free now; false (nothing reserved) if
    * the next free start is later. Always true without a rate limit. */
  def tryRate: UIO[Boolean] = gateRef.get.flatMap(_._1.fold(ZIO.succeed(true))(_.tryPass))

  /** The worker is done with this job: the next job of its key may start. */
  def release(job: Job): UIO[Unit] =
    ZIO.foreachDiscard(job.key)(k => state.update(_.release(k)).commit)

  /** Takes every waiting job out, in the order they would have started. */
  def takeAll: UIO[List[Job]] = state.modify(_.takeAll).commit

  def laneSizes: UIO[List[Int]] = state.get.commit.map(_.lanes(config.partitions))

  /** Jobs taken by a worker that wait for the rate limit: still waiting, not running. */
  def held: UIO[Int] = heldRef.get

  def waiting: UIO[Int] = state.get.commit.map(_.size).zipWith(held)(_ + _)

  def waitingBytes: UIO[Long] = state.get.commit.map(_.bytes)

  /** Waits for `first` (the server's quiet switch, the pause), then for the rate limit (if
    * any), while the job counts as held. */
  def passGate(first: UIO[Unit] = ZIO.unit): UIO[Unit] =
    ZIO.acquireReleaseWith(heldRef.update(_ + 1))(_ => heldRef.update(_ - 1))(_ =>
      first *> passRate)

  /** The rate limit of the settings now. A worker that waits for the old limit when a new
    * one comes in waits for the new one instead (so lifting a limit frees it at once). */
  def passRate: UIO[Unit] =
    gateRef.get.flatMap { (gate, replaced) =>
      gate.fold(ZIO.unit)(_.pass.raceEither(replaced.await).flatMap {
        case Left(_)  => ZIO.unit
        case Right(_) => passRate
      })
    }

  def pausedSince: UIO[Option[Long]] = pausedRef.get
  def setPaused(since: Option[Long]): UIO[Unit] = pausedRef.set(since)

  /** Returns at once unless the queue is paused; then waits until it is resumed. Like the
    * server's quiet switch, it is passed before a job and before each new attempt. */
  def unpaused: UIO[Unit] =
    pausedRef.get.flatMap(p => if p.isDefined then ZIO.sleep(100.millis) *> unpaused else ZIO.unit)

  /** New settings, at once: limits and order apply to the next job in, the rate limit to the
    * next start, the rest to the next job that starts. WaitingJobs jobs stay where they are. */
  def change(next: QueueConfig): UIO[Unit] =
    for
      old <- ZIO.succeed(configRef.getAndSet(next))
      _   <- state.update(_.copy(limits = Limits.of(next))).commit
      _   <- ZIO.when(old.rateLimit != next.rateLimit)(
               for
                 gate <- ZIO.foreach(next.rateLimit)(RateGate.make)
                 done <- Promise.make[Nothing, Unit]
                 prev <- gateRef.getAndSet(gate -> done)
                 _    <- prev._2.succeed(())
               yield ())
    yield ()

object JobQueue:
  enum Offer:
    case Added(dropped: List[(Job, String)]) // in; and the jobs a Sliding queue dropped for it
    case Full                                // a full Dropping queue: not in

  def make(config: QueueConfig): UIO[JobQueue] =
    for
      state   <- TRef.make(WaitingJobs.empty(Limits.of(config))).commit
      gate    <- ZIO.foreach(config.rateLimit)(RateGate.make)
                   .zip(Promise.make[Nothing, Unit]).flatMap(Ref.make(_))
      held    <- Ref.make(0)
      paused  <- Ref.make(Option.empty[Long])
      workers <- Ref.make(Vector.empty[TRef[Boolean]])
    yield JobQueue(AtomicReference(config), state, gate, held, paused, workers)

/** At most `jobs` starts in any `perSeconds` seconds, as a sliding window: up to `jobs` start
  * at once, and each start after that waits until the start `jobs` places before it is
  * `perSeconds` old. A worker reserves its start time before its job starts, so the workers
  * of all lanes together keep to the limit and wait their turn in order. (A token bucket
  * would let up to twice the limit start in one window: a full bucket plus its refill.) */
final class RateGate(limit: RateLimit, starts: Ref[Vector[Long]]): // the latest start times, oldest first
  private val window = limit.perSeconds * 1000000000L
  private val most   = limit.jobs.max(1)

  def pass: UIO[Unit] =
    Clock.nanoTime.flatMap { now =>
      starts.modify { times =>
        if times.size < most then (0L, times :+ now)
        else
          val at = (times.head + window).max(now)
          (at - now, times.tail :+ at)
      }
    }.flatMap(wait => ZIO.sleep(Duration.fromNanos(wait)).when(wait > 0).unit)

  /** Takes a start only when it is free now: true, and the start is counted; else false. */
  def tryPass: UIO[Boolean] =
    Clock.nanoTime.flatMap { now =>
      starts.modify { times =>
        if times.size < most then (true, times :+ now)
        else if times.head + window <= now then (true, times.tail :+ now)
        else (false, times)
      }
    }

object RateGate:
  def make(limit: RateLimit): UIO[RateGate] = Ref.make(Vector.empty[Long]).map(RateGate(limit, _))
