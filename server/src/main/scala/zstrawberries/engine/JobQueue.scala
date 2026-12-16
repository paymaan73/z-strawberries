// One named queue = several lanes (partitions). Each lane is its own ZIO Queue. A queue may
// also have a rate limit (a gate the workers pass before a job starts) and a memory limit
// (a budget of bytes the payloads of its waiting jobs share).
package zstrawberries.engine

import zio.*
import zio.stm.*
import zstrawberries.model.*

final class JobQueue(
    val config: QueueConfig,
    val lanes: Vector[Queue[Job]],
    next: Ref[Int],
    val gate: Option[RateGate],
    val budget: Option[ByteBudget],
    heldRef: Ref[Int], // jobs a worker took and holds until the rate limit lets them start
    pausedRef: Ref[Option[Long]] // paused since (epoch millis): no job of this queue starts
):
  /** Same key -> same lane (so in order). No key -> the next lane, round robin. */
  def laneFor(job: Job): UIO[Queue[Job]] =
    job.key match
      case Some(key) => ZIO.succeed(lanes(Math.floorMod(key.hashCode, lanes.size)))
      case None      => next.getAndUpdate(_ + 1).map(n => lanes(Math.floorMod(n, lanes.size)))

  // Queue.size is negative while a worker waits in `take`, so count at least 0 per lane.
  def laneSizes: UIO[List[Int]] = ZIO.foreach(lanes.toList)(_.size).map(_.map(_.max(0)))

  /** Jobs taken from their lane that wait for the rate limit: still waiting, not running. */
  def held: UIO[Int] = heldRef.get

  def waiting: UIO[Int] = laneSizes.map(_.sum).zipWith(held)(_ + _)

  /** Waits for `first` (the server's quiet switch), then for the rate limit (if any), while
    * the job counts as held. */
  def passGate(first: UIO[Unit] = ZIO.unit): UIO[Unit] =
    ZIO.acquireReleaseWith(heldRef.update(_ + 1))(_ => heldRef.update(_ - 1))(_ =>
      first *> ZIO.foreachDiscard(gate)(_.pass))

  def waitingBytes: UIO[Long] = budget.fold(ZIO.succeed(0L))(_.used)

  def pausedSince: UIO[Option[Long]] = pausedRef.get
  def setPaused(since: Option[Long]): UIO[Unit] = pausedRef.set(since)

  /** Returns at once unless the queue is paused; then waits until it is resumed. Like the
    * server's quiet switch, it is passed before a job and before each new attempt. */
  def unpaused: UIO[Unit] =
    pausedRef.get.flatMap(p => if p.isDefined then ZIO.sleep(100.millis) *> unpaused else ZIO.unit)

object JobQueue:
  def make(config: QueueConfig): UIO[JobQueue] =
    for
      lanes  <- ZIO.foreach(Vector.range(0, config.partitions.max(1)))(_ => makeLane(config))
      next   <- Ref.make(0)
      gate   <- ZIO.foreach(config.rateLimit)(RateGate.make)
      budget <- ZIO.foreach(config.memoryMb)(mb => ByteBudget.make(mb.toLong * 1024 * 1024))
      held   <- Ref.make(0)
      paused <- Ref.make(Option.empty[Long])
    yield JobQueue(config, lanes, next, gate, budget, held, paused)

  // Unbounded, or bounded with one of the three ZIO strategies for a full queue.
  // The capacity is shared by the lanes: each lane gets its part.
  private def makeLane(config: QueueConfig): UIO[Queue[Job]] =
    config.capacity match
      case None        => Queue.unbounded[Job]
      case Some(total) =>
        val perLane = (total + config.partitions - 1) / config.partitions.max(1)
        config.strategy match
          case FullStrategy.BackPressure => Queue.bounded[Job](perLane.max(1))
          case FullStrategy.Dropping     => Queue.dropping[Job](perLane.max(1))
          case FullStrategy.Sliding      => Queue.sliding[Job](perLane.max(1))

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

object RateGate:
  def make(limit: RateLimit): UIO[RateGate] = Ref.make(Vector.empty[Long]).map(RateGate(limit, _))

/** The memory a queue's waiting jobs may use, in bytes. A job takes its payload's size when
  * it goes into a lane and gives it back when a worker takes it out (or it is dropped). */
final class ByteBudget(val total: Long, free: TSemaphore):
  /** What one job takes: its payload's size, but never more than the whole budget. */
  def sizeOf(job: Job): Long = PayloadSize.of(job.payload).min(total)

  def take(job: Job): UIO[Unit] = free.acquireN(sizeOf(job)).commit

  def tryTake(job: Job): UIO[Boolean] =
    val n = sizeOf(job)
    free.available.flatMap(a => if a >= n then free.acquireN(n).as(true) else STM.succeed(false)).commit

  def give(job: Job): UIO[Unit] = free.releaseN(sizeOf(job)).commit

  def used: UIO[Long] = free.available.commit.map(total - _)

object ByteBudget:
  def make(total: Long): UIO[ByteBudget] = TSemaphore.make(total).commit.map(ByteBudget(total, _))
