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
    val budget: Option[ByteBudget]
):
  /** Same key -> same lane (so in order). No key -> the next lane, round robin. */
  def laneFor(job: Job): UIO[Queue[Job]] =
    job.key match
      case Some(key) => ZIO.succeed(lanes(Math.floorMod(key.hashCode, lanes.size)))
      case None      => next.getAndUpdate(_ + 1).map(n => lanes(Math.floorMod(n, lanes.size)))

  // Queue.size is negative while a worker waits in `take`, so count at least 0 per lane.
  def laneSizes: UIO[List[Int]] = ZIO.foreach(lanes.toList)(_.size).map(_.map(_.max(0)))

  def waiting: UIO[Int] = laneSizes.map(_.sum)

  def waitingBytes: UIO[Long] = budget.fold(ZIO.succeed(0L))(_.used)

object JobQueue:
  def make(config: QueueConfig): UIO[JobQueue] =
    for
      lanes  <- ZIO.foreach(Vector.range(0, config.partitions.max(1)))(_ => makeLane(config))
      next   <- Ref.make(0)
      gate   <- ZIO.foreach(config.rateLimit)(RateGate.make)
      budget <- ZIO.foreach(config.memoryMb)(mb => ByteBudget.make(mb.toLong * 1024 * 1024))
    yield JobQueue(config, lanes, next, gate, budget)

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

/** A token bucket: `jobs` tokens, refilled evenly over `perSeconds`. A worker takes a token
  * before its job starts. When none is left it reserves the next one and sleeps until then,
  * so the workers of all lanes together keep to the limit and wait their turn in order. */
final class RateGate(limit: RateLimit, state: Ref[(Double, Long)]):
  private val perNano = limit.jobs.toDouble / (limit.perSeconds.toDouble * 1e9)

  def pass: UIO[Unit] =
    Clock.nanoTime.flatMap { now =>
      state.modify { case (tokens, last) =>
        val filled = (tokens + (now - last) * perNano).min(limit.jobs.toDouble)
        val left   = filled - 1
        val wait   = if left >= 0 then 0L else math.ceil(-left / perNano).toLong
        (wait, (left, now))
      }
    }.flatMap(wait => ZIO.sleep(Duration.fromNanos(wait)).when(wait > 0).unit)

object RateGate:
  def make(limit: RateLimit): UIO[RateGate] =
    Clock.nanoTime.flatMap(now => Ref.make((limit.jobs.toDouble, now))).map(RateGate(limit, _))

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
