// One named queue = several lanes (partitions). Each lane is its own ZIO Queue.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

final class JobQueue(val config: QueueConfig, val lanes: Vector[Queue[Job]], next: Ref[Int]):
  /** Same key -> same lane (so in order). No key -> the next lane, round robin. */
  def laneFor(job: Job): UIO[Queue[Job]] =
    job.key match
      case Some(key) => ZIO.succeed(lanes(Math.floorMod(key.hashCode, lanes.size)))
      case None      => next.getAndUpdate(_ + 1).map(n => lanes(Math.floorMod(n, lanes.size)))

  // Queue.size is negative while a worker waits in `take`, so count at least 0 per lane.
  def laneSizes: UIO[List[Int]] = ZIO.foreach(lanes.toList)(_.size).map(_.map(_.max(0)))

  def waiting: UIO[Int] = laneSizes.map(_.sum)

object JobQueue:
  def make(config: QueueConfig): UIO[JobQueue] =
    for
      lanes <- ZIO.foreach(Vector.range(0, config.partitions.max(1)))(_ => makeLane(config))
      next  <- Ref.make(0)
    yield JobQueue(config, lanes, next)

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
