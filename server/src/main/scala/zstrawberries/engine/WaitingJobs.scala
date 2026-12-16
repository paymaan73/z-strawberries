// The waiting jobs of one queue as one immutable value: the order they start in, and the
// limits a new job must fit. JobQueue keeps it in a TRef, so every change is one atomic step.
//
// Order. Every job gets a rank when it comes in: its arrival time minus `priority x aging`,
// then its arrival number. The lowest rank starts first. So a higher priority starts first,
// jobs of one priority start in arrival order, and a job one level lower is passed only by
// jobs that arrive less than `aging` after it: a low priority job is never starved, it waits
// at most `9 x aging` longer than it would without priorities.
//
// Keys. Jobs with the same key never run at the same time and start in arrival order: a new
// job of a key is never ranked before an earlier one of that key, and while a worker holds a
// job of a key (it runs it, or waits for the rate limit) the next one of that key waits. Only
// the first waiting job of each key is a candidate, so a take looks at a few jobs, not all.
package zstrawberries.engine

import scala.collection.immutable.TreeMap
import zstrawberries.model.*

final case class Rank(at: Long, seq: Long)

object Rank:
  given Ordering[Rank] = Ordering.by(r => (r.at, r.seq))

/** What a queue lets in: at most `capacity` jobs and `memory` payload bytes waiting. */
final case class Limits(capacity: Option[Int], memory: Option[Long], strategy: FullStrategy,
    agingMillis: Long)

object Limits:
  def of(c: QueueConfig): Limits =
    Limits(c.capacity, c.memoryMb.map(_.toLong * 1024 * 1024), c.strategy,
      c.agingSeconds.max(1) * 1000)

final case class Entry(job: Job, bytes: Long)

final case class WaitingJobs(
    heads: TreeMap[Rank, Entry],              // jobs without a key, and the first of each key
    keyed: Map[String, TreeMap[Rank, Entry]], // every waiting job of a key, the first included
    bySeq: TreeMap[Long, (Rank, Option[String])], // every waiting job, the oldest first
    claimed: Set[String],                     // keys a worker holds or runs a job of
    bytes: Long,                              // payload bytes of the waiting jobs
    nextSeq: Long,
    limits: Limits
):
  def size: Int = bySeq.size

  /** Whether a job of `size` bytes may come in now. A job alone may always come in, even
    * when its payload is bigger than the whole memory limit. */
  def fits(size: Long): Boolean =
    limits.capacity.forall(bySeq.size < _) &&
      limits.memory.forall(m => bytes == 0 || bytes + size <= m)

  def add(job: Job, size: Long, now: Long): WaitingJobs =
    val own  = now - job.priority.toLong * limits.agingMillis
    val list = job.key.flatMap(keyed.get).getOrElse(TreeMap.empty[Rank, Entry])
    // Never before an earlier job of the same key.
    val rank  = Rank(list.lastOption.fold(own)((last, _) => own.max(last.at)), nextSeq)
    val entry = Entry(job, size)
    val next  = copy(bySeq = bySeq.updated(nextSeq, rank -> job.key), bytes = bytes + size,
      nextSeq = nextSeq + 1)
    job.key match
      case None => next.copy(heads = heads.updated(rank, entry))
      case Some(k) =>
        val withHead = if list.isEmpty then next.copy(heads = heads.updated(rank, entry)) else next
        withHead.copy(keyed = keyed.updated(k, list.updated(rank, entry)))

  /** The first job whose key no worker holds, taken out; its key is held from now on. */
  def take: Option[(Job, WaitingJobs)] =
    heads.iterator.find((_, e) => e.job.key.forall(k => !claimed(k))).map { (rank, e) =>
      val out = remove(rank, e.job.key)
      (e.job, e.job.key.fold(out)(k => out.copy(claimed = out.claimed + k)))
    }

  /** A worker is done with a job of this key. */
  def release(key: String): WaitingJobs = copy(claimed = claimed - key)

  /** The job that came in first, taken out (a Sliding queue drops it). */
  def oldest: Option[(Job, WaitingJobs)] =
    bySeq.headOption.map { case (_, (rank, key)) =>
      val job = key.fold(heads(rank))(k => keyed(k)(rank)).job
      (job, remove(rank, key))
    }

  /** Every waiting job in the order they would start, and the queue without them. */
  def takeAll: (List[Job], WaitingJobs) =
    val all = bySeq.valuesIterator.map((rank, key) =>
      rank -> key.fold(heads(rank))(k => keyed(k)(rank)).job).toList.sortBy(_._1).map(_._2)
    (all, copy(heads = TreeMap.empty, keyed = Map.empty, bySeq = TreeMap.empty, bytes = 0))

  /** WaitingJobs jobs spread over `n` workers the way lanes did: a key always counts in one. */
  def lanes(n: Int): List[Int] =
    val counts = Array.fill(n.max(1))(0)
    bySeq.foreach { case (seq, (_, key)) =>
      val lane = key.fold(Math.floorMod(seq, counts.length.toLong).toInt)(k =>
        Math.floorMod(k.hashCode, counts.length))
      counts(lane) += 1
    }
    counts.toList

  private def remove(rank: Rank, key: Option[String]): WaitingJobs =
    val entry = key.fold(heads(rank))(k => keyed(k)(rank))
    val base  = copy(bySeq = bySeq - rank.seq, bytes = (bytes - entry.bytes).max(0))
    key match
      case None => base.copy(heads = heads - rank)
      case Some(k) =>
        val left    = keyed(k) - rank
        val noHead  = heads - rank
        // The next job of the key becomes its first (it may not have been one before).
        val heads2  = left.headOption.fold(noHead)((r, e) => noHead.updated(r, e))
        val keyed2  = if left.isEmpty then keyed - k else keyed.updated(k, left)
        base.copy(heads = heads2, keyed = keyed2)

object WaitingJobs:
  def empty(limits: Limits): WaitingJobs =
    WaitingJobs(TreeMap.empty, Map.empty, TreeMap.empty, Set.empty, 0, 0, limits)
