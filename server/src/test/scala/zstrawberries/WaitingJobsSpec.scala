// The order waiting jobs start in: priority first, arrival order within a priority, aging so
// a low priority job is never starved, and jobs of one key one at a time and in order.
package zstrawberries

import zio.test.*
import zstrawberries.engine.*
import zstrawberries.model.*

object WaitingJobsSpec extends ZIOSpecDefault:
  val aging = 60000L // 60 s

  def limits(capacity: Option[Int] = None, memory: Option[Long] = None) =
    Limits(capacity, memory, FullStrategy.BackPressure, aging)

  def job(id: String, priority: Int = Priority.normal, key: Option[String] = None): Job =
    Job(id, "q", "h", Map.empty, key, JobStatus.Enqueued, 0, 0, None, None, None, None, None,
      0, 0, priority = priority)

  /** Adds the jobs, one a millisecond apart unless given a time. */
  def fill(jobs: List[(Job, Long)], l: Limits = limits()): WaitingJobs =
    jobs.foldLeft(WaitingJobs.empty(l))((w, j) => w.add(j._1, 10, j._2))

  def at(jobs: Job*): List[(Job, Long)] = jobs.toList.zipWithIndex.map((j, i) => j -> i.toLong)

  /** Takes every job, releasing its key at once (as if it ran in no time). */
  def order(w: WaitingJobs): List[String] =
    Iterator.unfold(w)(w => w.take.map((j, next) =>
      (j.id, j.key.fold(next)(next.release)))).toList

  def spec = suite("waiting jobs")(
    test("a higher priority starts first; one priority starts in arrival order") {
      val w = fill(at(job("a", 0), job("b"), job("c", 9), job("d"), job("e", 9), job("f", 0)))
      assertTrue(order(w) == List("c", "e", "b", "d", "a", "f"))
    },
    test("aging: a job is passed only by higher ones that came less than `aging` per level later") {
      // A low job (0) that waited 10 minutes is ahead of a high job (7) that just came in:
      // 7 levels x 60 s = 7 minutes of head start, less than the 10 minutes it waited.
      val old    = fill(List(job("low", 0) -> 0L, job("high", 7) -> 600000L))
      // A low job that waited 1 minute is still passed by the high one.
      val recent = fill(List(job("low", 0) -> 0L, job("high", 7) -> 60000L))
      assertTrue(order(old) == List("low", "high"), order(recent) == List("high", "low"))
    },
    test("jobs of one key start in arrival order, even when a later one has a higher priority") {
      val w = fill(at(job("k1", 5, Some("k")), job("x", 5), job("k2", 9, Some("k"))))
      // k2 can not pass k1; but once k1 started, k2 (9) is before x (5).
      assertTrue(order(w) == List("k1", "k2", "x"))
    },
    test("while a job of a key runs, the next one of that key waits; other jobs go ahead") {
      val w            = fill(at(job("k1", key = Some("k")), job("k2", key = Some("k")), job("x")))
      val Some((a, w1)) = w.take: @unchecked
      val Some((b, w2)) = w1.take: @unchecked
      val none          = w2.take
      val Some((c, _))  = w2.release("k").take: @unchecked
      assertTrue(a.id == "k1", b.id == "x", none.isEmpty, c.id == "k2")
    },
    test("a capacity and a memory limit; a job alone always fits") {
      val two   = fill(at(job("a"), job("b")), limits(capacity = Some(2)))
      val bytes = WaitingJobs.empty(limits(memory = Some(15))).add(job("a"), 10, 0)
      val empty = WaitingJobs.empty(limits(memory = Some(5)))
      assertTrue(!two.fits(1), bytes.fits(5), !bytes.fits(6), empty.fits(1000), bytes.bytes == 10)
    },
    test("the oldest is the first to come in, whatever its priority; bytes go with it") {
      val w = fill(at(job("a", 0), job("b", 9)))
      val Some((oldest, rest)) = w.oldest: @unchecked
      assertTrue(oldest.id == "a", rest.size == 1, rest.bytes == 10, order(rest) == List("b"))
    },
    test("takeAll gives every job in start order; lanes count a key always in one lane") {
      val w            = fill(at(job("a"), job("b", 9), job("k1", key = Some("k")),
                           job("k2", key = Some("k")), job("k3", key = Some("k"))))
      val (all, empty) = w.takeAll
      val lanes        = w.lanes(2)
      val keyLane      = Math.floorMod("k".hashCode, 2)
      assertTrue(
        all.map(_.id) == List("b", "a", "k1", "k2", "k3"),
        empty.size == 0, empty.bytes == 0,
        lanes.sum == 5, lanes(keyLane) >= 3
      )
    }
  )
