// What one handler's payloads looked like lately, per path: how many of the newest `window`
// payloads had it and with which types, plus totals since the server started. Bounded:
// at most `maxPaths` paths, a ring of `window` payloads, and a ring of the newest drift
// checks for the alert rules. Values are never kept, only paths, type numbers and counts.
//
// This is on the enqueue path, so it is a small mutable object behind `synchronized`
// rather than an immutable value copied on every payload. It lives in memory only: a
// restart or a new leader learns again from new payloads (the schema versions themselves
// are in the project's log).
package zstrawberries.schemas

import scala.collection.mutable
import zstrawberries.model.*

/** One path's numbers, as a value (for views and promotion). */
final case class PathStats(
    path: String,
    seen: Long,                  // payloads with it since start
    types: Map[String, Long],    // since start
    inWindow: Int,               // payloads in the window with it
    windowTypes: Map[String, Int],
    firstSeen: Long,
    lastSeen: Long,
    lastSeq: Long                // the payload number it was last seen in
):
  def nulls: Int = windowTypes.getOrElse(Shape.Null, 0)

/** The learner's state at one moment. `seq` counts the payloads learned from. */
final case class LearnedStats(
    seq: Long,
    inWindow: Int,
    paths: List[PathStats],
    sampledOut: Long,
    droppedPaths: Long,
    startedAt: Long
):
  def presence(p: PathStats): Double = if inWindow == 0 then 0 else p.inWindow.toDouble / inWindow

/** One drift check of one payload, for the alert rules: when, and what was wrong. */
final case class DriftCheck(at: Long, problems: List[(DriftKind, String)])

final class Learner(val window: Int, maxPaths: Int, startedAt: Long,
    maxPerSecond: Int, driftKeep: Int = Learner.driftKeep):
  private final class Path(val id: Int, val name: String, val firstSeen: Long):
    var seen = 0L
    val types = new Array[Long](Shape.types.size)
    var inWindow = 0
    val windowTypes = new Array[Int](Shape.types.size)
    var lastSeen = 0L
    var lastSeq = 0L

  private val paths  = mutable.LinkedHashMap.empty[String, Path]
  private val byId   = mutable.ArrayBuffer.empty[Path]
  // ring of the window: per payload, (path id << 8) | type bits
  private val ring   = new Array[Array[Long]](window.max(1))
  private var next   = 0
  private var filled = 0
  private var seq    = 0L
  private var sampledOut = 0L
  private var dropped    = 0L
  private var second     = -1L
  private var thisSecond = 0
  private val checks = new Array[DriftCheck](driftKeep)
  private var checkNext = 0
  private var checkCount = 0
  private val events = mutable.LinkedHashMap.empty[(DriftKind, String), DriftEvent]

  /** Learn from one payload, unless this second's budget is spent (then it is counted as
    * sampled out). True when it was learned from. */
  def observe(shape: Map[String, Set[String]], now: Long): Boolean = synchronized {
    val sec = now / 1000
    if sec != second then { second = sec; thisSecond = 0 }
    if maxPerSecond > 0 && thisSecond >= maxPerSecond then { sampledOut += 1; false }
    else
      thisSecond += 1
      seq += 1
      if filled == ring.length then evict(ring(next)) else filled += 1
      val codes = shape.toArray.flatMap { (name, ts) =>
        pathOf(name, now).map { p =>
          var bits = 0
          ts.foreach { t =>
            val i = Shape.types.indexOf(t)
            if i >= 0 then
              bits |= 1 << i
              p.types(i) += 1
              p.windowTypes(i) += 1
          }
          p.seen += 1
          p.inWindow += 1
          p.lastSeen = now
          p.lastSeq = seq
          (p.id.toLong << 8) | bits
        }
      }
      ring(next) = codes
      next = (next + 1) % ring.length
      true
  }

  private def pathOf(name: String, now: Long): Option[Path] =
    paths.get(name).orElse {
      if paths.size >= maxPaths then { dropped += 1; None }
      else
        val p = Path(byId.size, name, now)
        paths(name) = p
        byId += p
        Some(p)
    }

  private def evict(old: Array[Long]): Unit =
    if old != null then old.foreach { code =>
      val p = byId((code >> 8).toInt)
      p.inWindow -= 1
      var i = 0
      while i < Shape.types.size do
        if (code & (1L << i)) != 0 then p.windowTypes(i) -= 1
        i += 1
    }

  /** Remember one drift check (every checked payload, also a clean one) and its problems. */
  def checked(at: Long, problems: List[SchemaProblem], rejected: Boolean): Unit =
    synchronized {
      checks(checkNext) = DriftCheck(at, problems.map(p => p.kind -> p.path))
      checkNext = (checkNext + 1) % checks.length
      checkCount = (checkCount + 1).min(checks.length)
      problems.foreach { p =>
        val key = (p.kind, p.path)
        val old = events.get(key)
        val e = old.fold(DriftEvent(p.kind, p.path, p.expected, p.got, at, at, 0))(o =>
          o.copy(expected = p.expected, got = p.got.orElse(o.got), lastAt = at))
        events(key) =
          e.copy(count = e.count + 1, rejected = e.rejected + (if rejected then 1 else 0))
        if old.isEmpty && events.size > Learner.keepEvents then
          events.remove(events.minBy(_._2.lastAt)._1)
      }
    }

  /** The newest drift checks, oldest first (at most `driftKeep`). */
  def recentChecks: Vector[DriftCheck] = synchronized {
    val start = if checkCount < checks.length then 0 else checkNext
    Vector.tabulate(checkCount)(i => checks((start + i) % checks.length))
  }

  def driftEvents: List[DriftEvent] = synchronized(events.values.toList.sortBy(e => -e.lastAt))

  def stats: LearnedStats = synchronized {
    LearnedStats(seq, filled, byId.toList.map(p => PathStats(p.name, p.seen,
      Shape.types.indices.filter(p.types(_) > 0).map(i => Shape.types(i) -> p.types(i)).toMap,
      p.inWindow,
      Shape.types.indices.filter(p.windowTypes(_) > 0).map(i => Shape.types(i) -> p.windowTypes(i))
        .toMap,
      p.firstSeen, p.lastSeen, p.lastSeq)), sampledOut, dropped, startedAt)
  }

object Learner:
  /** Drift checks kept per handler for the alert rules (their window is at most this). */
  val driftKeep = 1000
  /** Different drift events (kind and path) kept per handler. */
  val keepEvents = 50
