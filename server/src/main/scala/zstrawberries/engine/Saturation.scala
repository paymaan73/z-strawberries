// How saturated each queue is, from samples taken every few seconds, and a plain hint for
// the operator. Hints, not autoscaling: they say what would help (more lanes, nothing because
// the rate limit holds jobs back), never act. In a cluster a project runs on one node, so a
// hint never says "add nodes".
package zstrawberries.engine

import zio.*

object Saturation:
  /** One queue at one moment. `held` counts jobs a worker took and holds (rate limit, quiet,
    * pause); `oldestWaitMs` is the age of the oldest Enqueued job (0 when none waits). */
  final case class Sample(
      at: Long,
      workers: Int,
      busy: Int,
      waiting: Int,
      held: Int,
      oldestWaitMs: Long,
      paused: Boolean,
      rateLimit: Option[String] // the limit in words, when the queue has one
  ):
    def saturated: Boolean = !paused && workers > 0 && busy >= workers && waiting > held
    def rateBound: Boolean = !paused && rateLimit.isDefined && held > 0 && busy < workers

  /** What is remembered per queue: since when it is saturated or held back by its rate
    * limit, and the oldest wait of the last `history` (to see latency grow). */
  final case class Track(
      saturatedSince: Option[Long] = None,
      rateSince: Option[Long] = None,
      waits: Vector[(Long, Long)] = Vector.empty
  ):
    def next(s: Sample): Track =
      Track(
        saturatedSince = if s.saturated then saturatedSince.orElse(Some(s.at)) else None,
        rateSince = if s.rateBound then rateSince.orElse(Some(s.at)) else None,
        waits = (waits :+ (s.at -> s.oldestWaitMs)).dropWhile(_._1 < s.at - history.toMillis)
      )

    def saturatedMillis(now: Long): Long = saturatedSince.fold(0L)(now - _)

  /** A queue counts as saturated for a hint once it has been for this long. */
  val after: Duration = 5.minutes

  /** How far back latency is compared. */
  val history: Duration = 10.minutes

  /** The hint for a queue now, if any. Pure: table tests drive it with made-up tracks. */
  def hint(s: Sample, t: Track): Option[String] =
    val now = s.at
    val longEnough = after.toMillis
    if s.paused then None
    else if t.rateSince.exists(now - _ >= longEnough) then
      val since = minutes(now - t.rateSince.get)
      val limit = s.rateLimit.getOrElse("")
      Some(s"limited by its rate limit ($limit) for $since: ${s.held} job(s) held back; more " +
        "lanes will not help, a higher limit would")
    else if t.saturatedSince.exists(now - _ >= longEnough) then
      Some(s"all ${s.workers} lane(s) busy for ${minutes(t.saturatedMillis(now))} while " +
        s"${s.waiting} job(s) wait (the oldest ${age(s.oldestWaitMs)}): add lanes (partitions) " +
        "if the work allows it, or split the queue")
    else rising(s, t)

  // The oldest wait keeps growing: at least a minute now, and at least 30 s and 50% more
  // than `after` ago, without dropping on the way.
  private def rising(s: Sample, t: Track): Option[String] =
    val since = s.at - after.toMillis
    val window = t.waits.filter(_._1 >= since)
    window.headOption.filter(_._1 <= since + 30000).flatMap { (_, first) =>
      val last = s.oldestWaitMs
      val steady = window.map(_._2).sliding(2).forall {
        case Seq(a, b) => b >= a
        case _         => true
      }
      Option.when(steady && last >= 60000 && last - first >= 30000 && last >= first * 3 / 2)(
        s"the oldest waiting job waits longer and longer (${age(first)} " +
          s"${minutes(after.toMillis)} ago, ${age(last)} now): the queue does not keep up")
    }

  def minutes(ms: Long): String =
    val m = ms / 60000
    if m < 1 then s"${ms / 1000} s" else if m == 1 then "1 min" else s"$m min"

  def age(ms: Long): String =
    if ms < 60000 then s"${ms / 1000} s"
    else if ms < 3600000 then s"${ms / 60000} min"
    else f"${ms / 3600000.0}%.1f h"
