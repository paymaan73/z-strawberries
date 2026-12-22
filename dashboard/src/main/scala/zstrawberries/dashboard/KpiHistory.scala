// The job numbers of the Overview over time, kept in this browser while the dashboard is open
// (the server keeps no history of them): one reading at most every 5 s, the last 15 minutes.
// The number tiles draw them as a sparkline and say how much a number changed.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js
import zstrawberries.model.QueueInfo

object KpiHistory:
  final case class Reading(at: Long, running: Int, waiting: Int, scheduled: Int, succeeded: Int, failed: Int)

  private val keepMs = 15 * 60 * 1000L
  private val everyMs = 5000L

  val readings: Var[Vector[Reading]] = Var(Vector.empty)

  /** The readings of one project only: a switch to another project starts again. */
  private var project = Project.current

  def of(queues: List[QueueInfo]): Reading =
    def count(status: String) = queues.map(_.counts.getOrElse(status, 0)).sum
    Reading(js.Date.now().toLong, queues.map(_.running).sum, queues.map(_.waiting).sum,
      count("Scheduled"), count("Succeeded"), count("Failed"))

  def record(queues: List[QueueInfo]): Unit =
    if project != Project.current then
      project = Project.current
      readings.set(Vector.empty)
    val now = of(queues)
    readings.update { all =>
      val kept = all.filter(r => now.at - r.at <= keepMs)
      // A newer reading within 5 s replaces the last one, so the line has an even pace.
      if kept.size >= 2 && now.at - kept(kept.size - 2).at < everyMs then kept.init :+ now
      else kept :+ now
    }

  /** "+3 in 5 min", "no change in 5 min", or "live" before there are 10 s of readings. */
  def change(values: List[(Long, Int)]): (Int, String) =
    (values.headOption, values.lastOption) match
      case (Some((t0, first)), Some((t1, last))) if t1 - t0 >= 10000 =>
        val diff = last - first
        val span = short(t1 - t0)
        val text =
          if diff == 0 then s"no change in $span"
          else if diff > 0 then s"+$diff in $span"
          else s"$diff in $span"
        (diff, text)
      case _ => (0, "live")

  // 40 s, 5 min: one unit is enough under a tile.
  private def short(ms: Long): String =
    if ms < 60000 then s"${ms / 1000} s" else s"${ms / 60000} min"
