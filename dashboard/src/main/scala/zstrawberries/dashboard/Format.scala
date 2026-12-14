// Turns values from the server (epoch millis, durations, schedules) into short text.
package zstrawberries.dashboard

import scala.scalajs.js
import zstrawberries.model.Job

object Format:
  /** 14:05:09 */
  def clock(millis: Long): String =
    val d = new js.Date(millis.toDouble)
    s"${two(d.getHours())}:${two(d.getMinutes())}:${two(d.getSeconds())}"

  /** 14:05:09.123 (for the timeline, where events are milliseconds apart) */
  def clockMillis(millis: Long): String =
    val ms = new js.Date(millis.toDouble).getMilliseconds().toInt
    s"${clock(millis)}.${"%03d".format(ms)}"

  /** 2026-12-14 14:05:09 */
  def dateTime(millis: Long): String =
    val d = new js.Date(millis.toDouble)
    s"${d.getFullYear().toInt}-${two(d.getMonth() + 1)}-${two(d.getDate())} ${clock(millis)}"

  /** 850 ms, 1.2 s, 3.5 min */
  def duration(ms: Long): String =
    if ms < 1000 then s"$ms ms"
    else if ms < 60000 then f"${ms / 1000.0}%.1f s"
    else f"${ms / 60000.0}%.1f min"

  /** "in 12 s" or "due now", for scheduled jobs. */
  def until(at: Long, now: Long): String =
    if at <= now then "due now" else s"in ${duration(at - now)}"

  /** The first 8 characters of a job id are enough to tell jobs apart on screen. */
  def shortId(id: String): String = id.take(8)

  /** How often a job runs. The server reads cron expressions in UTC. */
  def repeats(job: Job): String =
    (job.everySeconds, job.cron) match
      case (Some(seconds), _) => s"every $seconds s"
      case (_, Some(cron))    => s"cron $cron (UTC)"
      case _                  => "once"

  private def two(n: Double): String = "%02d".format(n.toInt)
