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
    if at <= now then "due now" else s"in ${span(at - now)}"

  /** 45 s, 4 min 30 s, 3 h 5 min, 6 d 21 h: two units are enough to read at a glance. */
  def span(ms: Long): String =
    val s = ms / 1000
    if s < 60 then s"$s s"
    else if s < 3600 then (if s % 60 == 0 then s"${s / 60} min" else s"${s / 60} min ${s % 60} s")
    else if s < 86400 then s"${s / 3600} h ${s % 3600 / 60} min"
    else s"${s / 86400} d ${s % 86400 / 3600} h"

  /** "just now", "12 s ago", "5 min ago", "3 h ago", then the date. */
  def ago(at: Long, now: Long): String =
    val s = (now - at) / 1000
    if s < 5 then "just now"
    else if s < 60 then s"$s s ago"
    else if s < 3600 then s"${s / 60} min ago"
    else if s < 86400 then s"${s / 3600} h ago"
    else dateTime(at)

  /** "SideEffectFinished" becomes "Side effect finished". */
  def words(name: String): String =
    val spaced = name.replaceAll("([a-z])([A-Z])", "$1 $2")
    spaced.headOption.fold("")(first => first.toString + spaced.drop(1).toLowerCase)

  /** "1 attempt", "3 attempts" */
  /** 1536 -> "1.5 KB"; binary units, one decimal. */
  def bytes(n: Long): String =
    val units = List("B", "KB", "MB", "GB", "TB")
    var value = n.toDouble
    var unit  = 0
    while value >= 1024 && unit < units.size - 1 do
      value /= 1024
      unit += 1
    if unit == 0 then s"$n B" else f"$value%.1f ${units(unit)}"

  /** 0.237 -> "23.7%". */
  def percent(share: Double): String = f"${share * 100}%.1f%%"

  def plural(n: Int, word: String): String = if n == 1 then s"1 $word" else s"$n ${word}s"

  /** The first 8 characters of a job id are enough to tell jobs apart on screen. */
  def shortId(id: String): String = id.take(8)

  /** How often a job runs. The server reads cron expressions in UTC. */
  /** The next run on this browser's clock, and on the job's zone's clock when that differs. */
  def nextRun(job: Job): String =
    job.runAt.fold("-") { at =>
      val here = dateTime(at)
      job.timeZone.filter(z => z != TimeZones.local) match
        case Some(z) => s"$here (${TimeZones.wallClock(at, z)} $z)"
        case None    => here
    }

  def repeats(job: Job): String =
    (job.everySeconds, job.cron) match
      case (Some(seconds), _) => s"every $seconds s"
      case (_, Some(cron))    => s"cron $cron (${job.timeZone.getOrElse("UTC")})"
      case _                  => "once"

  private def two(n: Double): String = "%02d".format(n.toInt)
