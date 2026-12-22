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

  /** 1536 -> "1.5 KB"; binary units, one decimal. */
  def bytes(n: Long): String =
    val units = List("B", "KB", "MB", "GB", "TB")
    var value = n.toDouble
    var unit  = 0
    while value >= 1024 && unit < units.size - 1 do
      value /= 1024
      unit += 1
    if unit == 0 then s"$n B" else f"$value%.1f ${units(unit)}"

  /** Memory in short: 900 B, 3.4 KB, 140 MB, 1.5 GB (one decimal below 10 only). */
  def memory(n: Long): String =
    val units = List("B", "KB", "MB", "GB", "TB")
    var value = n.toDouble
    var unit  = 0
    while value >= 1024 && unit < units.size - 1 do
      value /= 1024
      unit += 1
    if unit == 0 then s"$n B" else if value < 10 then f"$value%.1f ${units(unit)}" else f"$value%.0f ${units(unit)}"

  /** CPU time: 850 ms, 1.2 s, 3.5 min, 2.1 h. */
  def cpu(ms: Long): String =
    if ms < 3600000 then duration(ms) else f"${ms / 3600000.0}%.1f h"

  /** 0.237 -> "23.7%". */
  def percent(share: Double): String = f"${share * 100}%.1f%%"

  /** 12345 -> "12,345": big numbers are easier to read with a separator. */
  def thousands(n: Int): String =
    n.toString.reverse.grouped(3).mkString(",").reverse.replace("-,", "-")

  def plural(n: Int, word: String): String = if n == 1 then s"1 $word" else s"$n ${word}s"

  /** The first 8 characters of a job id are enough to tell jobs apart on screen. */
  def shortId(id: String): String = id.take(8)

  /** 2026-12-14 14:05:09 GMT+1: a date and time on this browser's clock, with its zone. */
  def stamp(millis: Long): String = s"${dateTime(millis)} ${TimeZones.short(millis)}"

  /** The next run on the job's zone's clock, and on this browser's clock when that differs. */
  def nextRun(job: Job): String =
    job.runAt.fold("-") { at =>
      job.timeZone.filter(z => z != TimeZones.local) match
        case Some(z) => s"${TimeZones.wallClock(at, z)} $z (${dateTime(at)} your time)"
        case None    => s"${dateTime(at)} your time"
    }

  /** How often a job runs: "every hour", "cron 0 9 * * 1-5 (weekdays at 09:00, UTC)". */
  def repeats(job: Job): String =
    (job.everySeconds, job.cron) match
      case (Some(seconds), _) => s"every ${every(seconds)}"
      case (_, Some(cron))    =>
        val zone = job.timeZone.getOrElse("UTC")
        s"cron $cron (${cronWords(cron).fold(zone)(w => s"$w, $zone")})"
      case _                  => "once"

  /** 3600 -> "hour", 300 -> "5 min", 90 -> "90 s", 172800 -> "2 days". */
  def every(seconds: Long): String =
    if seconds > 0 && seconds % 86400 == 0 then (if seconds == 86400 then "day" else s"${seconds / 86400} days")
    else if seconds > 0 && seconds % 3600 == 0 then (if seconds == 3600 then "hour" else s"${seconds / 3600} hours")
    else if seconds >= 60 && seconds % 60 == 0 then (if seconds == 60 then "minute" else s"${seconds / 60} min")
    else if seconds < 120 then s"$seconds s"
    else span(seconds * 1000)

  /** 600 -> "10 min", 45 -> "45 s". */
  def seconds(n: Long): String = if n < 60 then s"$n s" else span(n * 1000)

  /** The common cron lines in words; None for the others. */
  def cronWords(cron: String): Option[String] =
    def num(t: String) = t.toIntOption
    cron.trim.split("\\s+").toList match
      case List(m, h, "*", "*", day) if num(m).isDefined && num(h).isDefined =>
        val at = s"${two(h.toDouble)}:${two(m.toDouble)}"
        day match
          case "*"         => Some(s"every day at $at")
          case "1-5"       => Some(s"weekdays at $at")
          case "0,6" | "6,0" => Some(s"weekends at $at")
          case d if num(d).exists(n => n >= 0 && n <= 7) => Some(s"${dayNames(d.toInt % 7)}s at $at")
          case _           => None
      case List(m, "*", "*", "*", "*") if num(m).isDefined => Some(s"every hour at minute ${m.toInt}")
      case List(s"*/$n", "*", "*", "*", "*") if num(n).isDefined => Some(s"every ${n.toInt} min")
      case List("*", "*", "*", "*", "*") => Some("every minute")
      case _ => None

  private val dayNames = Vector("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")

  private def two(n: Double): String = "%02d".format(n.toInt)
