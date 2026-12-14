// Time zone names (IANA, like "Asia/Tehran") as the browser knows them, and showing a
// time as the wall clock of a zone.
package zstrawberries.dashboard

import scala.scalajs.js

object TimeZones:
  /** This browser's zone, for example "Europe/Berlin". */
  val local: String =
    js.Dynamic.global.Intl.DateTimeFormat().resolvedOptions().timeZone.asInstanceOf[String]

  /** Every zone the browser knows, with UTC first and this browser's zone second. */
  val all: List[String] =
    val known =
      try js.Dynamic.global.Intl.supportedValuesOf("timeZone").asInstanceOf[js.Array[String]].toList
      catch case _: Throwable => Nil
    ("UTC" :: local :: known).distinct

  /** "2026-12-31 09:30" on the wall clock of the zone. */
  def wallClock(millis: Long, zone: String): String =
    val options = js.Dynamic.literal(timeZone = zone, year = "numeric", month = "2-digit",
      day = "2-digit", hour = "2-digit", minute = "2-digit", hourCycle = "h23")
    try new js.Date(millis.toDouble).asInstanceOf[js.Dynamic].toLocaleString("sv-SE", options).asInstanceOf[String]
    catch case _: Throwable => Format.dateTime(millis)

  /** This browser's zone at that moment, short: "CET", "EST" or "GMT+3:30". */
  def short(millis: Long): String =
    try
      val options = js.Dynamic.literal(timeZoneName = "short")
      val parts = js.Dynamic.newInstance(js.Dynamic.global.Intl.DateTimeFormat)("en-US", options)
        .formatToParts(new js.Date(millis.toDouble)).asInstanceOf[js.Array[js.Dynamic]]
      parts.find(_.selectDynamic("type").asInstanceOf[String] == "timeZoneName")
        .map(_.selectDynamic("value").asInstanceOf[String]).getOrElse(local)
    catch case _: Throwable => local
