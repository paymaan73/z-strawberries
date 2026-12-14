// Plain-text output: aligned columns and readable times.
package zstrawberries.cli

import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter

object Table:
  /** Columns padded to the widest cell; the last column is not padded. */
  def render(header: List[String], rows: List[List[String]]): String =
    if rows.isEmpty then "(none)"
    else
      val all    = header :: rows
      val widths = header.indices.map(i => all.map(_.lift(i).getOrElse("").length).max)
      all.map { row =>
        row.zipWithIndex.map { (cell, i) =>
          if i == row.size - 1 then cell else cell.padTo(widths(i), ' ')
        }.mkString("  ").stripTrailing
      }.mkString("\n")

  private val clock = DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault())
  private val day   = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault())

  def time(millis: Long): String = clock.format(Instant.ofEpochMilli(millis))
  def date(millis: Long): String = day.format(Instant.ofEpochMilli(millis))

  /** The first 8 characters of a job id are enough to recognise it. */
  def short(id: String): String = id.take(8)
