// One queue as a card: its settings, running and waiting jobs, the depth of every lane
// (partition), and how many of its jobs are in each status.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object QueueCard:
  def view(info: QueueInfo): HtmlElement =
    val config = info.config
    div(
      cls := "card",
      div(cls := "card-head", h2(config.name), span(cls := "pill", sizeText(config))),
      p(cls := "muted small", settingsText(config)),
      div(
        cls := "numbers",
        div(strong(info.running.toString), span("running now")),
        div(strong(info.waiting.toString), span("waiting"))
      ),
      lanes(info.lanes),
      counts(info.counts)
    )

  private def sizeText(config: QueueConfig): String =
    config.capacity.fold("unbounded")(n => s"bounded ($n)")

  // The strategy only matters when a bounded queue is full.
  private def settingsText(config: QueueConfig): String =
    val full = if config.capacity.isDefined then s"when full: ${config.strategy}" else "never full"
    val key  = config.keyField.fold("")(field => s", key from $field")
    s"$full, ${plural(config.maxAttempts, "attempt")}, timeout ${config.timeoutSeconds} s$key"

  private def plural(n: Int, word: String): String = if n == 1 then s"1 $word" else s"$n ${word}s"

  // One bar per lane. The tallest bar is the busiest lane (at least 10 jobs = full height).
  private def lanes(depths: List[Int]): HtmlElement =
    val top = (10 :: depths).max
    div(
      p(cls := "small", s"${plural(depths.size, "partition")}, waiting per lane:"),
      div(
        cls := "lanes",
        depths.zipWithIndex.map { (depth, lane) =>
          div(
            cls := "lane",
            title := s"lane $lane: $depth waiting",
            div(cls := "lane-bar", div(cls := "lane-fill", height := s"${depth * 100 / top}%")),
            span(depth.toString)
          )
        }
      )
    )

  // The statuses in their life order, only those with jobs.
  private def counts(byStatus: Map[String, Int]): HtmlElement =
    val shown = JobStatus.values.toList.map(_.toString).filter(byStatus.contains)
    if shown.isEmpty then p(cls := "muted small", "No jobs yet.")
    else
      div(cls := "counts", shown.map(s => span(Badge.named(s), " ", byStatus(s).toString)))
