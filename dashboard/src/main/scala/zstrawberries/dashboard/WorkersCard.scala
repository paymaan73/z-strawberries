// The workers card on the Overview: how many of all workers are busy, as one bar, with the
// running and waiting jobs. Each lane of a queue has one worker, and a worker runs one job
// at a time, so a queue has as many workers as lanes.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QueueInfo

object WorkersCard:
  // The numbers follow the data in place, so a focused link keeps its focus.
  def view(queues: Signal[List[QueueInfo]]): HtmlElement =
    val total = queues.map(_.map(_.config.partitions).sum)
    val busy  = queues.map(_.map(q => q.running.min(q.config.partitions)).sum)
    val both  = total.combineWith(busy)
    div(
      cls := "card workers-card",
      div(cls := "card-title-row",
        h2(cls := "card-title", "Workers"),
        Router.link(Page.Busy, cls := "card-link", "What runs now", Icons("arrow"))),
      div(
        cls := "capacity",
        div(cls := "capacity-figure",
          strong(text <-- busy.map(_.toString)),
          span(cls := "muted", text <-- total.map(t => s"of $t busy"))),
        span(cls := "capacity-share", text <-- both.map((t, b) => percentOf(b, t)))
      ),
      child <-- both.map((t, b) => meter(b, t)),
      div(
        cls := "mini-stats",
        stat(both.map((t, b) => t - b), "idle"),
        stat(queues.map(_.map(_.running).sum), "jobs running"),
        stat(queues.map(_.map(_.waiting).sum), "jobs waiting"),
        stat(queues.map(_.size), "queues")
      )
    )

  private def stat(n: Signal[Int], caption: String): HtmlElement =
    div(strong(text <-- n.map(_.toString)), span(caption))

  private def percentOf(part: Int, whole: Int): String =
    if whole == 0 then "0%" else s"${part * 100 / whole}%"

  /** A thin bar: green, then amber from 70%, red from 90%. */
  private[dashboard] def meter(part: Long, whole: Long): HtmlElement =
    val share = if whole <= 0 then 0.0 else (part.toDouble / whole).min(1.0)
    val level = if share >= 0.9 then "high" else if share >= 0.7 then "mid" else "low"
    div(cls := s"meter $level", role := "presentation",
      div(cls := "meter-fill", width := f"${share * 100}%.1f%%"))
