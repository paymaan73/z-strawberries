// The workers card on the Overview. Each lane of a queue has one worker, and a worker runs
// one job at a time, so a queue has as many workers as lanes.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QueueInfo

object WorkersCard:
  def view(queues: List[QueueInfo]): HtmlElement =
    val total = queues.map(_.config.partitions).sum
    val busy  = queues.map(q => q.running.min(q.config.partitions)).sum
    div(
      cls := "card panel",
      div(cls := "panel-head", h2("Workers"), span(cls := "pill", s"${percentOf(busy, total)} busy")),
      div(
        cls := "worker-numbers",
        number(total, "workers"),
        number(busy, "busy"),
        number(total - busy, "idle"),
        number(queues.map(_.waiting).sum, "jobs waiting")
      ),
      meter(busy, total),
      table(
        cls := "compact",
        thead(tr(th("Queue"), th("Workers"), th("Busy"), th("Waiting"), th("Load"))),
        tbody(queues.map { q =>
          val used = q.running.min(q.config.partitions)
          tr(
            td(Router.link(Page.Jobs(queue = q.config.name), q.config.name)),
            td(q.config.partitions.toString),
            td(used.toString),
            td(q.waiting.toString),
            td(meter(used, q.config.partitions))
          )
        })
      ),
      p(cls := "muted small", "A queue has one worker per lane; each worker runs one job at a time.")
    )

  private def number(n: Int, caption: String): HtmlElement =
    div(strong(n.toString), span(caption))

  private def percentOf(part: Int, whole: Int): String =
    if whole == 0 then "0%" else s"${part * 100 / whole}%"

  private[dashboard] def meter(part: Long, whole: Long): HtmlElement =
    val share = if whole <= 0 then 0.0 else (part.toDouble / whole).min(1.0)
    val level = if share >= 0.9 then "high" else if share >= 0.7 then "mid" else "low"
    div(cls := s"meter $level", div(cls := "meter-fill", width := f"${share * 100}%.1f%%"))
