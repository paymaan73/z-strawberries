// The workers card on the Overview. Each lane of a queue has one worker, and a worker runs
// one job at a time, so a queue has as many workers as lanes.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QueueInfo

object WorkersCard:
  // The numbers follow the data in place and the rows are keyed by queue, so a focused queue
  // link keeps its focus when the numbers change.
  def view(queues: Signal[List[QueueInfo]]): HtmlElement =
    val total = queues.map(_.map(_.config.partitions).sum)
    val busy  = queues.map(_.map(q => q.running.min(q.config.partitions)).sum)
    val both  = total.combineWith(busy)
    div(
      cls := "card panel",
      div(cls := "panel-head", h2("Workers"),
        span(cls := "pill", text <-- both.map((t, b) => s"${percentOf(b, t)} busy")),
        Router.link(Page.Busy, cls := "see-all", "What runs now")),
      div(
        cls := "worker-numbers",
        number(total, "workers"),
        number(busy, "busy"),
        number(both.map((t, b) => t - b), "idle"),
        number(queues.map(_.map(_.waiting).sum), "jobs waiting")
      ),
      child <-- both.map((t, b) => meter(b, t)),
      table(
        cls := "compact",
        thead(tr(th("Queue"), th("Workers"), th("Busy"), th("Waiting"), th("Load"))),
        tbody(children <-- queues.split(_.config.name) { (name, _, q) =>
          val used = q.map(x => x.running.min(x.config.partitions))
          tr(
            td(Router.link(Page.Jobs(queue = name), name),
              child <-- q.map(_.paused).distinct.map(on =>
                if on then QueueCard.pausedPill else emptyNode)),
            td(text <-- q.map(_.config.partitions.toString)),
            td(text <-- used.map(_.toString)),
            td(text <-- q.map(_.waiting.toString)),
            td(child <-- used.combineWith(q.map(_.config.partitions)).map((u, p) => meter(u, p)))
          )
        })
      ),
      p(cls := "muted small",
        "A queue has one worker per lane; each worker runs one job at a time, the highest " +
          "priority first.")
    )

  private def number(n: Signal[Int], caption: String): HtmlElement =
    div(strong(text <-- n.map(_.toString)), span(caption))

  private def percentOf(part: Int, whole: Int): String =
    if whole == 0 then "0%" else s"${part * 100 / whole}%"

  private[dashboard] def meter(part: Long, whole: Long): HtmlElement =
    val share = if whole <= 0 then 0.0 else (part.toDouble / whole).min(1.0)
    val level = if share >= 0.9 then "high" else if share >= 0.7 then "mid" else "low"
    div(cls := s"meter $level", div(cls := "meter-fill", width := f"${share * 100}%.1f%%"))
