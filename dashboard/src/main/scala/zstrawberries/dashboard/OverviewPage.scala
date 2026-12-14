// Overview: totals over all queues, then one card per queue. Reloads on live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QueueInfo

object OverviewPage:
  def view: HtmlElement =
    val queues = Refresh.load(Refresh.onAnyChange)(ServerApi.queues)
    div(
      h1("Queues"),
      p(cls := "lead", "Every queue with its lanes and jobs. This page updates live."),
      child <-- Loaded.view(queues)(all => div(totals(all), cards(all)))
    )

  private def cards(queues: List[QueueInfo]): HtmlElement =
    div(cls := "cards", queues.map(QueueCard.view))

  private def totals(queues: List[QueueInfo]): HtmlElement =
    def count(status: String) = queues.map(_.counts.getOrElse(status, 0)).sum
    div(
      cls := "tiles",
      tile("running now", queues.map(_.running).sum, "status-running"),
      tile("waiting", queues.map(_.waiting).sum, "status-enqueued"),
      tile("scheduled", count("Scheduled"), "status-scheduled"),
      tile("succeeded", count("Succeeded"), "status-succeeded"),
      tile("failed", count("Failed"), "status-failed")
    )

  private def tile(caption: String, number: Int, color: String): HtmlElement =
    div(cls := s"tile $color", strong(number.toString), span(caption))
