// Overview: totals over all queues, then one card per queue. Reloads on live events.
// Every number links to the jobs behind it.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QueueInfo

object OverviewPage:
  def view: HtmlElement =
    val queues = Refresh.load(Refresh.onAnyChange)(ServerApi.queues)
    div(
      h1("Overview"),
      p(cls := "lead", "All queues at a glance. Click a number or a queue to see its jobs."),
      child <-- Loaded.view(queues)(all => div(attention(all), totals(all), cards(all)))
    )

  // Failed jobs need a person: say so at the top, with a link to them.
  private def attention(queues: List[QueueInfo]): Node =
    val failed = queues.map(_.counts.getOrElse("Failed", 0)).sum
    if failed == 0 then emptyNode
    else
      div(
        cls := "notice bad",
        strong(Format.plural(failed, "job"), " failed."),
        " They will not run again by themselves. ",
        Router.link(Page.Jobs(status = "Failed"), "Review failed jobs")
      )

  private def cards(queues: List[QueueInfo]): HtmlElement =
    if queues.isEmpty then p(cls := "empty", "No queues are configured on this server.")
    else
      div(
        h2(cls := "section-title", s"Queues (${queues.size})"),
        div(cls := "cards", queues.map(QueueCard.view))
      )

  private def totals(queues: List[QueueInfo]): HtmlElement =
    def count(status: String) = queues.map(_.counts.getOrElse(status, 0)).sum
    div(
      cls := "tiles",
      tile("running now", queues.map(_.running).sum, "status-running", Page.Jobs(status = "Running")),
      tile("waiting in queues", queues.map(_.waiting).sum, "status-enqueued", Page.Jobs(status = "Enqueued")),
      tile("scheduled", count("Scheduled"), "status-scheduled", Page.Scheduled),
      tile("succeeded", count("Succeeded"), "status-succeeded", Page.Jobs(status = "Succeeded")),
      tile("failed", count("Failed"), "status-failed", Page.Jobs(status = "Failed"))
    )

  private def tile(caption: String, number: Int, color: String, target: Page): HtmlElement =
    Router.link(target, cls := s"tile $color", strong(number.toString), span(caption))
