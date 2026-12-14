// Overview: how the jobs, the workers and the server are doing, on one page.
// Job numbers follow the live events; the server's resources are read every 5 s.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{QueueInfo, SystemInfo}

object OverviewPage:
  def view: HtmlElement =
    val queues = Refresh.load(Refresh.onAnyChange)(ServerApi.queues)
    val system = Refresh.load(EventStream.periodic(5000).mapToUnit)(ServerApi.system)
    div(
      cls := "overview",
      div(
        cls := "title-row",
        div(h1("Overview"), p(cls := "lead", "Jobs, workers and the server at a glance.")),
        child <-- system.map(_.flatMap(_.toOption).fold(emptyNode)(health))
      ),
      child <-- Loaded.view(queues, 76)(all => div(attention(all), totals(all))),
      div(
        cls := "overview-grid",
        child <-- Loaded.view(system, 300)(ServerCard.view),
        child <-- Loaded.view(queues, 300)(WorkersCard.view)
      ),
      h2(cls := "section-title", "Resource usage"),
      child <-- Loaded.view(system, 200)(ResourceCards.view),
      RecentJobs.view,
      child <-- Loaded.view(queues, 220)(cards)
    )

  // The status chip at the top right: up since when, and which version.
  private def health(info: SystemInfo): HtmlElement =
    div(
      cls := "health",
      span(cls := "dot"),
      div(strong("Server running"), span(cls := "muted small",
        s"up ${Format.span(info.now - info.startedAt)}, version ${info.version}"))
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
