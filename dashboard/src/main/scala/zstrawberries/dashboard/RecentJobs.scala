// The newest jobs on the Overview, with a quick filter. Updates with the live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object RecentJobs:
  private val filters = List("All" -> None, "Running" -> Some("Running"), "Waiting" -> Some("Enqueued"),
    "Scheduled" -> Some("Scheduled"), "Failed" -> Some("Failed"), "Succeeded" -> Some("Succeeded"))

  def view: HtmlElement =
    val chosen = Var(Option.empty[String])
    val jobs   = Refresh.keep(chosen.signal, () => Refresh.onAnyChange)(status => ServerApi.jobs(None, status, 10))
    div(
      cls := "card recent",
      div(
        cls := "card-title-row",
        h2(cls := "card-title", "Recent jobs"),
        div(cls := "segmented small-seg", role := "group", aria.label := "Show jobs", filters.map { (text, status) =>
          button(typ := "button", cls := "seg", cls("on") <-- chosen.signal.map(_ == status), text,
            aria.pressed <-- chosen.signal.map(c => if c == status then "true" else "false"),
            onClick --> (_ => chosen.set(status)))
        }),
        child <-- chosen.signal.map(status =>
          Router.link(Page.Jobs(status = status.getOrElse("")), cls := "card-link", "View all", Icons("arrow")))
      ),
      // Updated in place (rows keyed by job id), so a focused job link keeps its focus.
      child <-- Loaded.live(jobs, 300) { list =>
        div(child <-- list.map(_.isEmpty).distinct.combineWith(chosen.signal).map {
          case (true, None) =>
            EmptyState("inbox", "No jobs yet",
              "Jobs show up here as soon as they are enqueued: from your app, the API, the CLI or this dashboard.",
              Some(Router.link(Page.Enqueue, cls := "button primary", Icons("plus"), "New job")))
          case (true, Some(status)) =>
            EmptyState("check", s"No ${filters.find(_._2.contains(status)).fold(status)(_._1).toLowerCase} jobs right now", "", None)
          case _ => div(cls := "table-scroll flush", JobsTable.view(list))
        })
      }
    )
