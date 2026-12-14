// The newest jobs on the Overview, with a quick filter. Updates with the live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object RecentJobs:
  private val filters = List("All" -> None, "Running" -> Some("Running"), "Waiting" -> Some("Enqueued"),
    "Scheduled" -> Some("Scheduled"), "Failed" -> Some("Failed"), "Succeeded" -> Some("Succeeded"))

  def view: HtmlElement =
    val chosen = Var(Option.empty[String])
    val jobs   = chosen.signal.flatMapSwitch(status =>
      Refresh.load(Refresh.onAnyChange)(ServerApi.jobs(None, status, 12)))
    div(
      cls := "recent",
      div(
        cls := "panel-head",
        h2("Recent jobs"),
        div(cls := "segmented small-seg", role := "group", aria.label := "Show jobs", filters.map { (text, status) =>
          button(typ := "button", cls := "seg", cls("on") <-- chosen.signal.map(_ == status), text,
            aria.pressed <-- chosen.signal.map(c => if c == status then "true" else "false"),
            onClick --> (_ => chosen.set(status)))
        }),
        child <-- chosen.signal.map(status =>
          Router.link(Page.Jobs(status = status.getOrElse("")), cls := "see-all", "View all jobs"))
      ),
      child <-- Loaded.view(jobs, 300) { list =>
        if list.isEmpty then p(cls := "empty", "No jobs here right now.")
        else JobsTable.view(list)
      }
    )
