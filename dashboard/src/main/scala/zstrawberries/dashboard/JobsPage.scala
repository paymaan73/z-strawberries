// Jobs: the newest jobs, filtered by queue and status (kept in the address) and by a
// search box (id, handler, key or payload). Reloads on live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{Job, JobStatus}

object JobsPage:
  private val limit = 500

  def view(startQueue: String, startStatus: String): HtmlElement =
    val queue  = Var(startQueue)  // "" = all queues
    val status = Var(startStatus) // "" = all statuses
    val search = Var("")
    // A new filter starts a new load; inside it, every live event reloads the list.
    val filters = queue.signal.combineWith(status.signal)
    val jobs = filters.flatMapSwitch { (q, s) =>
      Refresh.load(Refresh.onAnyChange)(ServerApi.jobs(chosen(q), chosen(s), limit))
    }
    val shown = jobs.combineWith(search.signal).map { (reply, text) =>
      reply.map(_.map(_.filter(matches(_, text.trim.toLowerCase))))
    }
    val filtered = filters.combineWith(search.signal).map((q, s, t) => q.nonEmpty || s.nonEmpty || t.nonEmpty)
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      h1("Jobs"),
      p(cls := "lead", "Newest first. Click a job to see what it did, step by step."),
      // The address follows the filters, so a filtered list can be bookmarked or shared.
      filters --> ((q, s) => Router.replace(Page.Jobs(q, s))),
      div(
        cls := "filters",
        Field("Search", "", Field.search(search, "id, handler, key or payload")),
        Field("Queue", "", Field.choice(queue, queueNames, "all queues")),
        Field("Status", "", Field.choice(status, Val(statusNames), "all statuses")),
        child <-- filtered.map(on =>
          if !on then emptyNode
          else
            button(
              cls := "button link clear", typ := "button", "Clear filters",
              onClick --> { _ => queue.set(""); status.set(""); search.set("") }
            )
        )
      ),
      child <-- Loaded.view(shown.combineWith(filtered).map((r, f) => r.map(_.map(_ -> f)))) {
        (list, isFiltered) =>
          div(
            p(cls := "muted small count", countText(list.size)),
            if list.nonEmpty then JobsTable.view(list)
            else if isFiltered then p(cls := "empty", "No jobs match these filters.")
            else
              p(
                cls := "empty",
                "No jobs yet. Enqueue one with ",
                Router.link(Page.Enqueue, "New job"),
                ", from your app, or with the command line: ",
                code("z-strawberries enqueue QUEUE HANDLER")
              )
          )
      }
    )

  private def countText(n: Int): String =
    if n >= limit then s"The newest $limit jobs" else Format.plural(n, "job")

  private def matches(job: Job, text: String): Boolean =
    text.isEmpty || (job.id :: job.handler :: job.key.toList ++ job.payload.values ++ job.error.toList)
      .exists(_.toLowerCase.contains(text))

  private def chosen(text: String): Option[String] = Option(text).filter(_.nonEmpty)

  private val statusNames: List[String] = JobStatus.values.toList.map(_.toString)
