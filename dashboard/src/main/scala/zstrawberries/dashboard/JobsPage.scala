// Jobs: the newest jobs, filtered by queue and status. Reloads on live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.JobStatus

object JobsPage:
  def view: HtmlElement =
    val queue  = Var("") // "" = all queues
    val status = Var("") // "" = all statuses
    // A new filter starts a new load; inside it, every live event reloads the list.
    val jobs = queue.signal.combineWith(status.signal).flatMapSwitch { (q, s) =>
      Refresh.load(Refresh.onAnyChange)(ServerApi.jobs(chosen(q), chosen(s), 200))
    }
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      h1("Jobs"),
      p(cls := "lead", "Newest first (the last 200). Click a job to see its whole life."),
      div(
        cls := "filters",
        Field("Queue", "", Field.choice(queue, queueNames, "all queues")),
        Field("Status", "", Field.choice(status, Val(statusNames), "all statuses"))
      ),
      child <-- Loaded.view(jobs)(JobsTable.view)
    )

  private def chosen(text: String): Option[String] = Option(text).filter(_.nonEmpty)

  private val statusNames: List[String] = JobStatus.values.toList.map(_.toString)
