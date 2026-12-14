// Scheduled: jobs that wait for their time. Recurring ones (every N seconds, cron) are
// templates: each time they fire, a new run is enqueued as their child.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object ScheduledPage:
  def view: HtmlElement =
    val jobs = Refresh.load(Refresh.onAnyChange)(ServerApi.jobs(None, Some("Scheduled"), 500))
    div(
      h1("Scheduled"),
      p(cls := "lead", "Delayed and recurring jobs, the next run first."),
      child <-- Loaded.view(jobs) { all =>
        val (recurring, once) = all.sortBy(_.runAt.getOrElse(0L)).partition(_.isRecurring)
        if all.isEmpty then
          p(
            cls := "empty",
            "Nothing is scheduled. Choose \"After a delay\", \"At a time\", \"Repeat\" or ",
            "\"Cron\" on ", Router.link(Page.Enqueue, "New job"), ", or send ",
            code("delaySeconds"), ", ", code("runAt"), ", ", code("everySeconds"), " or ",
            code("cron"), " with POST /jobs."
          )
        else
          div(
            sectionTag(h2(s"Recurring (${recurring.size})"), jobTable(recurring)),
            sectionTag(h2(s"Delayed, run once (${once.size})"), jobTable(once))
          )
      }
    )

  private def jobTable(jobs: List[Job]): HtmlElement =
    if jobs.isEmpty then p(cls := "muted", "None.")
    else
      table(
        thead(
          tr(th("Job"), th("Queue"), th("Handler"), th("Repeats"), th("Next run"), th("Created"))
        ),
        tbody(jobs.map(row))
      )

  private def row(job: Job): HtmlElement =
    val next = job.runAt.getOrElse(0L)
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(job.id))),
      td(code(Format.shortId(job.id))),
      td(job.queue),
      td(job.handler),
      td(Format.repeats(job)),
      td(
        Format.dateTime(next),
        " ",
        // Only this text changes, every second.
        span(cls := "muted", text <-- Clock.now.map(now => Format.until(next, now)))
      ),
      td(cls := "muted", Format.dateTime(job.createdAt))
    )
