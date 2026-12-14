// A table of jobs, one row each. A click on a row opens the job's page.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object JobsTable:
  def view(jobs: List[Job]): HtmlElement =
    if jobs.isEmpty then p(cls := "muted", "No jobs here.")
    else
      table(
        thead(
          tr(
            th("Job"), th("Queue"), th("Handler"), th("Key"), th("Status"),
            th("Attempts"), th("Progress"), th("Created")
          )
        ),
        tbody(jobs.map(row))
      )

  private def row(job: Job): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(job.id))),
      td(code(Format.shortId(job.id))),
      td(job.queue),
      td(job.handler),
      td(job.key.getOrElse("")),
      td(Badge.status(job.status)),
      td(job.attempts.toString),
      td(ProgressBar.small(job.progress)),
      td(cls := "muted", Format.dateTime(job.createdAt))
    )
