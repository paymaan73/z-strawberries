// A table of jobs, one row each. A click on a row opens the job's page.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{Job, JobStatus}

object JobsTable:
  def view(jobs: List[Job]): HtmlElement =
    table(
      thead(
        tr(th("Job"), th("Queue"), th("Handler"), th("Status"), th("Progress"), th("Key"), th("Updated"))
      ),
      tbody(jobs.map(row))
    )

  private def row(job: Job): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(job.id))),
      td(Router.link(Page.JobDetail(job.id), code(Format.shortId(job.id)))),
      td(job.queue),
      td(job.handler),
      td(
        cls := "wrap",
        Badge.status(job.status),
        Option.when(job.attempts > 1)(span(cls := "muted small", s" after ${job.attempts} attempts")),
        job.error.map(text => div(cls := "error-text small clip", title := text, text))
      ),
      td(progress(job)),
      td(job.key.fold[Node](span(cls := "muted", "-"))(code(_))),
      td(
        cls := "muted",
        title := Format.dateTime(job.updatedAt),
        text <-- Clock.now.map(Format.ago(job.updatedAt, _))
      )
    )

  // A bar only says something for jobs that report progress.
  private def progress(job: Job): Node =
    if job.progress == 0 && job.status != JobStatus.Running then span(cls := "muted", "-")
    else span(cls := "progress-cell", ProgressBar.small(job.progress), span(cls := "small", s"${job.progress}%"))
