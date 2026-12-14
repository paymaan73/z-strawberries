// A table of jobs, one row each. A click on a row opens the job's page. Long values are cut
// short (the whole value is in the tooltip); on narrow screens the "opt" columns are hidden
// and on a phone each row becomes a small card.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{Job, JobStatus}

object JobsTable:
  def view(jobs: List[Job]): HtmlElement =
    table(
      cls := "jobs-table",
      thead(
        tr(th("Job"), th("Queue"), th(cls := "opt", "Handler"), th("Status"), th(cls := "opt", "Progress"),
          th(cls := "opt", "Key"), th("Updated"))
      ),
      tbody(jobs.map(row))
    )

  private def row(job: Job): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(job.id))),
      td(Router.link(Page.JobDetail(job.id), code(Format.shortId(job.id)))),
      td(clipped(job.queue)),
      td(cls := "opt", clipped(job.handler)),
      td(
        cls := "wrap status-cell",
        Badge.status(job.status),
        Option.when(job.attempts > 1)(span(cls := "muted small", s" after ${job.attempts} attempts")),
        job.error.map(text => div(cls := "error-text small clip", title := text, text))
      ),
      td(cls := "opt", progress(job)),
      td(cls := "opt", job.key.fold[Node](span(cls := "muted", "-"))(k => div(cls := "clip", title := k, code(k)))),
      td(
        cls := "muted",
        title := Format.dateTime(job.updatedAt),
        text <-- Clock.now.map(Format.ago(job.updatedAt, _))
      )
    )

  private def clipped(text: String): HtmlElement = div(cls := "clip", title := text, text)

  // A bar only says something for jobs that report progress.
  private def progress(job: Job): Node =
    if job.progress == 0 && job.status != JobStatus.Running then span(cls := "muted", "-")
    else span(cls := "progress-cell", ProgressBar.small(job.progress), span(cls := "small", s"${job.progress}%"))
