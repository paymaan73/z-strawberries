// A table of jobs, one row each. A click on a row opens the job's page. Long values are cut
// short (the whole value is in the tooltip); on narrow screens the "opt" columns are hidden
// and on a phone each row becomes a small card.
//
// The rows are keyed by job id: when the list is loaded again, a row that is still there
// keeps its element and only its cells change, so a focused link keeps its focus.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{Job, JobStatus, Priority}

object JobsTable:
  /** A list that does not change while it is shown. */
  def view(jobs: List[Job]): HtmlElement = view(Val(jobs))

  def view(jobs: Signal[List[Job]]): HtmlElement =
    table(
      cls := "jobs-table",
      thead(
        tr(th("Job"), th("Queue"), th(cls := "opt", "Handler"), th("Status"),
          th(cls := "opt", "Priority"), th(cls := "opt", "Progress"), th(cls := "opt", "Key"),
          th("Updated"))
      ),
      tbody(children <-- jobs.split(_.id)((id, _, job) => row(id, job)))
    )

  private def row(id: String, job: Signal[Job]): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(id))),
      td(Router.link(Page.JobDetail(id), code(Format.shortId(id)))),
      td(child <-- job.map(j => clipped(j.queue))),
      td(cls := "opt", child <-- job.map(j => clipped(j.handler))),
      td(
        cls := "wrap status-cell",
        children <-- job.map(j => List[Option[HtmlElement]](
          Some(Badge.status(j.status)),
          Option.when(j.attempts > 1)(span(cls := "muted small", s" after ${j.attempts} attempts")),
          j.error.map(text => div(cls := "error-text small clip", title := text, text))
        ).flatten)
      ),
      td(cls := "opt", child <-- job.map(j => priority(j.priority))),
      td(cls := "opt", child <-- job.map(progress)),
      td(cls := "opt", child <-- job.map(_.key.fold[HtmlElement](span(cls := "muted", "-"))(k =>
        div(cls := "clip", title := k, code(k))))),
      td(
        cls := "muted",
        title <-- job.map(j => Format.dateTime(j.updatedAt)),
        text <-- job.map(_.updatedAt).combineWith(Clock.now).map(Format.ago(_, _))
      )
    )

  private def clipped(text: String): HtmlElement = div(cls := "clip", title := text, text)

  // The usual priority is quiet; others stand out, higher ones more.
  def priority(p: Int): HtmlElement =
    if p == Priority.normal then span(cls := "muted", p.toString)
    else span(cls := (if p > Priority.normal then "pill priority-high" else "pill priority-low"),
      title := Priority.describe(p), p.toString)

  // A bar only says something for jobs that report progress.
  private def progress(job: Job): HtmlElement =
    if job.progress == 0 && job.status != JobStatus.Running then span(cls := "muted", "-")
    else span(cls := "progress-cell", ProgressBar.small(job.progress), span(cls := "small", s"${job.progress}%"))
