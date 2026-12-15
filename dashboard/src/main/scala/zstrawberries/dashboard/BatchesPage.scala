// Batches: the jobs of one file import (or another bulk enqueue) followed as a whole, newest
// first, with how far each batch is. Reloads on live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.BatchInfo

object BatchesPage:
  def view: HtmlElement =
    val batches = Refresh.load(Refresh.onEvents(LiveEvents.all, 2000))(ServerApi.batches)
    div(
      cls := "batches-page",
      h1("Batches"),
      p(cls := "lead", "Every import of many jobs at once is a batch. Newest first; click one to see its jobs."),
      child <-- Loaded.view(batches) { list =>
        if list.isEmpty then
          p(cls := "empty", "No batches yet. ", Router.link(Page.Import(), "Import jobs from a file"),
            " to start one, or use ", code("POST /jobs/bulk"), ".")
        else
          div(
            p(cls := "muted small count", if list.size == 1 then "1 batch" else s"${list.size} batches"),
            table(
              cls := "jobs-table batches-table",
              thead(tr(th("Batch"), th("Queue"), th(cls := "opt", "Handler"), th("Progress"), th("State"),
                th(cls := "opt", "Created"))),
              tbody(list.sortBy(-_.createdAt).map(row))
            )
          )
      }
    )

  private def row(b: BatchInfo): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.Batch(b.id))),
      td(Router.link(Page.Batch(b.id), title := b.id, BatchPage.nameOf(b))),
      td(div(cls := "clip", title := b.queue, b.queue)),
      td(cls := "opt", div(cls := "clip", title := b.handler, b.handler)),
      td(cls := "wrap", BatchPage.progress(b)),
      td(cls := "status-cell", BatchPage.state(b)),
      td(cls := "opt muted", title := Format.dateTime(b.createdAt), text <-- Clock.now.map(Format.ago(b.createdAt, _)))
    )
