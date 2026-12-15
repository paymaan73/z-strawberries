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
      // Updated in place, row by row (keyed by batch id): a focused link keeps its focus.
      child <-- Loaded.live(batches) { list =>
        val newest = list.map(_.sortBy(-_.createdAt))
        div(
          child.maybe <-- newest.map(_.isEmpty).distinct.map(empty => Option.when(empty)(
            p(cls := "empty", "No batches yet. ", Router.link(Page.Import(), "Import jobs from a file"),
              " to start one, or use ", code("POST /jobs/bulk"), "."))),
          div(
            display <-- newest.map(l => if l.isEmpty then "none" else ""),
            p(cls := "muted small count", text <-- newest.map(l => if l.size == 1 then "1 batch" else s"${l.size} batches")),
            table(
              cls := "jobs-table batches-table",
              thead(tr(th("Batch"), th("Queue"), th(cls := "opt", "Handler"), th("Progress"), th("State"),
                th(cls := "opt", "Created"))),
              tbody(children <-- newest.split(_.id)((id, first, b) => row(id, first, b)))
            )
          )
        )
      }
    )

  private def row(id: String, first: BatchInfo, b: Signal[BatchInfo]): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.Batch(id))),
      td(Router.link(Page.Batch(id), title := id, text <-- b.map(BatchPage.nameOf))),
      td(div(cls := "clip", title := first.queue, first.queue)),
      td(cls := "opt", div(cls := "clip", title := first.handler, first.handler)),
      td(cls := "wrap", child <-- b.distinctBy(x => (x.finished, x.total, x.succeeded, x.failed)).map(BatchPage.progress)),
      td(cls := "status-cell", child <-- b.distinctBy(x => (x.done, x.failed)).map(BatchPage.state)),
      td(cls := "opt muted", title := Format.dateTime(first.createdAt), text <-- Clock.now.map(Format.ago(first.createdAt, _)))
    )
