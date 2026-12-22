// The queues of the Overview in one table: how busy each queue's workers are, its running,
// waiting, failed and succeeded jobs, and Pause or Resume. The busiest queues come first and
// only the first eight are shown until "Show all"; a click on a column head sorts by it.
// Rows are keyed by queue, so a focused link or button keeps its focus on a reload.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.QueueInfo

object QueueTable:
  private val shortList = 8

  private enum Sort(val title: String):
    case Activity extends Sort("Activity")
    case Name     extends Sort("Queue")
    case Load     extends Sort("Load")
    case Waiting  extends Sort("Waiting")
    case Failed   extends Sort("Failed")

  private def busy(q: QueueInfo): Int = q.running.min(q.config.partitions)
  private def failed(q: QueueInfo): Int = q.counts.getOrElse("Failed", 0)
  private def load(q: QueueInfo): Double = busy(q).toDouble / q.config.partitions.max(1)

  private def sorted(list: List[QueueInfo], by: Sort): List[QueueInfo] =
    by match
      case Sort.Activity => list.sortBy(q => (-(q.waiting + q.running), -failed(q), q.config.name))
      case Sort.Name     => list.sortBy(_.config.name)
      case Sort.Load     => list.sortBy(q => (-load(q), -q.running, q.config.name))
      case Sort.Waiting  => list.sortBy(q => (-q.waiting, q.config.name))
      case Sort.Failed   => list.sortBy(q => (-failed(q), q.config.name))

  def view(queues: Signal[List[QueueInfo]]): HtmlElement =
    val by = Var(Sort.Activity)
    val all = Var(false)
    val shown = queues.combineWith(by.signal, all.signal).map((list, s, everything) =>
      val ordered = sorted(list, s)
      if everything then ordered else ordered.take(shortList))
    div(
      cls := "card queue-table-card",
      idAttr := "queues",
      div(
        cls := "card-title-row",
        h2(cls := "card-title", "Queues"),
        span(cls := "count-badge muted-badge", text <-- queues.map(_.size.toString)),
        span(cls := "card-hint", "Busiest first. Each lane has one worker; a worker runs one job at a time.")
      ),
      div(
        cls := "table-scroll",
        table(
          cls := "data-table queue-table",
          thead(tr(
            head(Sort.Name, by, "name"),
            head(Sort.Load, by, "load-col"),
            th(cls := "num opt", "Running"),
            head(Sort.Waiting, by, "num"),
            head(Sort.Failed, by, "num"),
            th(cls := "num opt", "Succeeded"),
            th(span(cls := "sr-only", "Actions"))
          )),
          tbody(children <-- shown.split(_.config.name)((name, _, q) => row(name, q)))
        )
      ),
      child <-- queues.map(_.size > shortList).distinct.map(more =>
        if !more then emptyNode
        else
          div(cls := "card-foot",
            button(typ := "button", cls := "button link",
              text <-- all.signal.combineWith(queues.map(_.size)).map((on, n) =>
                if on then "Show the busiest 8" else s"Show all $n queues"),
              aria.expanded <-- all.signal,
              onClick --> (_ => all.update(!_))))
      )
    )

  // A column head that sorts: a second click goes back to the busiest first.
  private def head(sort: Sort, by: Var[Sort], css: String): HtmlElement =
    th(
      cls := css,
      aria.sort <-- by.signal.map(s => if s == sort then (if sort == Sort.Name then "ascending" else "descending") else "none"),
      button(
        typ := "button", cls := "sort-button",
        cls("on") <-- by.signal.map(_ == sort),
        title := s"Sort by ${sort.title.toLowerCase}",
        sort.title,
        Icons("chevron", "sort-icon"),
        onClick --> (_ => by.update(s => if s == sort then Sort.Activity else sort))
      )
    )

  private def row(name: String, q: Signal[QueueInfo]): HtmlElement =
    val working = Var(false)
    val paused = q.map(_.paused).distinct
    tr(
      cls("is-paused") <-- paused,
      td(
        cls := "queue-name",
        Router.link(Page.Jobs(queue = name), name),
        child <-- q.map(_.config.external).distinct.map(on =>
          if on then span(cls := "pill external-pill",
            title := "Pull workers outside the server lease its jobs", "external")
          else emptyNode),
        child <-- paused.map(on => if on then QueueCard.pausedPill else emptyNode),
        child <-- q.map(_.stuck).distinct.map(n =>
          if n == 0 then emptyNode else span(cls := "pill warn-pill", s"$n stuck"))
      ),
      td(
        cls := "load-cell",
        div(cls := "load",
          child <-- q.map(x => WorkersCard.meter(busy(x), x.config.partitions)),
          span(cls := "load-text", text <-- q.map(x => s"${busy(x)}/${x.config.partitions}")))
      ),
      td(cls := "num opt", text <-- q.map(_.running.toString)),
      td(cls := "num", cls("zero") <-- q.map(_.waiting == 0), text <-- q.map(_.waiting.toString)),
      td(cls := "num", cls("zero") <-- q.map(failed(_) == 0), cls("bad") <-- q.map(failed(_) > 0),
        text <-- q.map(failed(_).toString)),
      td(cls := "num opt", cls("zero") <-- q.map(_.counts.getOrElse("Succeeded", 0) == 0),
        text <-- q.map(_.counts.getOrElse("Succeeded", 0).toString)),
      td(
        cls := "row-end",
        button(
          typ := "button", cls := "icon-button small", disabled <-- working.signal,
          aria.label <-- paused.map(on => if on then s"Resume queue $name" else s"Pause queue $name"),
          title <-- paused.map(on => if on then "Resume: let its jobs start again"
            else "Pause: start none of its jobs; running ones go on to their end, new ones wait"),
          child <-- paused.map(on => Icons(if on then "play" else "pause")),
          onClick.compose(_.sample(paused)) --> (on => toggle(name, !on, working))
        )
      )
    )

  private def toggle(name: String, pause: Boolean, working: Var[Boolean]): Unit =
    val ok = !pause || dom.window.confirm(s"Pause queue $name? None of its jobs starts until " +
      "you resume it; running jobs go on to their end and new jobs wait.")
    if ok then
      working.set(true)
      ServerApi.pauseQueue(name, pause).foreach { reply =>
        working.set(false)
        reply match
          case Left(e)  => Toast.error(e)
          case Right(_) =>
            Toast.ok(if pause then s"Queue $name paused." else s"Queue $name resumed.")
            QueueCard.changed.emit(())
      }(unsafeWindowOwner)
