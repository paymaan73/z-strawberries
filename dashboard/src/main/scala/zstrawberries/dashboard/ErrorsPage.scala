// Errors: every failed attempt of the project's jobs grouped by job kind, error class and
// normalized message (docs/errors.md). The list shows each group with its failures in the
// last 24 hours, its counts and when it was last seen, filtered by status; a group's page
// shows the sample message, the newest backtrace, the hourly counts and the recent jobs, with
// Resolve, Ignore, Reopen and Retry failed jobs.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.{svg as s, *}
import org.scalajs.dom
import zstrawberries.model.*

object ErrorsPage:
  /** Fires after a status change or retry, so the list and the sidebar count reload. */
  val changed: EventBus[Unit] = EventBus[Unit]()

  /** Open error groups, for the sidebar's badge: read every 15 s and after a change. */
  lazy val openCount: Signal[Int] =
    EventStream.merge(EventStream.unit(), EventStream.periodic(15000).drop(1).mapToUnit,
      changed.events)
      .flatMapSwitch(_ => ServerApi.errorGroups(ErrorStatus.open, 1000))
      .collect { case Right(list) => list.size }
      .startWith(0)

  private val filters = List(ErrorStatus.open -> "Open", ErrorStatus.resolved -> "Resolved",
    ErrorStatus.ignored -> "Ignored", "all" -> "All")

  def view(status: String): HtmlElement =
    val shown = if (filters.map(_._1)).contains(status) then status else ErrorStatus.open
    val refresh = EventStream.merge(EventStream.unit(),
      EventStream.periodic(10000).drop(1).mapToUnit, changed.events)
    val data = Refresh.load(refresh)(ServerApi.errorGroups(shown))
    div(
      cls := "errors-page",
      div(
        cls := "page-header",
        div(cls := "page-heading",
          h1("Errors"),
          p(cls := "lead", "Failed attempts grouped by job kind, error class and message, with " +
            "ids, numbers and strings left out. Resolve a group when it is fixed: if it fails " +
            "again it opens again.")),
        div(cls := "page-actions",
          div(cls := "segmented", role := "group", aria.label := "Status",
            filters.map((value, label) =>
              Router.link(Page.Errors(value), cls := "seg", cls("on") := value == shown,
                aria.current := (if value == shown then "page" else "false"), label))))
      ),
      child <-- Loaded.live(data, 240)(list => table(list, shown))
    )

  private def table(list: Signal[List[ErrorGroup]], status: String): HtmlElement =
    div(
      cls := "card errors-card",
      div(
        cls := "card-title-row",
        h2(cls := "card-title", "Error groups"),
        span(cls := "count-badge", cls("muted-badge") <-- list.map(_.isEmpty || status != ErrorStatus.open),
          text <-- list.map(_.size.toString)),
        span(cls := "card-hint", "Newest first. Counts are failed attempts; a job that " +
          "failed three times counts three times and once in Jobs.")
      ),
      child <-- list.map(_.isEmpty).distinct.map { empty =>
        if empty then
          EmptyState("check-circle",
            if status == ErrorStatus.open then "No open errors" else "No error groups here",
            if status == ErrorStatus.open then
              "Every failed attempt lands in a group here, with its message and backtrace. " +
                "None is open now."
            else "Groups with this status show here.",
            Option.when(status != ErrorStatus.open)(
              Router.link(Page.Errors(), cls := "button", "Open errors")))
        else
          div(
            cls := "table-scroll",
            htmlTag("table")(
              cls := "data-table errors-table",
              thead(tr(
                th("Error"),
                th(cls := "opt", "Last 24 h"),
                th(cls := "num", "Attempts"),
                th(cls := "num opt", "Jobs"),
                th("Last seen"),
                th(cls := "opt", "Status"),
                th(span(cls := "sr-only", "Open"))
              )),
              tbody(children <-- list.split(_.id)((id, _, g) => row(id, g)))
            )
          )
      }
    )

  private def row(id: String, g: Signal[ErrorGroup]): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.ErrorDetail(id))),
      td(
        cls := "error-cell",
        div(cls := "error-head",
          Router.link(Page.ErrorDetail(id), strong(child.text <-- g.map(_.errorClass))),
          span(cls := "muted small", child.text <-- g.map(_.jobKind)),
          child <-- g.map(x => if x.regressedAt.isDefined && x.status == ErrorStatus.open then
            span(cls := "pill warn-pill", "regressed") else emptyNode)),
        div(cls := "error-message clip", title <-- g.map(_.message), child.text <-- g.map(_.message))
      ),
      td(cls := "opt", child <-- g.map(_.hourly).distinct.map(h =>
        hourly(h, small = true, s"Failed attempts per hour, last 24 hours: ${h.sum}"))),
      td(cls := "num", child.text <-- g.map(x => Format.thousands(x.count.toInt))),
      td(cls := "num opt", child.text <-- g.map(x => Format.thousands(x.jobs.toInt))),
      td(cls := "muted nowrap", title <-- g.map(x => Format.stamp(x.lastSeen)),
        text <-- g.map(_.lastSeen).combineWith(Clock.now).map((at, now) => Format.ago(at, now))),
      td(cls := "opt", child <-- g.map(_.status).distinct.map(statusBadge)),
      td(cls := "row-end", Icons("chevron", "muted"))
    )

  def statusBadge(status: String): HtmlElement =
    val css = status match
      case ErrorStatus.open     => "status-failed"
      case ErrorStatus.resolved => "status-succeeded"
      case _                    => "status-cancelled"
    span(cls := s"badge $css", status)

  /** Failed attempts per hour as bars, oldest left, the current hour right. */
  def hourly(counts: List[Int], small: Boolean, label: String): HtmlElement =
    val w = if small then 96.0 else 480.0
    val h = if small then 24.0 else 72.0
    val top = counts.maxOption.getOrElse(0).max(1).toDouble
    val step = w / counts.size.max(1)
    val gap = if small then 1.0 else 3.0
    div(
      cls := (if small then "hour-bars small" else "hour-bars"),
      role := "img", aria.label := label, title := label,
      s.svg(
        s.viewBox := s"0 0 $w $h", s.preserveAspectRatio := "none",
        counts.zipWithIndex.map { (n, i) =>
          val bh = if n == 0 then 1.0 else (n / top * (h - 2)).max(2)
          s.rect(s.cls := (if n == 0 then "bar zero" else "bar"),
            s.x := f"${i * step + gap / 2}%.1f", s.y := f"${h - bh}%.1f",
            s.width := f"${(step - gap).max(1)}%.1f", s.height := f"$bh%.1f")
        }
      )
    )

  // ---- one group ----

  def detail(id: String): HtmlElement =
    val reloads = EventBus[Unit]()
    val refresh = EventStream.merge(EventStream.unit(),
      EventStream.periodic(10000).drop(1).mapToUnit, reloads.events)
    val data = Refresh.load(refresh)(ServerApi.errorGroup(id))
    div(
      cls := "errors-page error-detail",
      p(cls := "crumbs", Router.link(Page.Errors(), "Errors"), " / ", code(id.take(8))),
      child <-- data.distinctBy {
        case Some(Right(_)) => "data"
        case other          => other.toString
      }.map {
        case None => Loaded.placeholder(320)
        case Some(Left(error)) =>
          Loaded.problem(error, title = "This error group can not be shown",
            note = s"This dashboard shows project ${Project.current}. The group may be in " +
              "another project, or it was dropped (a project keeps its 2000 newest groups).",
            back = Some(Page.Errors() -> "Back to errors"), retry = () => reloads.emit(()))
        case Some(Right(first)) =>
          val latest = Var(first)
          body(latest.signal, reloads.writer).amend(data --> {
            case Some(Right(d)) => latest.set(d)
            case _              => ()
          })
      }
    )

  private def body(d: Signal[ErrorGroupDetails], reload: Observer[Unit]): HtmlElement =
    val g = d.map(_.group)
    div(
      div(
        cls := "page-header",
        div(cls := "page-heading",
          h1(child.text <-- g.map(_.errorClass), " ",
            child <-- g.map(_.status).distinct.map(statusBadge)),
          p(cls := "lead", child.text <-- g.map(x =>
            s"${x.jobKind}" + (if x.queue.nonEmpty then s" in ${x.queue}" else "") +
              x.service.fold("")(sv => s", service $sv")))),
        div(cls := "page-actions", child <-- g.map(x => (x.id, x.status)).distinct.map(
          (gid, st) => actions(gid, st, reload)))
      ),
      div(cls := "error-facts",
        fact("Failed attempts", g.map(x => Format.thousands(x.count.toInt))),
        fact("Jobs", g.map(x => Format.thousands(x.jobs.toInt))),
        fact("First seen", g.map(_.firstSeen).combineWith(Clock.now).map((at, now) => Format.ago(at, now))),
        fact("Last seen", g.map(_.lastSeen).combineWith(Clock.now).map((at, now) => Format.ago(at, now))),
        child <-- g.map(x => (x.regressions, x.regressedAt)).distinct.map {
          case (n, Some(at)) if n > 0 =>
            div(cls := "error-fact", span(cls := "muted small", "Regressed"),
              strong(s"${Format.plural(n, "time")}, last ${Format.stamp(at)}"))
          case _ => emptyNode
        },
        child <-- g.map(x => (x.status, x.statusBy, x.statusAt)).distinct.map {
          case (st, by, Some(at)) =>
            div(cls := "error-fact", span(cls := "muted small", "Status set"),
              strong(s"$st ${Format.stamp(at)}" + by.fold("")(b => s" by $b")))
          case _ => emptyNode
        }
      ),
      sectionTag(
        cls := "card",
        div(cls := "card-title-row", h2(cls := "card-title", "Last 24 hours"),
          span(cls := "card-hint", "Failed attempts per hour, the current hour on the right.")),
        child <-- g.map(_.hourly).distinct.map(h =>
          hourly(h, small = false, s"Failed attempts per hour, last 24 hours: ${h.sum} in all"))
      ),
      sectionTag(
        cls := "card",
        div(cls := "card-title-row", h2(cls := "card-title", "Latest message"),
          span(cls := "card-hint", "Secrets in URLs are redacted.")),
        pre(cls := "error-sample", child.text <-- g.map(_.message)),
        div(cls := "muted small", "Grouped as: ", code(child.text <-- g.map(_.normalized)))
      ),
      sectionTag(
        cls := "card",
        div(cls := "card-title-row", h2(cls := "card-title", "Backtrace"),
          span(cls := "card-hint", child.text <-- d.map(_.latest.fold("")(f =>
            s"Attempt ${f.attempt} of job ${f.jobId.take(8)}, ${Format.stamp(f.at)}")))),
        child <-- d.map(_.backtrace).distinct.map(backtrace)
      ),
      sectionTag(
        cls := "card",
        div(cls := "card-title-row", h2(cls := "card-title", "Recent jobs"),
          span(cls := "count-badge muted-badge", child.text <-- d.map(_.jobs.size.toString)),
          span(cls := "card-hint", "The 20 newest jobs that failed in this group and are still kept.")),
        child <-- d.map(_.jobs.isEmpty).distinct.map(none =>
          if none then p(cls := "muted", "None of its recent jobs is kept any more.")
          else div(cls := "table-scroll", JobsTable.view(d.map(_.jobs))))
      )
    )

  private def fact(name: String, value: Signal[String]): HtmlElement =
    div(cls := "error-fact", span(cls := "muted small", name), strong(child.text <-- value))

  /** A backtrace, one line per frame; empty: say where one comes from. */
  def backtrace(lines: List[String]): HtmlElement =
    if lines.isEmpty then
      p(cls := "muted", "No backtrace. An app sends one in its failure answer (",
        code("backtrace"), "), see the webhook docs.")
    else pre(cls := "backtrace", lines.mkString("\n"))

  private def actions(id: String, status: String, reload: Observer[Unit]): HtmlElement =
    val working = Var(false)
    def act(verb: String, label: String, css: String): HtmlElement =
      button(typ := "button", cls := s"button $css", disabled <-- working.signal, label,
        onClick --> { _ =>
          working.set(true)
          ServerApi.errorAction(id, verb).foreach { reply =>
            working.set(false)
            reply match
              case Left(e) => Toast.error(e)
              case Right(g) =>
                Toast.ok(s"Error group ${g.errorClass}: ${g.status}.")
                reload.onNext(())
                changed.emit(())
          }(unsafeWindowOwner)
        })
    div(
      cls := "row-actions",
      Option.when(status != ErrorStatus.resolved)(act("resolve", "Resolve", "primary")),
      Option.when(status != ErrorStatus.ignored)(act("ignore", "Ignore", "")),
      Option.when(status != ErrorStatus.open)(act("reopen", "Reopen", "")),
      button(typ := "button", cls := "button", disabled <-- working.signal, Icons("play"),
        "Retry failed jobs", onClick --> { _ =>
          if dom.window.confirm("Run every job of this group that ended Failed again?") then
            working.set(true)
            ServerApi.retryErrorGroup(id).foreach { reply =>
              working.set(false)
              reply match
                case Left(e)  => Toast.error(e)
                case Right(r) =>
                  Toast.ok(if r.retried == 0 then r.message
                    else s"${Format.plural(r.retried, "job")} back in their queues.")
                  reload.onNext(())
                  changed.emit(())
            }(unsafeWindowOwner)
        })
    )
