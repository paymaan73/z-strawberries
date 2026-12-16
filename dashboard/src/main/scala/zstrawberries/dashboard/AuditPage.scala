// Audit: every change made through the API, the dashboard, the CLI and the MCP server, newest
// first: who (and with which role), what, on which target and project, the result, from which
// address and with which request id. Filters, older pages, an export as JSON lines, and the
// state of the tamper-evident hash chain.
package zstrawberries.dashboard

import com.raquo.laminar.api.L
import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object AuditPage:
  def view: HtmlElement =
    val actor   = Var("")
    val action  = Var("")
    val project = Var("")
    val result  = Var("")
    val text    = Var("")
    val before  = Var(Option.empty[Long]) // the next page: older than this sequence number
    val filters = actor.signal.combineWith(action.signal, project.signal, result.signal,
      text.signal.changes.debounce(300).toSignal(""), before.signal)
      .map((a, c, p, r, t, b) => List("actor" -> a, "action" -> c, "project" -> p, "result" -> r,
        "q" -> t, "before" -> b.fold("")(_.toString)))
    val again   = EventBus[Unit]()
    def ticks   = EventStream.merge(EventStream.unit(), again.events)
    val page    = Refresh.keep(filters, () => ticks)(f =>
      SecurityApi.audit(SecurityApi.query(f)))
    val verify  = Refresh.load(ticks)(SecurityApi.verify)
    val exportUrl =
      filters.map(f => "/audit/export" + SecurityApi.query(f.filterNot(_._1 == "before")))
    div(
      cls := "audit-page",
      div(cls := "title-row",
        h1("Audit"),
        div(cls := "row-actions",
          button(typ := "button", cls := "button", "Reload", onClick.mapToUnit --> again.writer),
          a(cls := "button", href <-- exportUrl, download := "audit.jsonl", "Export JSON lines"))),
      p(cls := "lead", "Every change, by whom and with which role, on what, with the result, the " +
        "address it came from and its request id. Each record carries the hash of the one " +
        "before, " +
        "so a changed or removed record shows."),
      child <-- verify.map {
        case Some(Right(v)) => chain(v)
        case Some(Left(e))  => div(cls := "notice warn", e)
        case None           => emptyNode
      },
      div(
        cls := "filters",
        Field("Actor", "key name, email", Field.search(actor, "ana@example.com")),
        Field("Action", "jobs. for every job action", Field.search(action, "keys.create")),
        Field("Project", "", Field.search(project, "shop")),
        Field("Result", "", Field.choice(result, Val(List("ok", "denied", "error")), "any")),
        Field("Text", "target, path, request id", Field.search(text, "job id")),
        actor.signal.changes.mergeWith(action.signal.changes, project.signal.changes,
          result.signal.changes, text.signal.changes).mapTo(None) --> before.writer
      ),
      child <-- Loaded.view(page)(p => records(p, before))
    )

  private def chain(v: AuditVerification): HtmlElement =
    if v.ok then
      div(cls := "notice chain-ok", role := "status",
        strong("Hash chain intact. "),
        s"${v.checked} record(s) checked (${v.firstSeq} to ${v.lastSeq}). Head: ",
        code(cls := "hash", v.head.take(16) + "..."),
        span(cls := "muted small", " Keep the head hash elsewhere to detect a rewrite later."))
    else
      div(cls := "notice warn", role := "alert",
        strong("Hash chain broken. "), v.problem.getOrElse("A record was changed or removed."))

  private def records(page: AuditPage, before: Var[Option[Long]]): HtmlElement =
    val p = page
    div(
      L.p(cls := "count muted", s"${p.records.size} of ${p.total} matching; ${p.kept} kept"),
      if p.records.isEmpty then div(cls := "empty", "No audit record matches.")
      else
        table(
          cls := "audit-table",
          thead(tr(th("Time"), th("Actor"), th("Action"), th("Target"), th("Project"),
            th("Result"), th(cls := "opt", "Address"), th(cls := "opt", "Request"))),
          tbody(p.records.map(r =>
            tr(
              td(cls := "small", title := s"#${r.seq}", Format.stamp(r.at)),
              td(div(strong(r.actor)), div(cls := "muted small",
                r.actorKind + (if r.role.nonEmpty then s", ${r.role}" else ""))),
              td(code(r.action), div(cls := "muted small", s"${r.method} ${r.path}")),
              td(div(cls := "clip", title := r.target, if r.target.isEmpty then "-" else r.target),
                Option.when(r.detail.nonEmpty)(
                  div(cls := "muted small clip", title := r.detail, r.detail))),
              td(if r.project.isEmpty then "-" else r.project),
              td(span(cls := s"badge ${badge(r.result)}", s"${r.result} ${r.status}")),
              td(cls := "opt small", r.ip),
              td(cls := "opt small", code(title := r.requestId, r.requestId.take(8)))
            )))
        ),
      Option.when(p.records.size < p.total)(
        button(typ := "button", cls := "button", "Older records",
          onClick --> (_ => before.set(p.records.lastOption.map(_.seq)))))
    )

  private def badge(result: String): String = result match
    case "ok"     => "status-succeeded"
    case "denied" => "status-failed"
    case _        => "status-interrupted"
