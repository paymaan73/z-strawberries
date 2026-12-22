// The Replay section of an ended job's page (docs/replay.md): replay the job in a sandbox,
// with its payload as it is or edited (and another handler if wanted), see every call side
// by side with the recorded one, the result against the original run and the replay's
// timeline, and promote a replay that worked to a real run.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.*

object ReplayView:
  def view(job: Job, reload: Observer[Unit]): HtmlElement =
    val payload = Var(job.payload.toJsonPretty)
    val handler = Var("")
    val fresh   = Var(false)
    val live    = Var(false)
    val busy    = Var(false)
    val runs    = EventBus[Unit]()
    val shown   = Var(Option.empty[Rehearsal])
    val listed  = EventBus[Unit]()
    val kept    = Refresh.load(EventStream.merge(EventStream.unit(), listed.events))(
      ServerApi.replays(job.id)).map(_.flatMap(_.toOption).getOrElse(Nil))

    def request: Either[String, RehearsalRequest] =
      RehearsalRequest.payloadFrom(payload.now()).map { p =>
        RehearsalRequest(Option.when(p != job.payload)(p),
          Option(handler.now()).filter(h => h.nonEmpty && h != job.handler),
          live.now(), fresh.now())
      }

    sectionTag(
      cls := "replay",
      h2("Replay"),
      p(cls := "muted small",
        "Runs the job once more in a sandbox: its HTTP calls and SQL queries are answered " +
          "from what it recorded when it ran, so nothing reaches your services or database " +
          "and the job stays as it is. Edit the payload to try a fix first."),
      form(
        cls := "card form",
        onSubmit.preventDefault.mapToUnit --> runs,
        Field("Payload", "a JSON object; the job's own payload unless you change it",
          Field.textBlock(payload, (job.payload.size + 2).min(12))),
        Field("Handler", "another handler (a new version) runs on the payload; empty: the job's",
          Field.choice(handler, ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil),
            job.handler)),
        label(cls := "check", input(typ := "checkbox", controlled(checked <-- fresh,
          onClick.mapToChecked --> fresh)),
          " Ignore saved steps (run every step, as on its first attempt)"),
        label(cls := "check", input(typ := "checkbox", controlled(checked <-- live,
          onClick.mapToChecked --> live)),
          " Allow live calls: a call no recording answers really runs (no undo)"),
        button(typ := "submit", cls := "button primary", disabled <-- busy,
          child.text <-- busy.signal.map(if _ then "Replaying..." else "Replay in sandbox"))
      ),
      runs.events.filter(_ => !live.now() || dom.window.confirm(
        "Calls that match no recording will really run, without undo. Replay anyway?"))
        .flatMapSwitch { _ =>
          request match
            case Left(problem) => EventStream.fromValue(Left(s"Payload: $problem"))
            case Right(req) =>
              busy.set(true)
              ServerApi.replay(job.id, req)
        } --> { reply =>
          busy.set(false)
          reply match
            case Left(error) => Toast.error(error)
            case Right(r)    => shown.set(Some(r)); listed.emit(())
        },
      child <-- kept.map(list => if list.isEmpty then emptyNode else recent(job.id, list, shown)),
      child <-- shown.signal.map(_.fold(emptyNode)(r => result(r, shown, reload)))
    )

  // The replays kept on the server (an hour), newest first.
  private def recent(jobId: String, list: List[RehearsalSummary],
      shown: Var[Option[Rehearsal]]): HtmlElement =
    val picks = EventBus[String]()
    div(
      cls := "replay-list",
      table(
        thead(tr(th("Replay"), th("Started"), th("Result"), th("Calls"), th("Blocked"),
          th("Edited"), th("By"))),
        tbody(list.map(r => tr(
          td(button(cls := "button link", typ := "button", onClick.mapTo(r.id) --> picks,
            code(Format.shortId(r.id)))),
          td(Format.clockMillis(r.startedAt)), td(outcome(r.status)), td(r.steps.toString),
          td(r.blocked.toString), td(if r.edited then "yes" else "no"), td(r.by))))
      ),
      picks.events.flatMapSwitch(id => ServerApi.replayOf(jobId, id)) --> {
        case Left(error) => Toast.error(error)
        case Right(r)    => shown.set(Some(r))
      }
    )

  private def outcome(s: RehearsalStatus): HtmlElement = s match
    case RehearsalStatus.Succeeded => Badge.named("Succeeded")
    case RehearsalStatus.Failed    => Badge.named("Failed")
    case RehearsalStatus.TimedOut  => Badge.named("Failed").amend(title := "timed out")

  private def result(r: Rehearsal, shown: Var[Option[Rehearsal]], reload: Observer[Unit])
      : HtmlElement =
    val o = r.original
    def error(code: Option[String], text: Option[String]) =
      text.fold("-")(e => code.fold(e)(c => s"$c: $e"))
    div(
      cls := "card replay-result",
      h3(s"Replay ${Format.shortId(r.id)}", " ", outcome(r.status)),
      p(cls := "muted small",
        s"${r.handler}" + (if r.handlerChanged then " (another handler)" else "") +
          (if r.editedKeys.isEmpty then ", the job's own payload"
           else s", payload edited: ${r.editedKeys.mkString(", ")}") +
          (if r.allowLive then ", live calls allowed" else "") +
          (if r.fresh then ", saved steps ignored" else "") +
          s"; by ${r.by} at ${Format.stamp(r.startedAt)}"),
      table(
        cls := "replay-compare",
        thead(tr(th(""), th("Original run"), th("Replay"))),
        tbody(
          tr(th("Result"), td(Badge.status(o.status)), td(outcome(r.status))),
          tr(th("Error"), td(error(o.errorCode, o.error)), td(error(r.errorCode, r.error))),
          tr(th("Took"), td(o.runtimeMs.fold("-")(Format.duration)),
            td(Format.duration(r.durationMs))),
          tr(th("Calls"), td(o.lastAttempt.fold("none recorded")(a =>
            s"${o.calls} in attempt $a")), td(r.steps.size.toString))
        )
      ),
      h3("Calls, step by step"),
      if r.steps.isEmpty && r.missing.isEmpty then p(cls := "muted", "No calls.")
      else steps(r),
      promote(r, shown, reload),
      h3("Timeline of the replay"),
      TimelineView.view(r.timeline)
    )

  // Each call of the replay next to the recorded call that answered it (or that it most
  // likely stands for), then the recorded calls the replay did not make.
  private def steps(r: Rehearsal): HtmlElement =
    table(
      cls := "replay-steps",
      thead(tr(th("#"), th("Call"), th("Recorded request"), th("Replayed request"),
        th("Answered by"), th("Result"), th("Took"))),
      tbody(
        r.steps.map { s =>
          val other   = s.recorded.orElse(s.nearest)
          val changed = other.exists(_.body != s.body)
          tr(
            cls := s"outcome-${s.outcome.toString.toLowerCase}",
            td(s.n.toString),
            td(cls := "wrap", span(cls := s"kind-tag kind-${s.kind}", s.kind), " ",
              s"${s.method} ${s.target}"),
            td(cls := "wrap", other.fold(span(cls := "muted", "-"))(c =>
              span(code(c.body), span(cls := "muted small", s" #${c.n}")))),
            td(cls := (if changed then "wrap diff-changed" else "wrap"),
              if s.recorded.isDefined && !changed then span(cls := "muted", "same")
              else code(s.body)),
            td(answered(s)),
            td(Badge.result(s.ok), s.error.map(e => div(cls := "error-text", e))),
            td(cls := "nowrap", Format.duration(s.durationMs),
              s.recorded.map(c =>
                span(cls := "muted small", s" (was ${Format.duration(c.durationMs)})")))
          )
        } ++ r.missing.map { c =>
          tr(
            cls := "outcome-missing",
            td(""),
            td(cls := "wrap", span(cls := s"kind-tag kind-${c.kind}", c.kind), " ",
              s"${c.method} ${c.target}"),
            td(cls := "wrap", code(c.body), span(cls := "muted small", s" #${c.n}")),
            td(span(cls := "muted", "not made")),
            td(span(cls := "badge undo-notneeded", "not made")),
            td(Badge.result(c.ok)),
            td(cls := "nowrap", Format.duration(c.durationMs))
          )
        }
      )
    )

  private def answered(s: RehearsalStep): HtmlElement =
    val (text, css, tip) = s.outcome match
      case CallMatch.InOrder        => ("recorded", "status-succeeded", "the next recorded call")
      case CallMatch.OutOfOrder     => ("recorded, out of order", "status-scheduled",
        "a recorded call of the last attempt, not the next one")
      case CallMatch.EarlierAttempt => ("earlier attempt", "status-scheduled",
        "a recorded call of an earlier attempt")
      case CallMatch.Blocked        => ("blocked", "status-failed",
        s.note.getOrElse("no recorded call matches it, so it failed with replay_blocked"))
      case CallMatch.Live           => ("live", "status-running", "it really ran")
    span(cls := s"badge $css", title := tip, text)

  // A replay that worked with an edited payload (or another handler) can be run for real.
  private def promote(r: Rehearsal, shown: Var[Option[Rehearsal]], reload: Observer[Unit])
      : Modifier[HtmlElement] =
    if r.status != RehearsalStatus.Succeeded || !r.edited then emptyNode
    else if r.promotedAt.isDefined then
      p(cls := "muted", "This replay was promoted: the job ran again.")
    else
      val clicks = EventBus[Unit]()
      div(
        cls := "actions",
        button(cls := "button primary", "Run it for real with this payload",
          onClick.mapToUnit --> clicks),
        clicks.events.filter(_ => dom.window.confirm(
          "Run the job again for real with the payload of this replay? Its calls really run."))
          .flatMapSwitch(_ => ServerApi.promoteReplay(r.jobId, r.id)) --> {
          case Left(error) => Toast.error(error)
          case Right(_) =>
            Toast.ok(s"Job ${Format.shortId(r.jobId)} runs again with the replay's payload.")
            shown.update(_.map(_.copy(promotedAt = Some(System.currentTimeMillis()))))
            reload.onNext(())
        }
      )
