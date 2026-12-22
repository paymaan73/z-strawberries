// Circuits: one circuit breaker per host the project's jobs call (docs/circuit-breaker.md),
// with its state, the calls and failures of its window and the jobs it holds; buttons to
// force it open or closed, or to reset it; and the project's default settings.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object CircuitsPage:
  def view: HtmlElement =
    val again = EventBus[Unit]()
    val editing = Var(false)
    val refresh =
      EventStream.merge(EventStream.unit(), EventStream.periodic(3000).mapToUnit, again.events)
    val data = Refresh.load(refresh)(ServerApi.circuits)
    div(
      cls := "circuits-page",
      div(cls := "page-head", h1("Circuits"),
        div(cls := "row-actions",
          button(typ := "button", cls := "button", "Default settings",
            onClick --> (_ => editing.update(!_))))),
      p(cls := "lead", "When a host the jobs call keeps failing, its circuit opens and the " +
        "jobs that call it are held (not failed, no attempt counted). After a cool-down a trial " +
        "job goes through; when it works, the circuit closes and the held jobs go on."),
      child <-- Loaded.live(data) { o =>
        div(
          child <-- editing.signal.combineWith(o.map(_.defaults).distinct).map {
            case (true, d) => settingsForm(d, editing, again.writer)
            case _         => emptyNode
          },
          child <-- o.map(_.circuits).distinct.map(list => circuitsTable(list, again.writer)),
          p(cls := "muted small", text <-- o.map(x => s"Defaults: ${describe(x.defaults)}"))
        )
      }
    )

  private def circuitsTable(list: List[CircuitInfo], reload: Observer[Unit]): HtmlElement =
    if list.isEmpty then
      p(cls := "empty", "No circuits yet. A host gets one when a job calls it with ",
        code("ctx.http(\"POST https://host/...\")"), ", a webhook job runs, or a queue lists ",
        "it in ",
        code("hosts"), ".")
    else
      htmlTag("table")(
        cls := "jobs-table circuits-table",
        thead(tr(th("Host"), th("State"), th(cls := "opt", "Since"), th("Calls"), th("Failed"),
          th("Held"), th(cls := "opt", "Trips"), th(cls := "opt", "Last error"), th(""))),
        tbody(list.map(c => row(c, reload)))
      )

  private def row(c: CircuitInfo, reload: Observer[Unit]): HtmlElement =
    tr(
      td(div(cls := "clip", title := c.host, c.host)),
      td(cls := "status-cell", badge(c)),
      td(cls := "opt muted", title := Format.dateTime(c.since),
        text <-- Clock.now.map(Format.ago(c.since, _))),
      td(c.calls.toString),
      td(c.failures.toString),
      td(c.held.toString),
      td(cls := "opt", c.trips.toString),
      td(cls := "opt", div(cls := "clip muted", title := c.lastError.getOrElse(""),
        c.lastError.getOrElse(""))),
      td(cls := "row-actions",
        action(c.host, "open", "Open",
          "Hold every job that calls this host until it is closed or reset?", reload),
        action(c.host, "close", "Close", "", reload),
        action(c.host, "reset", "Reset", "", reload))
    )

  private def badge(c: CircuitInfo): HtmlElement =
    val (css, text) = c.state match
      case CircuitState.Closed   => ("status-succeeded", "closed")
      case CircuitState.Open     => ("status-failed", "open")
      case CircuitState.HalfOpen => ("status-scheduled", "half-open")
    val tip = c.forced.fold(c.retryAt.fold("")(at => s"trial jobs from ${Format.dateTime(at)}"))(
      f => s"forced ${f.toString.toLowerCase} by hand; Reset makes it automatic again")
    span(cls := s"badge $css", title := tip, text + c.forced.fold("")(_ => " (forced)"))

  private def action(host: String, verb: String, label: String, ask: String,
      reload: Observer[Unit]): HtmlElement =
    button(typ := "button", cls := "button small", label, onClick --> { _ =>
      if ask.isEmpty || dom.window.confirm(ask) then
        ServerApi.circuitAction(host, verb).foreach {
          case Left(e)  => Toast.error(e)
          case Right(c) =>
            Toast.ok(s"Circuit for ${c.host}: ${c.state.toString.toLowerCase}.")
            reload.onNext(())
        }(unsafeWindowOwner)
    })

  def describe(s: CircuitSettings): String =
    if !s.enabled then "off (opens only by hand)"
    else
      val rate = Option.when(s.failureRatePercent > 0)(
        s"${s.failureRatePercent.toInt}% of at least ${s.minCalls} calls in ${s.windowSeconds} s")
      val row = Option.when(s.consecutiveFailures > 0)(
        s"${s.consecutiveFailures} failures in a row")
      s"opens at ${(rate.toList ++ row).mkString(" or ")}; stays open ${s.openSeconds} s, " +
        s"doubled up to ${s.maxOpenSeconds} s; ${s.trialCalls} trial call(s) close it; " +
        s"counts ${s.failOn.mkString(", ")}"

  private def settingsForm(d: CircuitSettings, editing: Var[Boolean], reload: Observer[Unit])
      : HtmlElement =
    val on = Var(d.enabled)
    val rate = Var(d.failureRatePercent.toInt.toString)
    val minCalls = Var(d.minCalls.toString)
    val window = Var(d.windowSeconds.toString)
    val row = Var(d.consecutiveFailures.toString)
    val open = Var(d.openSeconds.toString)
    val most = Var(d.maxOpenSeconds.toString)
    val trials = Var(d.trialCalls.toString)
    def int(v: Var[String], x: Int) = v.now().trim.toIntOption.getOrElse(x)
    def long(v: Var[String], x: Long) = v.now().trim.toLongOption.getOrElse(x)
    def built = d.copy(enabled = on.now(), failureRatePercent = int(rate, 50).toDouble,
      minCalls = int(minCalls, 10), windowSeconds = long(window, 60),
      consecutiveFailures = int(row, 5), openSeconds = long(open, 30),
      maxOpenSeconds = long(most, 600), trialCalls = int(trials, 1))
    htmlTag("section")(
      cls := "card wide",
      h2("Default settings"),
      p(cls := "muted small", "For every host without settings of its own (those are set with ",
        code("PUT /circuits/HOST/settings"), " or ", code("z-strawberries circuit settings"), ")."),
      div(cls := "alert-grid",
        Field("Failure rate (%)", "Opens at this share of failed calls; 0: off",
          Field.number(rate, "50")),
        Field("At least (calls)", "Fewer calls in the window never open it",
          Field.number(minCalls, "10")),
        Field("Window (seconds)", "The calls counted", Field.number(window, "60")),
        Field("In a row", "Opens after this many failures in a row; 0: off",
          Field.number(row, "5")),
        Field("Open (seconds)", "How long it stays open the first time", Field.number(open, "30")),
        Field("At most (seconds)", "Doubled on every open in a row, up to this",
          Field.number(most, "600")),
        Field("Trial calls", "Successes in half-open that close it", Field.number(trials, "1"))
      ),
      label(cls := "check", input(typ := "checkbox", checked <-- on.signal,
        onClick.mapToChecked --> on), " On (off: a circuit opens only by hand)"),
      div(cls := "actions",
        button(typ := "button", cls := "button primary", "Save", onClick --> { _ =>
          ServerApi.saveCircuitDefaults(built).foreach {
            case Left(e) => Toast.error(e)
            case Right(_) =>
              Toast.ok("Circuit settings saved.")
              editing.set(false)
              reload.onNext(())
          }(unsafeWindowOwner)
        }),
        button(typ := "button", cls := "button", "Cancel", onClick --> (_ => editing.set(false))))
    )
