// Alerts: the incidents the project's rules opened (with Acknowledge), the rules, and the
// channels the messages go to (Slack, webhook, email, Microsoft Teams), each with a Test
// button. Secrets come back masked; a masked value left as it is keeps the saved one.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zio.json.*
import zstrawberries.model.*

object AlertsApi:
  def overview: EventStream[Reply[AlertOverview]] = Http.get("/alerts")
  /** The open incidents only, for the Overview's "Needs attention". */
  def openIncidents: EventStream[Reply[List[Incident]]] = Http.get("/alerts/incidents?open=true&limit=50")
  def ack(id: String): EventStream[Reply[Incident]] =
    Http.post(s"/alerts/incidents/${enc(id)}/ack", AckRequest(Some("dashboard")).toJson)
  def saveRule(r: AlertRule): EventStream[Reply[AlertRule]] =
    if r.id.isEmpty then Http.post("/alerts/rules", r.toJson)
    else Http.put(s"/alerts/rules/${enc(r.id)}", r.toJson)
  def deleteRule(id: String): EventStream[Reply[Ack]] = Http.delete(s"/alerts/rules/${enc(id)}")
  def saveChannel(c: AlertChannel): EventStream[Reply[AlertChannel]] =
    Http.put(s"/alerts/channels/${enc(c.name)}", c.toJson)
  def deleteChannel(name: String): EventStream[Reply[Ack]] =
    Http.delete(s"/alerts/channels/${enc(name)}")
  def test(name: String): EventStream[Reply[AlertTestResult]] =
    Http.post(s"/alerts/channels/${enc(name)}/test", "{}")
  private def enc(s: String) = scala.scalajs.js.URIUtils.encodeURIComponent(s)

object AlertsPage:
  private enum Editing:
    case Nothing
    case Rule(rule: AlertRule)
    case Channel(channel: AlertChannel, isNew: Boolean)

  def view: HtmlElement =
    val again = EventBus[Unit]()
    val editing = Var(Editing.Nothing)
    val refresh = () =>
      EventStream.merge(EventStream.unit(), EventStream.periodic(5000).mapToUnit, again.events)
    val data = Refresh.load(refresh())(AlertsApi.overview)
    div(
      cls := "alerts-page",
      div(cls := "page-head", h1("Alerts"),
        div(cls := "row-actions",
          button(typ := "button", cls := "button", "New channel", onClick --> (_ =>
            editing.set(Editing.Channel(AlertChannel("", ChannelKind.Slack), isNew = true)))),
          button(typ := "button", cls := "button primary", "New rule", onClick --> (_ =>
            editing.set(Editing.Rule(AlertRule("", "", AlertKind.JobFailed))))))),
      p(cls := "lead", "Rules watch this project (failed jobs, failure rates, backlogs, stuck " +
        "jobs, paused queues, cluster nodes). One incident sends one message to its channels, " +
        "and one more when it is resolved. Acknowledge an incident to silence it."),
      child <-- Loaded.live(data)(o => body(o, editing, again.writer))
    )

  private def body(o: Signal[AlertOverview], editing: Var[Editing], reload: Observer[Unit])
      : HtmlElement =
    div(
      child <-- editing.signal.combineWith(o.map(_.channels.map(_.name)).distinct).map {
        case (Editing.Rule(r), names)       => ruleForm(r, names, editing, reload)
        case (Editing.Channel(c, n), _)     => channelForm(c, n, editing, reload)
        case (Editing.Nothing, _)           => emptyNode
      },
      incidents(o.map(_.incidents), reload),
      rules(o.map(_.rules), editing, reload),
      channels(o, editing, reload)
    )

  private def severity(s: Severity): HtmlElement =
    span(cls := s"badge severity-${s.toString.toLowerCase}", s.toString)

  private def incidents(list: Signal[List[Incident]], reload: Observer[Unit]): HtmlElement =
    val openOnly = Var(true)
    val acks = EventBus[String]()
    htmlTag("section")(
      cls := "card wide",
      div(cls := "card-head", h2("Incidents"),
        label(cls := "check", input(typ := "checkbox", checked <-- openOnly.signal,
          onClick.mapToChecked --> openOnly), span("open only"))),
      child <-- list.combineWith(openOnly.signal).map { (all, only) =>
        val shown = if only then all.filter(_.open) else all
        if shown.isEmpty then
          p(cls := "empty", if only then "No open incident. All quiet." else "No incident yet.")
        else
          table(cls := "jobs-table alerts-table",
            thead(tr(th("Severity"), th("Incident"), th("Opened"), th("Count"), th("State"),
              th(cls := "opt", "Messages"), th(""))),
            tbody(shown.map(i => tr(
              td(severity(i.severity)),
              td(strong(i.title), div(cls := "small muted", i.detail)),
              td(Format.stamp(i.openedAt)),
              td(i.count.toString),
              td(state(i)),
              td(cls := "opt small", messages(i)),
              td(div(cls := "row-actions",
                Option.when(i.open && i.ackedAt.isEmpty)(button(typ := "button",
                  cls := "button tiny", "Acknowledge", onClick --> (_ => acks.emit(i.id))))))
            ))))
      },
      acks.events.flatMapSwitch(AlertsApi.ack) --> {
        case Right(_) =>
          Toast.ok("Incident acknowledged: no more messages for it"); reload.onNext(())
        case Left(e)  => Toast.error(e)
      }
    )

  private def state(i: Incident): String =
    if i.resolvedAt.isDefined then
      s"resolved ${i.resolvedAt.fold("")(Format.stamp)}"
    else if i.ackedAt.isDefined then s"acknowledged${i.ackedBy.fold("")(b => s" by $b")}"
    else if i.announcedAt.isDefined then "open, sent"
    else "open, not sent (cooldown, quiet hours or no channel)"

  private def messages(i: Incident): String =
    val ok = i.deliveries.count(_.ok)
    val bad = i.deliveries.filterNot(_.ok)
    val waiting = i.pending.flatMap(_.channels).size
    List(Option.when(ok > 0)(s"$ok sent"),
      Option.when(bad.nonEmpty)(s"${bad.size} failed: ${bad.last.message}"),
      Option.when(waiting > 0)(s"$waiting waiting")).flatten.mkString("; ") match
      case "" => "-"
      case s  => s

  private def rules(list: Signal[List[AlertRule]], editing: Var[Editing], reload: Observer[Unit])
      : HtmlElement =
    val deletes = EventBus[String]()
    htmlTag("section")(
      cls := "card wide",
      h2("Rules"),
      child <-- list.map(rs =>
        if rs.isEmpty then
          p(cls := "empty", "No rule yet. Add one with New rule: for example \"a job in " +
            "payments failed\" to the Slack channel of the team.")
        else
          table(cls := "jobs-table alerts-table",
            thead(tr(th("Name"), th("Watches"), th("Severity"), th("Channels"), th("On"), th(""))),
            tbody(rs.map(r => tr(
              td(strong(r.name)),
              td(watches(r)),
              td(severity(r.severity)),
              td(if r.channels.isEmpty then "every channel" else r.channels.mkString(", ")),
              td(if r.enabled then "yes" else "off"),
              td(div(cls := "row-actions",
                button(typ := "button", cls := "button tiny", "Edit",
                  onClick --> (_ => editing.set(Editing.Rule(r)))),
                button(typ := "button", cls := "button tiny danger-outline", "Delete",
                  onClick --> (_ =>
                    if org.scalajs.dom.window.confirm(s"Remove the rule ${r.name}?") then
                      deletes.emit(r.id)))))
            ))))),
      deletes.events.flatMapSwitch(AlertsApi.deleteRule) --> {
        case Right(a) => Toast.ok(a.message); reload.onNext(())
        case Left(e)  => Toast.error(e)
      }
    )

  /** The rule in words: "a job failed in payments (last attempt), 30 min cooldown". */
  def watches(r: AlertRule): String =
    val where = if r.queues.isEmpty then "" else s" in ${r.queues.mkString(", ")}"
    val limit = r.seconds.map(seconds)
    val what = r.kind match
      case AlertKind.JobFailed =>
        s"a job failed$where" + (if r.lastAttemptOnly then " (after its last attempt)" else "") +
          (if r.errorCodes.isEmpty then "" else s" with ${r.errorCodes.mkString(", ")}")
      case AlertKind.FailureRate =>
        s"${r.percent}% or more failed$where in ${r.windowMinutes} min (at least ${r.minJobs} jobs)"
      case AlertKind.QueueBacklog =>
        if r.saturated then s"a queue is saturated$where"
        else s"the oldest waiting job$where waits over ${limit.getOrElse("15 min")}"
      case AlertKind.JobStuck =>
        s"a job runs over ${limit.getOrElse("30 min")}$where" +
          r.idleSeconds.fold("")(i => s" or is silent for ${seconds(i)}")
      case AlertKind.QueuePaused => s"a queue$where is paused over ${limit.getOrElse("1 h")}"
      case AlertKind.NodeNotReady => s"a cluster node is not ready for ${limit.getOrElse("1 min")}"
      case AlertKind.ProjectLeaderless =>
        s"a project has no leader for ${limit.getOrElse("1 min")}"
      case AlertKind.CircuitOpen =>
        val hosts = if r.hosts.isEmpty then "a host" else r.hosts.mkString(", ")
        s"the circuit for $hosts is open" + limit.fold("")(l => s" over $l")
      case AlertKind.SchemaDrift =>
        val who = if r.handlers.isEmpty then "a handler" else r.handlers.mkString(", ")
        s"payloads of $who break the schema in ${r.percent}% of the last ${r.lastJobs} jobs"
      case AlertKind.NewError =>
        s"an error group$where is new or failing again after it was resolved"
      case AlertKind.ErrorSpike =>
        s"an error group$where fails ${r.minFailures} times or more in ${r.windowMinutes} min"
    val quiet = r.quietHours.fold("")(q => s"; quiet ${q.from}-${q.to} ${q.timeZone}")
    s"$what; ${r.cooldownMinutes} min cooldown$quiet"

  /** 90 -> "90 s", 1800 -> "30 min", 7200 -> "2 h". */
  def seconds(n: Long): String =
    if n % 3600 == 0 && n > 0 then s"${n / 3600} h"
    else if n % 60 == 0 && n > 0 then s"${n / 60} min"
    else s"$n s"

  private def channels(o: Signal[AlertOverview], editing: Var[Editing], reload: Observer[Unit])
      : HtmlElement =
    val tests = EventBus[String]()
    val deletes = EventBus[String]()
    htmlTag("section")(
      cls := "card wide",
      h2("Channels"),
      child.maybe <-- o.map(v => Option.when(!v.emailReady)(p(cls := "small muted",
        "Email channels need ZSTRAWBERRIES_SMTP_HOST (and _SMTP_FROM) on the server."))),
      child <-- o.map(_.channels).map(cs =>
        if cs.isEmpty then p(cls := "empty", "No channel yet. Add a Slack channel, a webhook, " +
          "an email list or a Microsoft Teams channel with New channel.")
        else
          table(cls := "jobs-table alerts-table",
            thead(tr(th("Name"), th("Kind"), th("Goes to"), th("From severity"), th("On"), th(""))),
            tbody(cs.map(c => tr(
              td(strong(c.name)),
              td(c.kind.toString),
              td(code(target(c))),
              td(severity(c.minSeverity)),
              td(if c.enabled then "yes" else "off"),
              td(div(cls := "row-actions",
                button(typ := "button", cls := "button tiny", "Send test",
                  onClick --> (_ => tests.emit(c.name))),
                button(typ := "button", cls := "button tiny", "Edit",
                  onClick --> (_ => editing.set(Editing.Channel(c, isNew = false)))),
                button(typ := "button", cls := "button tiny danger-outline", "Delete",
                  onClick --> (_ =>
                    if org.scalajs.dom.window.confirm(s"Remove the channel ${c.name}?") then
                      deletes.emit(c.name)))))
            ))))),
      tests.events.flatMapSwitch(AlertsApi.test) --> {
        case Right(r) if r.ok => Toast.ok(r.message)
        case Right(r)         => Toast.error(r.message)
        case Left(e)          => Toast.error(e)
      },
      deletes.events.flatMapSwitch(AlertsApi.deleteChannel) --> {
        case Right(a) => Toast.ok(a.message); reload.onNext(())
        case Left(e)  => Toast.error(e)
      }
    )

  private def target(c: AlertChannel): String = c.kind match
    case ChannelKind.Email => c.to.mkString(", ")
    case ChannelKind.Slack if c.url.isEmpty => s"${c.channel.getOrElse("")} (bot token)"
    case _ => c.url.getOrElse("")

  // --- the rule editor ---

  private def csv(s: String): List[String] = s.split(",").map(_.trim).filter(_.nonEmpty).toList

  private def ruleForm(r: AlertRule, channelNames: List[String], editing: Var[Editing],
      reload: Observer[Unit]): HtmlElement =
    val name = Var(r.name)
    val kind = Var(r.kind.toString)
    val sev = Var(r.severity.toString)
    val on = Var(r.enabled)
    val queues = Var(r.queues.mkString(", "))
    val handlers = Var(r.handlers.mkString(", "))
    val codes = Var(r.errorCodes.mkString(", "))
    val hosts = Var(r.hosts.mkString(", "))
    val lastOnly = Var(r.lastAttemptOnly)
    val percent = Var(r.percent.toString)
    val window = Var(r.windowMinutes.toString)
    val minJobs = Var(r.minJobs.toString)
    val lastJobs = Var(r.lastJobs.toString)
    val minFailures = Var(r.minFailures.toString)
    val seconds = Var(r.seconds.fold("")(_.toString))
    val saturated = Var(r.saturated)
    val idle = Var(r.idleSeconds.fold("")(_.toString))
    val cooldown = Var(r.cooldownMinutes.toString)
    val resolve = Var(r.resolveAfterMinutes.toString)
    val remind = Var(r.remindEveryMinutes.fold("")(_.toString))
    val chans = Var(r.channels.mkString(", "))
    val qFrom = Var(r.quietHours.fold("")(_.from))
    val qTo = Var(r.quietHours.fold("")(_.to))
    val qZone = Var(r.quietHours.fold("UTC")(_.timeZone))
    val saves = EventBus[AlertRule]()
    def int(v: Var[String], d: Int) = v.now().trim.toIntOption.getOrElse(d)
    def long(v: Var[String]) = v.now().trim.toLongOption
    def built = r.copy(
      name = name.now().trim, kind = AlertKind.valueOf(kind.now()),
      severity = Severity.valueOf(sev.now()), enabled = on.now(),
      queues = csv(queues.now()), handlers = csv(handlers.now()), errorCodes = csv(codes.now()),
      hosts = csv(hosts.now()),
      lastAttemptOnly = lastOnly.now(), percent = int(percent, 20),
      windowMinutes = int(window, 15), minJobs = int(minJobs, 10), lastJobs = int(lastJobs, 200),
      minFailures = int(minFailures, 10),
      seconds = long(seconds),
      saturated = saturated.now(), idleSeconds = long(idle), cooldownMinutes = int(cooldown, 30),
      resolveAfterMinutes = int(resolve, 5), remindEveryMinutes = remind.now().trim.toIntOption,
      channels = csv(chans.now()),
      quietHours = Option.when(qFrom.now().trim.nonEmpty || qTo.now().trim.nonEmpty)(
        QuietHours(qFrom.now().trim, qTo.now().trim, qZone.now().trim)))
    val k = kind.signal.map(AlertKind.valueOf)
    def when(p: AlertKind => Boolean)(content: HtmlElement*) =
      div(display <-- k.map(x => if p(x) then "contents" else "none"), content)
    val durationKinds = Set(AlertKind.QueueBacklog, AlertKind.JobStuck, AlertKind.QueuePaused,
      AlertKind.NodeNotReady, AlertKind.ProjectLeaderless, AlertKind.CircuitOpen)
    htmlTag("section")(
      cls := "card wide alert-form",
      h2(if r.id.isEmpty then "New rule" else s"Rule ${r.name}"),
      div(cls := "alert-grid",
        Field("Name", "Shown in every message", Field.textBox(name, "Payment failures")),
        Field("Watches", "What opens an incident",
          Field.choice(kind, Val(AlertKind.values.toList.map(_.toString)), "choose")),
        Field("Severity", "Channels can take only Warning and up, or Critical",
          Field.choice(sev, Val(Severity.values.toList.map(_.toString)), "choose")),
        when(_ == AlertKind.CircuitOpen)(
          Field("Hosts", "Comma separated; empty: every host",
            Field.textBox(hosts, "api.stripe.com"))),
        when(k => !Set(AlertKind.NodeNotReady, AlertKind.ProjectLeaderless,
            AlertKind.CircuitOpen, AlertKind.SchemaDrift)(k))(
          Field("Queues", "Comma separated; empty: every queue",
            Field.textBox(queues, "payments"))),
        when(k => k == AlertKind.JobFailed || k == AlertKind.JobStuck ||
            k == AlertKind.SchemaDrift || k == AlertKind.NewError || k == AlertKind.ErrorSpike)(
          Field("Handlers", "Comma separated; empty: every handler",
            Field.textBox(handlers, "charge_card"))),
        when(_ == AlertKind.JobFailed)(
          Field("Error codes", "Comma separated; empty: every error",
            Field.textBox(codes, "card_declined, timeout")),
          check(lastOnly, "Only when the job gave up (after its last attempt)")),
        when(k => k == AlertKind.NewError || k == AlertKind.ErrorSpike)(
          Field("Error classes", "Comma separated; empty: every error class",
            Field.textBox(codes, "ActiveRecord::RecordNotFound"))),
        when(_ == AlertKind.ErrorSpike)(
          Field("Failures", "Fires when one error group fails this often in the window",
            Field.number(minFailures, "10")),
          Field("Window (minutes)", "The failures counted", Field.number(window, "15"))),
        when(_ == AlertKind.FailureRate)(
          Field("Percent", "Fires at this share of failed jobs", Field.number(percent, "20")),
          Field("Window (minutes)", "Jobs that ended in this time", Field.number(window, "15")),
          Field("At least (jobs)", "Fewer ended jobs never fire", Field.number(minJobs, "10"))),
        when(_ == AlertKind.SchemaDrift)(
          Field("Percent", "Fires when a field breaks the schema in this share of the jobs",
            Field.number(percent, "20")),
          Field("Of the last (jobs)", "The share is of this many newest jobs of the handler",
            Field.number(lastJobs, "200")),
          Field("At least (jobs)", "Fewer checked jobs never fire", Field.number(minJobs, "10"))),
        when(durationKinds)(
          Field("Limit (seconds)", "Oldest wait, run time, pause or outage; empty: default",
            Field.number(seconds, "900"))),
        when(_ == AlertKind.QueueBacklog)(
          check(saturated, "Also when the scaling hint says the queue is saturated")),
        when(_ == AlertKind.JobStuck)(
          Field("Silent for (seconds)", "Also when a job writes no timeline line this long",
            Field.number(idle, "300"))),
        Field("Cooldown (minutes)", "No new message for the same group in this time",
          Field.number(cooldown, "30")),
        Field("Resolve after (minutes)", "Resolved when it stops firing this long",
          Field.number(resolve, "5")),
        Field("Remind every (minutes)", "Empty: no reminders while it stays open",
          Field.number(remind, "")),
        Field("Channels", s"Comma separated; empty: every channel. " +
          s"There are: ${if channelNames.isEmpty then "none yet" else channelNames.mkString(", ")}",
          Field.textBox(chans, "ops-slack")),
        Field("Quiet from", "HH:MM; messages wait until the quiet hours end",
          Field.textBox(qFrom, "22:00")),
        Field("Quiet until", "HH:MM", Field.textBox(qTo, "07:00")),
        Field("Time zone", "Of the quiet hours", Field.textBox(qZone, "Europe/Berlin"))
      ),
      check(on, "On"),
      div(cls := "actions",
        button(typ := "button", cls := "button primary", "Save rule",
          onClick --> (_ => saves.emit(built))),
        button(typ := "button", cls := "button", "Cancel",
          onClick --> (_ => editing.set(Editing.Nothing)))),
      saves.events.flatMapSwitch(AlertsApi.saveRule) --> {
        case Right(saved) =>
          Toast.ok(s"Rule ${saved.name} saved"); editing.set(Editing.Nothing); reload.onNext(())
        case Left(e) => Toast.error(e)
      }
    )

  private def check(v: Var[Boolean], text: String): HtmlElement =
    label(cls := "check", input(typ := "checkbox", checked <-- v.signal,
      onClick.mapToChecked --> v), " ", text)

  // --- the channel editor ---

  private def channelForm(c: AlertChannel, isNew: Boolean, editing: Var[Editing],
      reload: Observer[Unit]): HtmlElement =
    val name = Var(c.name)
    val kind = Var(c.kind.toString)
    val on = Var(c.enabled)
    val url = Var(c.url.getOrElse(""))
    val token = Var(c.token.getOrElse(""))
    val channel = Var(c.channel.getOrElse(""))
    val secret = Var(c.secret.getOrElse(""))
    val to = Var(c.to.mkString(", "))
    val minSev = Var(c.minSeverity.toString)
    val saves = EventBus[AlertChannel]()
    // On a saved channel "" removes a value; a masked one keeps it (the server merges).
    def opt(v: Var[String]) = Some(v.now().trim).filter(t => t.nonEmpty || !isNew)
    def built = AlertChannel(name.now().trim, ChannelKind.valueOf(kind.now()), on.now(),
      opt(url), opt(token), opt(channel), opt(secret), csv(to.now()),
      Severity.valueOf(minSev.now()))
    val k = kind.signal.map(ChannelKind.valueOf)
    def when(p: ChannelKind => Boolean)(content: HtmlElement*) =
      div(display <-- k.map(x => if p(x) then "contents" else "none"), content)
    val kept = "A masked value (****) keeps the saved one; empty removes it"
    htmlTag("section")(
      cls := "card wide alert-form",
      h2(if isNew then "New channel" else s"Channel ${c.name}"),
      div(cls := "alert-grid",
        Field("Name", "Lower case, digits, - and _; rules refer to it",
          if isNew then Field.textBox(name, "ops-slack")
          else input(typ := "text", disabled := true, value := c.name)),
        Field("Kind", "Where the messages go",
          Field.choice(kind, Val(ChannelKind.values.toList.map(_.toString)), "choose")),
        Field("From severity", "Only incidents of this severity and up",
          Field.choice(minSev, Val(Severity.values.toList.map(_.toString)), "choose")),
        when(_ != ChannelKind.Email)(
          Field("Webhook URL", s"Slack incoming webhook, your endpoint, or the Teams " +
            s"workflow URL. $kept", Field.textBox(url, "https://hooks.slack.com/services/..."))),
        when(_ == ChannelKind.Slack)(
          Field("Bot token", s"Instead of a webhook: xoxb-... with chat:write. $kept",
            Field.textBox(token, "xoxb-...")),
          Field("Slack channel", "Channel id for the bot token (C0123...)",
            Field.textBox(channel, "C0123ABCD"))),
        when(_ == ChannelKind.Webhook)(
          Field("Signing secret", s"Requests carry X-ZS-Signature (HMAC-SHA256). $kept",
            Field.textBox(secret, "a long random string"))),
        when(_ == ChannelKind.Email)(
          Field("To", "Comma separated addresses", Field.textBox(to, "oncall@example.com")))
      ),
      check(on, "On"),
      div(cls := "actions",
        button(typ := "button", cls := "button primary", "Save channel",
          onClick --> (_ => saves.emit(built))),
        button(typ := "button", cls := "button", "Cancel",
          onClick --> (_ => editing.set(Editing.Nothing)))),
      saves.events.flatMapSwitch(AlertsApi.saveChannel) --> {
        case Right(saved) =>
          Toast.ok(s"Channel ${saved.name} saved; try it with Send test")
          editing.set(Editing.Nothing); reload.onNext(())
        case Left(e) => Toast.error(e)
      }
    )
