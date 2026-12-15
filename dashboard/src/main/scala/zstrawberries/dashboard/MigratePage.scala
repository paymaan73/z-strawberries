// Copy jobs in from another job system that keeps its jobs in Redis. A layout says where that
// system keeps them (GET /migrate/layouts has Sidekiq, Bull/BullMQ and Resque; any other is
// written in the editor). Read the jobs (POST /migrate/scan), map queues and handlers to this
// project's, watch a dry run say how many jobs will be copied, and copy them (POST /migrate).
// The old system is only read.
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.*

object MigratePage:
  private val skip     = ""   // the value of the "skip" entry of a drop-down list
  private val custom   = "+"  // the card "Another job system"
  private val storeKey = "zs-migrate-layout"
  private val kinds    = List("list", "zset", "set", "hash", "string")

  private val emptyLayout = RedisLayout("my-system", "", List(JobSource("", "list", SourceState.Waiting)),
    JobFields(handler = Nil, payload = Nil))

  /** "sidekiq" -> "Sidekiq"; the card and the text use this name. */
  private def systemName(name: String): String = name match
    case "sidekiq" => "Sidekiq"
    case "bull"    => "Bull / BullMQ"
    case "resque"  => "Resque"
    case other     => other

  def view: HtmlElement =
    val chosen   = Var(Option.empty[String]) // a layout's name, or `custom`
    val editor   = LayoutEditor()
    val url      = Var("")
    val scans    = EventBus[MigrationConnect]()
    val scanning = Var(false)
    // What is wrong, and where: "url", "layout" (the editor) or "file" (a layout file).
    val error    = Var(Option.empty[(String, String)])
    val scanned  = Var(Option.empty[(MigrationConnect, MigrationScan)])
    val layouts  = ServerApi.migrationLayouts.map(Some(_)).startWith(None)

    def choose(name: String, layout: RedisLayout, open: Boolean): Unit =
      chosen.set(Some(name)); editor.load(layout); editor.open.set(open); scanned.set(None); error.set(None)

    def chooseCustom(): Unit =
      val saved = Option(dom.window.localStorage.getItem(storeKey)).flatMap(_.fromJson[RedisLayout].toOption)
      choose(custom, saved.getOrElse(emptyLayout), open = true)

    def errorFor(part: String): Modifier[HtmlElement] =
      child.maybe <-- error.signal.map(_.collect { case (p, text) if p == part =>
        span(cls := "message error field-error", idAttr := s"migrate-error-$part", role := "alert", text)
      })

    val urlInput = input(typ := "text", placeholder := "redis://localhost:6379/0", autoComplete := "off",
      spellCheck := false, aria.label := "Redis URL",
      cls("invalid") <-- error.signal.map(_.exists(_._1 == "url")),
      aria.invalid <-- error.signal.map(e => if e.exists(_._1 == "url") then "true" else "false"),
      aria.describedBy <-- error.signal.map(e => if e.exists(_._1 == "url") then "migrate-error-url" else ""),
      controlled(value <-- url.signal, onInput.mapToValue --> url))

    def read(): Unit =
      val u = url.now().trim
      if chosen.now().isEmpty then error.set(Some("layout" -> "Choose the job system first."))
      else if u.isEmpty then { error.set(Some("url" -> "Type the Redis URL of the old system.")); urlInput.ref.focus() }
      else scans.emit(MigrationConnect(u, editor.layout()))

    div(
      cls := "import-page migrate-page",
      p(cls := "crumbs", Router.link(Page.Enqueue, "New job"), " / Copy jobs"),
      h1("Copy jobs in from another job system"),
      p(cls := "lead", "Reads the jobs that Sidekiq, Bull, Resque or any other job system keeps in Redis and ",
        "enqueues copies here, with their queues and handlers mapped to this project's."),
      form(
        cls := "card form import-form migrate-connect",
        onSubmit.preventDefault --> (_ => read()),
        onInput --> (_ => error.update(_.filter(_._1 == "file"))),
        h2("Which job system"),
        child <-- layouts.map {
          case None => div(cls := "skeleton", height := "96px", span(cls := "skeleton-text", "Loading the job systems..."))
          case Some(Left(text)) => div(cls := "bk-callout error", role := "alert", strong("The job systems could not be loaded. "), span(text))
          case Some(Right(all)) =>
            div(cls := "migrate-sources", role := "group", aria.label := "The old job system",
              all.map(l => card(chosen, l.name, systemName(l.name), l.description, () => choose(l.name, l, open = false))) :+
                card(chosen, custom, "Another job system",
                  "Any system that keeps its jobs in Redis: say where they are and how a job looks.", () => chooseCustom()))
        },
        // Sidekiq is chosen when the page opens, so two clicks are enough for most people.
        layouts.changes.collect { case Some(Right(l :: _)) => l } --> (l => if chosen.now().isEmpty then choose(l.name, l, open = false)),
        child.maybe <-- chosen.signal.map(c => Option.when(c.isEmpty)(div(errorFor("layout")))),
        child.maybe <-- chosen.signal.map(_.map(c => editor.view(c == custom, error, errorFor))),
        // The layout of "Another job system" is kept in this browser for the next visit.
        editor.signal.changes.filter(_ => chosen.now().contains(custom)) -->
          (l => dom.window.localStorage.setItem(storeKey, l.toJson)),
        label(cls := "field migrate-url", span(cls := "field-caption", "Redis URL"), urlInput,
          small("a password in the URL is used for this request only and never stored"),
          errorFor("url")),
        p(cls := "small muted", "The old system is only read: nothing there is changed or removed."),
        div(cls := "form-end",
          button(typ := "submit", cls := "button primary", disabled <-- scanning.signal,
            child.text <-- scanning.signal.map(if _ then "Reading..." else "Read the jobs")))
      ),
      scans.events.flatMapSwitch { c =>
        scanning.set(true)
        ServerApi.scanMigration(c).map(_.map(c -> _))
      } --> { reply =>
        scanning.set(false)
        reply match
          case Left(text) if text.toLowerCase.startsWith("layout") =>
            scanned.set(None); error.set(Some("layout" -> text)); editor.open.set(true)
          case Left(text) => scanned.set(None); error.set(Some("url" -> text)); urlInput.ref.focus()
          case Right(r)   => error.set(None); scanned.set(Some(r))
      },
      child.maybe <-- scanned.signal.map(_.map((c, s) => scanView(c, s, () => read(), scanning.signal)))
    )

  private def card(chosen: Var[Option[String]], name: String, caption: String, words: String,
      pick: () => Unit): HtmlElement =
    button(typ := "button", cls := "bk-scope migrate-source",
      cls("selected") <-- chosen.signal.map(_.contains(name)),
      aria.pressed <-- chosen.signal.map(c => if c.contains(name) then "true" else "false"),
      onClick --> (_ => pick()),
      strong(caption), span(cls := "muted small", words))

  // ---- The layout: where the old system keeps its jobs ---------------------------------

  private final class LayoutEditor:
    val open        = Var(false)
    val name        = Var("")
    val description = Var("")
    val sources     = Var(List.empty[(Int, JobSource)])
    val handler     = Var("")
    val payload     = Var("")
    val id          = Var("")
    val queue       = Var("")
    val attempts    = Var("")
    val runAt       = Var("")
    val seconds     = Var(false)
    private var next = 0

    private def paths(text: String): List[String] = text.split(",").toList.map(_.trim).filter(_.nonEmpty)

    private def fields: Signal[JobFields] =
      handler.signal.combineWith(payload.signal, id.signal, queue.signal, attempts.signal, runAt.signal, seconds.signal)
        .map((h, p, i, q, a, r, s) => JobFields(paths(h), paths(p), paths(i), paths(q), paths(a), paths(r), s))

    val signal: Signal[RedisLayout] =
      name.signal.combineWith(description.signal, sources.signal, fields)
        .map((n, d, ss, f) => RedisLayout(n.trim, d, ss.map(_._2), f))

    def layout(): RedisLayout =
      val f = JobFields(paths(handler.now()), paths(payload.now()), paths(id.now()), paths(queue.now()),
        paths(attempts.now()), paths(runAt.now()), seconds.now())
      RedisLayout(name.now().trim, description.now(), sources.now().map(_._2), f)

    def load(l: RedisLayout): Unit =
      name.set(l.name); description.set(l.description)
      sources.set(l.sources.map(s => { next += 1; next -> s }))
      handler.set(l.fields.handler.mkString(", ")); payload.set(l.fields.payload.mkString(", "))
      id.set(l.fields.id.mkString(", ")); queue.set(l.fields.queue.mkString(", "))
      attempts.set(l.fields.attempts.mkString(", ")); runAt.set(l.fields.runAt.mkString(", "))
      seconds.set(l.fields.runAtInSeconds)

    private def change(row: Int)(f: JobSource => JobSource): Unit =
      sources.update(_.map((i, s) => if i == row then i -> f(s) else i -> s))

    private def text(v: Var[String], caption: String, hint: String, example: String): HtmlElement =
      Field(caption, hint, input(typ := "text", placeholder := example, spellCheck := false,
        controlled(value <-- v.signal, onInput.mapToValue --> v)))

    def view(isCustom: Boolean, error: Var[Option[(String, String)]],
        errorFor: String => Modifier[HtmlElement]): HtmlElement =
      val chooser = input(typ := "file", accept := ".json,application/json", cls := "file-input-hidden",
        aria.hidden := true, tabIndex := -1,
        onChange --> { e =>
          val el = e.target.asInstanceOf[dom.HTMLInputElement]
          if el.files.length > 0 then
            val f = el.files(0)
            val reader = new dom.FileReader()
            reader.onload = _ =>
              reader.result.asInstanceOf[String].fromJson[RedisLayout] match
                case Left(_)  => error.set(Some("file" -> s"${f.name} is not a layout (a JSON object with name, sources and fields)."))
                case Right(l) => load(l); open.set(true); error.set(None)
            reader.onerror = _ => error.set(Some("file" -> s"${f.name} could not be read."))
            reader.readAsText(f)
          el.value = ""
        })
      div(cls := "migrate-layout",
        chooser,
        child <-- open.signal.map { shown =>
          if !shown then
            div(cls := "migrate-layout-short",
              p(cls := "small muted", child.text <-- sources.signal.map(ss =>
                "Reads " + ss.map((_, s) => s"${s.key} (${s.kind}, ${Format.words(s.state.toString).toLowerCase})").mkString(", ") + ".")),
              button(typ := "button", cls := "button", "Change where the jobs are", onClick --> (_ => open.set(true))))
          else div(
            div(cls := "migrate-layout-head",
              h3(if isCustom then "Where the jobs are" else "Where the jobs are (change it if yours differs)"),
              Option.when(!isCustom)(button(typ := "button", cls := "button", "Hide", onClick --> (_ => open.set(false))))),
            div(cls := "migrate-name", text(name, "Name", "lowercase letters, digits, - and _; copied jobs remember it", "my-system")),
            h3("Sources"),
            div(cls := "table-scroll",
              table(cls := "migrate-table migrate-sources-table stack-table",
                thead(tr(th("Redis key"), th("Kind"), th("State"), th("Job is at key (by id)"), th("Job inside item at"),
                  th(span(cls := "sr-only", "Remove")))),
                tbody(children <-- sources.signal.split(_._1) { (row, _, s) =>
                  def box(caption: String, example: String, get: JobSource => String, set: (JobSource, String) => JobSource) =
                    input(typ := "text", aria.label := caption, placeholder := example, spellCheck := false,
                      controlled(value <-- s.map(x => get(x._2)), onInput.mapToValue --> (v => change(row)(set(_, v)))))
                  def opt(v: String) = Option(v.trim).filter(_.nonEmpty)
                  tr(
                    td(dataAttr("label") := "Redis key", box("Redis key", "queue:{queue}", _.key, (x, v) => x.copy(key = v.trim))),
                    td(dataAttr("label") := "Kind", select(aria.label := "Kind", kinds.map(k => option(value := k, k)),
                      value <-- s.map(_._2.kind), onChange.mapToValue --> (v => change(row)(_.copy(kind = v))))),
                    td(dataAttr("label") := "State", select(aria.label := "State", SourceState.values.toList.map(st => option(value := st.toString, st.toString)),
                      value <-- s.map(_._2.state.toString),
                      onChange.mapToValue --> (v => change(row)(_.copy(state = SourceState.valueOf(v)))))),
                    td(dataAttr("label") := "Job is at key (by id)", box("Job is at key (by id)", "optional, e.g. bull:{queue}:{id}", _.byId.getOrElse(""), (x, v) => x.copy(byId = opt(v)))),
                    td(dataAttr("label") := "Job inside item at", box("Job inside item at", "optional, e.g. payload", _.inner.getOrElse(""), (x, v) => x.copy(inner = opt(v)))),
                    td(button(typ := "button", cls := "button tiny", "Remove", aria.label := "Remove this source",
                      disabled <-- sources.signal.map(_.size <= 1),
                      onClick --> (_ => sources.update(_.filterNot(_._1 == row))))))
                }))),
            div(cls := "actions migrate-add",
              button(typ := "button", cls := "button", "Add a source",
                onClick --> (_ => { next += 1; sources.update(_ :+ (next -> JobSource("", "list", SourceState.Waiting))) }))),
            h3("Where a job's parts are"),
            p(cls := "small muted", "Paths in the job, separated by commas; the first one with a value is used."),
            div(cls := "migrate-fields",
              text(handler, "Handler", "the name of the code that runs it", "class"),
              text(payload, "Payload", "its input; an object or a list", "args"),
              text(id, "Id", "tells jobs apart, so copying again adds only new ones", "jid"),
              text(queue, "Queue (optional)", "when the key has no {queue}", "queue"),
              text(attempts, "Attempts (optional)", "how often it ran already", "retry_count"),
              text(runAt, "Run time (optional)", "values are added up", "@score")),
            label(cls := "bk-agree migrate-state",
              input(typ := "checkbox", checked <-- seconds.signal, onInput.mapToChecked --> seconds),
              span("run time is in seconds (not milliseconds)")),
            help,
            errorFor("layout"),
            div(cls := "actions",
              button(typ := "button", cls := "button", "Download layout (JSON)",
                onClick --> (_ => download(s"${Option(name.now().trim).filter(_.nonEmpty).getOrElse("layout")}.json", layout().toJsonPretty))),
              button(typ := "button", cls := "button", "Load a layout file", onClick --> (_ => chooser.ref.click()))),
            errorFor("file"),
            p(cls := "small muted", "A downloaded layout also works from the command line: ", code("migrate URL --from layout.json"), ".")
          )
        },
        child.maybe <-- open.signal.map(shown => Option.when(!shown)(div(errorFor("file"))))
      )

    private def help: HtmlElement =
      div(cls := "notice migrate-help",
        strong("How a layout is written"),
        ul(cls := "help-list",
          li(code("{queue}"), " in a key stands for the queue's name, and the job goes to that queue; ", code("*"), " stands for anything."),
          li("Kind is the key's Redis type. In a list, set or zset each item is a job; in a hash each value; a string is one job."),
          li("When an item is only an id, \"job is at key\" says where the job is, with ", code("{id}"),
            " (and ", code("{queue}"), ") filled in. That key holds a hash or JSON text."),
          li("\"Job inside item at\" is a path when the job sits inside the item (Sidekiq's running jobs: ", code("payload"), ")."),
          li("Paths are dotted: ", code("args.0.email"), " is the field email of the first entry of args. JSON inside text is read as JSON."),
          li(code("@id"), " is the id from \"job is at key\", ", code("@score"), " the item's score in a zset, ",
            code("@key"), " the Redis key, ", code("@field"), " the field in a hash.")),
        p(cls := "small", strong("Example, Sidekiq: "), "source ", code("queue:{queue}"), " list Waiting, ", code("schedule"),
          " zset Scheduled, ", code("retry"), " zset Retry; handler ", code("wrapped, class"), ", payload ",
          code("args.0.arguments, args"), ", id ", code("jid"), ", run time ", code("@score"),
          " in seconds. With a namespace, put it before each key: ", code("myapp:queue:{queue}"), "."))

    private def download(name: String, text: String): Unit =
      val blob = new dom.Blob(js.Array(text), new dom.BlobPropertyBag { `type` = "application/json" })
      val href = dom.URL.createObjectURL(blob)
      val link = dom.document.createElement("a").asInstanceOf[dom.HTMLAnchorElement]
      link.href = href
      link.setAttribute("download", name)
      dom.document.body.appendChild(link)
      link.click()
      dom.document.body.removeChild(link)
      js.timers.setTimeout(1000)(dom.URL.revokeObjectURL(href))

  // ---- What is there, and where it goes ------------------------------------------------

  private def scanView(c: MigrationConnect, scan: MigrationScan, rescan: () => Unit,
      scanning: Signal[Boolean]): HtmlElement =
    val system     = systemName(scan.layout)
    val queues     = scan.queues.map(q => q -> Var(q.target.getOrElse(skip)))
    val handlers   = scan.handlers.map(h => h -> Var(h.target.getOrElse(skip)))
    val states     = Var(Set(SourceState.Waiting, SourceState.Scheduled, SourceState.Retry))
    val confirming = Var(false)
    val working    = Var(false)
    val sends      = EventBus[Unit]()
    val error      = Var(Option.empty[String])
    val done       = Var(Option.empty[MigrationResult])

    val projectQueues   = ServerApi.queueNames.startWith(Nil)
    val projectHandlers = ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
    val kindOf = c.layout.sources.map(s => s.key -> s.kind).toMap

    def mapping(choices: List[(String, String)]): Map[String, String] =
      choices.collect { case (old, chosen) if chosen != skip && chosen != old => old -> chosen }.toMap

    val request: Signal[MigrationRequest] =
      Signal.combineSeq(queues.map((q, v) => v.signal.map(q.name -> _)))
        .combineWith(Signal.combineSeq(handlers.map((h, v) => v.signal.map(h.name -> _))), states.signal)
        .map { (qs, hs, st) =>
          MigrationRequest(c.redisUrl, c.layout, mapping(qs.toList), mapping(hs.toList),
            SourceState.values.toList.filter(st.contains))
        }

    // A dry run after each change (once the choices rest for 300 ms) says what would be copied.
    val preview  = Var(Option.empty[Reply[MigrationResult]])
    val checking = Var(true)
    val dryRuns  = request.composeChanges(_.debounce(300)).flatMapSwitch { req =>
      checking.set(true)
      ServerApi.migrate(req.copy(dryRun = true))
    }
    val toCopy: Signal[Option[Int]] = preview.signal.map(_.flatMap(_.toOption).map(_.imported))
    def jobs(n: Int) = s"${ImportPage.thousands(n)} ${if n == 1 then "job" else "jobs"}"
    def n(i: Int)    = ImportPage.thousands(i)

    def total(state: String) = scan.queues.map(_.counts.getOrElse(state, 0)).sum
    val host = scan.server.takeWhile(ch => ch != ',' && ch != ' ')

    div(
      cls := "migrate-scan",
      sectionTag(
        cls := "card import-overview",
        div(cls := "migrate-head",
          div(h2(s"${jobs(scan.total)} in $system"),
            p(cls := "muted small", scan.server)),
          button(typ := "button", cls := "button", disabled <-- scanning,
            child.text <-- scanning.map(if _ then "Reading..." else "Read again"),
            onClick --> (_ => rescan()))),
        div(cls := "bk-stats four",
          List("Waiting" -> "waiting", "Scheduled" -> "scheduled", "Retry" -> "to retry", "Active" -> "running now")
            .map((k, caption) => stat(n(total(k)), caption))),
        h3("What each source holds"),
        div(cls := "table-scroll",
          table(cls := "migrate-table migrate-found",
            thead(tr(th("Redis key"), th("Kind"), th("State"), th("Keys"), th("Jobs"), th("Not jobs"), th("Problem"))),
            tbody(scan.sources.map(s => tr(
              td(code(s.key)),
              td(kindOf.getOrElse(s.key, "")),
              td(Format.words(s.state.toString)),
              td(n(s.keys)),
              td(n(s.jobs)),
              td(n(s.unreadable), Option.when(s.otherType > 0)(span(cls := "muted small", s" + ${n(s.otherType)} keys of another type"))),
              td(cls := "wrap", s.problem.getOrElse("-"))))))),
        Option.when(scan.notes.nonEmpty)(
          div(cls := "bk-callout warn", role := "note",
            div(strong("Read this before you copy them:"), ul(scan.notes.map(t => li(t)))))),
        Option.when(scan.samples.nonEmpty)(div(
          h3("A few of the jobs"),
          div(cls := "table-scroll",
            table(cls := "preview-table migrate-samples",
              thead(tr(th("Redis key"), th("Queue"), th("Handler"), th("State"), th("Payload"), th("Runs at"))),
              tbody(scan.samples.map(j => tr(
                td(code(j.key)),
                td(code(j.queue)),
                td(code(j.handler)),
                td(Format.words(j.state.toString)),
                td(cls := "wrap", if j.payload.isEmpty then span(cls := "muted", "empty")
                  else j.payload.toList.map((k, v) => span(cls := "kv clip-inline", title := s"$k=$v", cut(s"$k=$v", 40)))),
                td(j.runAt.fold("-")(Format.stamp))))))))
        )
      ),
      form(
        cls := "card form import-form migrate-form",
        onSubmit.preventDefault --> (_ => confirming.set(true)),
        onChange --> (_ => { error.set(None); confirming.set(false) }),
        h2("Where they go here"),
        p(cls := "small muted", "Jobs whose queue or handler is skipped are not copied. ",
          "A queue or handler with a match here always goes to one of this project's."),
        h3("Queues"),
        div(cls := "table-scroll",
          table(cls := "migrate-table",
            thead(tr(th("Queue there"), th("Waiting"), th("Scheduled"), th("Retry"), th("Active"), th("Goes to"))),
            tbody(queues.map { (q, chosen) =>
              tr(
                td(code(q.name)),
                List("Waiting", "Scheduled", "Retry", "Active").map(k => td(n(q.counts.getOrElse(k, 0)))),
                td(choice(chosen, projectQueues, q.target, s"Queue here for ${q.name}")))
            }))),
        h3("Handlers"),
        div(cls := "table-scroll",
          table(cls := "migrate-table",
            thead(tr(th("Handler there"), th("Jobs"), th("Runs as"))),
            tbody(handlers.map { (h, chosen) =>
              tr(
                td(code(h.name)),
                td(n(h.jobs)),
                td(
                  choice(chosen, projectHandlers, h.target, s"Handler here for ${h.name}"),
                  child.maybe <-- chosen.signal.map(v => Option.when(v == skip)(span(cls := "small migrate-write",
                    Router.link(Page.Workers, "write a script worker for it"))))))
            }))),
        fieldSet(cls := "field migrate-states",
          legend(cls := "field-caption", "Which jobs"),
          List(SourceState.Waiting -> "Waiting", SourceState.Scheduled -> "Scheduled", SourceState.Retry -> "Waiting to retry")
            .map((s, text) => stateBox(states, s, text, None)),
          stateBox(states, SourceState.Active, "Running now",
            Some("These run in the old system right now, and would run twice unless its workers are stopped first."))),
        p(cls := "import-summary", role := "status", aria.live := "polite",
          child.text <-- preview.signal.combineWith(checking.signal).map {
            case (None, _)              => "Checking what would be copied..."
            case (Some(Left(text)), _)  => s"Can not tell what would be copied: $text"
            case (Some(Right(r)), busy) =>
              val why = r.skippedWhy.toList.sortBy(-_._2).map((reason, k) => s"$reason: ${n(k)}")
              val skipped = if r.skipped == 0 then "none skipped"
                else s"${n(r.skipped)} skipped" + (if why.isEmpty then "" else why.mkString(" (", "; ", ")"))
              val before = if r.existing > 0 then s"; ${jobs(r.existing)} copied before" else ""
              s"${jobs(r.imported)} will be copied in; $skipped$before." + (if busy then " Checking..." else "")
          }),
        child <-- confirming.signal.combineWith(working.signal, toCopy).map { (sure, busy, count) =>
          if !sure then
            div(cls := "form-end",
              button(typ := "submit", cls := "button primary", disabled := !count.exists(_ > 0),
                count.fold("Copy the jobs")(k => s"Copy ${jobs(k)}")),
              child.maybe <-- error.signal.map(_.map(text =>
                span(cls := "message error field-error", role := "alert", text))))
          else
            div(cls := "bk-callout warn confirm-box", role := "alert",
              div(
                strong(s"Copying ${jobs(count.getOrElse(0))} from $host."),
                p(cls := "small", "Afterwards, stop the old system's workers for these queues so jobs do not run twice."),
                div(cls := "actions",
                  button(typ := "button", cls := "button primary", disabled := busy,
                    if busy then "Copying..." else "Copy them", onClick.mapToUnit --> sends),
                  button(typ := "button", cls := "button", disabled := busy, "Back",
                    onClick --> (_ => confirming.set(false)))),
                child.maybe <-- error.signal.map(_.map(text =>
                  span(cls := "message error field-error", role := "alert", text)))))
        },
        dryRuns --> { r => checking.set(false); preview.set(Some(r)) },
        sends.events.sample(request).flatMapSwitch { req =>
          working.set(true)
          ServerApi.migrate(req.copy(dryRun = false))
        } --> { reply =>
          working.set(false)
          reply match
            case Left(text) => error.set(Some(text))
            case Right(r) =>
              confirming.set(false)
              done.set(Some(r))
              Toast.ok(s"Copied ${jobs(r.imported)} in from $system.")
        }
      ),
      child.maybe <-- done.signal.map(_.map(resultCard))
    )

  /** A drop-down list of this project's names. Without a match it starts on "skip". */
  private def choice(chosen: Var[String], names: Signal[List[String]], target: Option[String],
      caption: String): HtmlElement =
    val all = names.map(ns => (ns ++ target.toList).distinct.sorted)
    select(
      aria.label := caption,
      onChange.mapToValue --> chosen,
      Option.when(target.isEmpty)(option(value := skip, "skip")),
      children <-- all.map(_.map(name => option(value := name, name))),
      value <-- chosen.signal.combineWith(all).map(_._1)
    )

  private def stateBox(states: Var[Set[SourceState]], s: SourceState, text: String, hint: Option[String]): HtmlElement =
    label(cls := "bk-agree migrate-state",
      input(typ := "checkbox",
        checked <-- states.signal.map(_.contains(s)),
        onInput.mapToChecked --> (on => states.update(st => if on then st + s else st - s))),
      span(text, hint.map(h => small(cls := "muted migrate-state-hint", h))))

  // ---- The result ----------------------------------------------------------------------

  private def resultCard(r: MigrationResult): HtmlElement =
    div(
      cls := "bk-done import-done", role := "status",
      div(cls := "bk-done-head",
        div(
          strong(r.message),
          Option.when(r.existing > 0)(span(cls := "small",
            s"${ImportPage.thousands(r.existing)} ${if r.existing == 1 then "job was" else "jobs were"} copied before and not added again")))),
      Option.when(r.byState.nonEmpty)(
        div(cls := "bk-stats",
          r.byState.toList.sortBy(-_._2).map((state, k) => stat(ImportPage.thousands(k), Format.words(state).toLowerCase)))),
      div(cls := "actions",
        Router.link(Page.Jobs(), cls := "button", "See the jobs"),
        Router.link(Page.Scheduled, cls := "button", "See the scheduled jobs"))
    )

  // ---- Small pieces --------------------------------------------------------------------

  private def stat(value: String, caption: String): HtmlElement =
    div(cls := "bk-stat", strong(value), span(caption))

  private def cut(text: String, n: Int): String = if text.length <= n then text else text.take(n - 3) + "..."
