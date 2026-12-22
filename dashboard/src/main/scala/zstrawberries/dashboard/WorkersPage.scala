// Workers: job handlers written as small scripts in JavaScript, Python or Ruby, stored with
// the project. A job names a worker as its handler like any handler in the server's code.
// The page lists them and has an editor with starter templates and a test run that works
// before the worker is saved. Above them: the pull workers outside the server that lease the
// jobs of external queues (docs/workers.md).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*

object WorkersPage:
  /** The list, or with `open` the editor of one worker ("" for a new one). The editor has
    * its own address, so Back returns to the list and a worker can be linked to. */
  def view(open: Option[String]): HtmlElement =
    open match
      case None => div(cls := "workers-page",
                     pullWorkers(Refresh.load(Refresh.onAnyChange)(ServerApi.pullWorkers)),
                     list(Refresh.load(EventStream.unit())(ServerApi.scripts),
                       (w, _) => Router.go(Page.Worker(w.fold("")(_.name)))))
      case Some(name) =>
        // Loaded once: the editor keeps what is typed while the list changes around it.
        div(
          cls := "workers-page",
          child <-- Loaded.view(ServerApi.scripts.map(Some(_)).startWith(None)) { i =>
            if name.isEmpty then editor(None, i, () => Router.go(Page.Workers))
            else i.workers.find(_.name == name) match
              case Some(w) => editor(Some(w), i, () => Router.go(Page.Workers))
              case None =>
                div(
                  p(cls := "crumbs", Router.link(Page.Workers, "Back to the workers")),
                  h1("No such worker"),
                  p(cls := "empty", s"This project has no worker named $name. It may have been deleted, ",
                    "or it is in another project.")
                )
          }
        )

  // ---- Pull workers ----------------------------------------------------------------------

  // The workers of external queues: who called lately, what it polls, the jobs it holds.
  private def pullWorkers(info: Signal[Option[Reply[List[ExternalWorker]]]]): HtmlElement =
    div(
      cls := "card pull-workers",
      div(cls := "card-title-row",
        h2(cls := "card-title", "Pull workers"),
        span(cls := "count-badge muted-badge",
          text <-- info.map(_.flatMap(_.toOption).fold("-")(_.size.toString))),
        span(cls := "card-hint", "Programs outside the server that lease the jobs of external queues.")),
      child <-- Loaded.view(info) { list =>
        if list.isEmpty then
          EmptyState("workers", "No pull worker has called lately",
            "Mark a queue external in the project's queues; its workers lease jobs with " +
              "POST /workers/lease (see docs/workers.md).", None)
        else
          div(cls := "table-scroll",
            table(
              cls := "data-table pull-worker-table",
              thead(tr(th("Worker"), th("Queues"), th("Last seen"), th(cls := "opt", "State"),
                th("Jobs held"))),
              tbody(list.map(w =>
                tr(
                  td(code(w.name)),
                  td(w.queues.map(q => Router.link(Page.Jobs(queue = q), cls := "pill", q))),
                  td(title := Format.stamp(w.lastSeenAt), Format.stamp(w.lastSeenAt)),
                  td(cls := "opt", span(cls := (if w.polling then "pill ok-pill" else "pill"),
                    if w.polling then "waiting for jobs" else "idle")),
                  td(
                    if w.jobs.isEmpty then span(cls := "muted", "-")
                    else div(w.jobs.map(j =>
                      div(a(href := Page.address(Page.JobDetail(j.id), Project.current), title := j.id,
                          code(Format.shortId(j.id))),
                        span(cls := "muted small", s" ${j.handler}, attempt ${j.attempt}, lease until " +
                          Format.stamp(j.leaseExpiresAt)))))
                  )
                )))
            ))
      }
    )

  // ---- The list ------------------------------------------------------------------------

  private def list(info: Signal[Option[Reply[ScriptsInfo]]], show: ((Option[ScriptWorker], ScriptsInfo)) => Unit): HtmlElement =
    div(
      h1("Workers"),
      p(cls := "lead", "Job handlers written as a short script in JavaScript, Python or Ruby. A job runs one ",
        "by naming it as its handler, like a handler in the server's code."),
      child <-- Loaded.view(info) { i =>
        div(
          if i.enabled then emptyNode else offNotice,
          runtimes(i),
          div(
            cls := "title-row workers-head",
            h2(cls := "section-title", "Workers of this project"),
            Option.when(i.enabled)(button(typ := "button", cls := "button primary", "New worker",
              onClick --> (_ => show((None, i)))))
          ),
          if i.workers.isEmpty then
            p(cls := "empty", if i.enabled then "No workers yet. Make the first one with New worker."
              else "No workers in this project.")
          else div(cls := "cards", i.workers.sortBy(_.name).map(w => card(w, i, show)))
        )
      }
    )

  private def offNotice: HtmlElement =
    div(
      cls := "notice bad", role := "note",
      strong("This server does not run scripts. "),
      "Scripts run code that is sent to the server, so they are off unless the server is started with ",
      code("ZSTRAWBERRIES_SCRIPTS=on"), ". Only start it that way where everyone who can reach the server ",
      "may run code on it. The workers below can be read but not run or changed."
    )

  private def runtimes(i: ScriptsInfo): HtmlElement =
    div(
      cls := "card runtimes",
      h2("Languages on this server"),
      div(cls := "runtime-list", i.runtimes.map { r =>
        val found = r.version.isDefined
        span(cls := "runtime", cls("missing") := !found,
          strong(ScriptTemplates.label(r.language)), " ",
          r.version.fold(s"${r.command} not found")(v => versionText(v)))
      }),
      Option.when(i.enabled && i.runtimes.forall(_.version.isEmpty))(
        p(cls := "small", "No language program was found. Install node, python3 or ruby on the server and restart it."))
    )

  // "Python 3.12.1" and "ruby 3.2.2 (2023-03-30 ...) [arm64]" become "3.12.1" and "3.2.2".
  private def versionText(v: String): String =
    val line  = v.linesIterator.nextOption().getOrElse(v).trim.takeWhile(_ != '(').trim
    val words = line.split("\\s+").toList
    words.find(_.exists(_.isDigit)).getOrElse(line)

  private def card(w: ScriptWorker, i: ScriptsInfo, show: ((Option[ScriptWorker], ScriptsInfo)) => Unit): HtmlElement =
    div(
      cls := "card worker-card",
      div(cls := "card-head",
        h2(button(typ := "button", cls := "worker-open", w.name, aria.label := s"Open worker ${w.name}",
          onClick --> (_ => show((Some(w), i))))),
        languageBadge(w.language)),
      p(cls := "muted small", if w.description.isEmpty then "No description." else w.description),
      p(cls := "muted small", s"Stopped after ${Format.seconds(w.timeoutSeconds)}" +
        w.memoryMb.fold("")(mb => s" or above $mb MB") + s". Changed ${Format.stamp(w.updatedAt)}."),
      div(cls := "row-actions worker-actions",
        button(typ := "button", cls := "button tiny", if i.enabled then "Edit" else "View code",
          aria.label := s"${if i.enabled then "Edit" else "View"} worker ${w.name}",
          onClick --> (_ => show((Some(w), i)))),
        Router.link(Page.Import(handler = w.name), cls := "button tiny", "Import jobs from a file"))
    )

  def languageBadge(l: ScriptLanguage): HtmlElement =
    span(cls := s"lang-badge lang-${l.toString.toLowerCase}", ScriptTemplates.label(l))

  // ---- The editor ----------------------------------------------------------------------

  // Unsaved code is kept for the browser tab, so leaving the editor (Back, another page, a
  // reload) does not lose it.
  private def draftKey(start: Option[ScriptWorker]): String =
    s"zs-worker-draft:${Project.current}:${start.fold("new")(_.name)}"

  private def editor(start: Option[ScriptWorker], info: ScriptsInfo, close: () => Unit): HtmlElement =
    val found       = info.runtimes.filter(_.version.isDefined).map(_.language).toSet
    val editable    = info.enabled
    val firstLang   = start.map(_.language)
      .orElse(ScriptLanguage.values.find(found.contains)).getOrElse(ScriptLanguage.Python)
    val saved       = Var(start)      // the worker as stored; None until the first save
    val justSaved   = Var(false)
    val name        = Var(start.fold("")(_.name))
    val language    = Var(firstLang)
    val description = Var(start.fold("")(_.description))
    val timeout     = Var(start.fold("300")(_.timeoutSeconds.toString))
    val memory      = Var(start.flatMap(_.memoryMb).fold("")(_.toString)) // "" = no limit
    val storedCode  = start.fold(ScriptTemplates.forLanguage(firstLang).head.code)(_.code)
    val draft       = Option(dom.window.sessionStorage.getItem(draftKey(start))).filter(d => d.nonEmpty && d != storedCode)
    val code        = Var(draft.getOrElse(storedCode))
    val restored    = Var(draft.isDefined)
    val saves       = EventBus[Unit]()
    // What is wrong, and the part it is about: "name", "language", "timeout", "memory", "code", or ""
    // for an answer of the server about nothing in particular.
    val error       = Var(Option.empty[(String, String)])

    def errorFor(part: String): Modifier[HtmlElement] =
      child.maybe <-- error.signal.map(_.collect { case (at, text) if at == part =>
        span(cls := "message error field-error", idAttr := s"worker-error-$part", role := "alert", text)
      })
    def invalid(part: String): Modifier[HtmlElement] =
      Seq(
        cls("invalid") <-- error.signal.map(_.exists(_._1 == part)),
        aria.invalid <-- error.signal.map(e => if e.exists(_._1 == part) then "true" else "false"),
        aria.describedBy <-- error.signal.map(e => if e.exists(_._1 == part) then s"worker-error-$part" else "")
      )

    def check(): Either[(String, String), (Long, Option[Int])] =
      for
        _ <- Either.cond(name.now().trim.nonEmpty, (), "name" -> "Type a name for the worker.")
        _ <- Either.cond(!name.now().trim.exists(_.isWhitespace), (), "name" -> "A name has no spaces; use _ or - instead.")
        // The server's rule (ScriptWorkers.checkName), checked before Save.
        _ <- Either.cond(name.now().trim.matches("[a-z0-9][a-z0-9_-]{0,63}"), (),
               "name" -> "Use lowercase letters, digits, _ and -, starting with a letter or digit.")
        _ <- Either.cond(found.contains(language.now()), (), "language" -> "This language's program was not found on the server.")
        t <- timeout.now().trim.toLongOption.filter(_ > 0).toRight("timeout" -> "Type a number of seconds above 0.")
        m <- if memory.now().trim.isEmpty then Right(None)
             else memory.now().trim.toIntOption.filter(_ > 0).map(Some(_))
               .toRight("memory" -> "Type a number of megabytes above 0, or leave it empty.")
        _ <- Either.cond(code.now().trim.nonEmpty, (), "code" -> "Write the script, or start from a template.")
      yield (t, m)

    // Switching the language swaps the code too, while it is still a template (or empty).
    def switchTo(l: ScriptLanguage): Unit =
      val untouched = code.now().trim.isEmpty ||
        ScriptTemplates.forLanguage(language.now()).exists(_.code == code.now())
      language.set(l)
      if untouched then code.set(ScriptTemplates.forLanguage(l).head.code)

    val nameBox = Field("Name", "the handler name jobs use; lowercase letters, digits, _ and -",
      input(typ := "text", placeholder := "for example send_welcome",
        disabled <-- saved.signal.map(_.isDefined || !editable),
        controlled(value <-- name.signal, onInput.mapToValue --> name), invalid("name"))).amend(errorFor("name"))

    val languageBox = Field("Language", "only languages found on the server can be chosen",
      select(
        disabled := !editable,
        invalid("language"),
        ScriptLanguage.values.toList.map { l =>
          val missing = !found.contains(l)
          val command = info.runtimes.find(_.language == l).fold("")(_.command)
          option(value := l.toString, disabled := missing,
            if missing then s"${ScriptTemplates.label(l)} ($command not found)" else ScriptTemplates.label(l))
        },
        controlled(
          value <-- language.signal.map(_.toString),
          onChange.mapToValue --> (v => ScriptLanguage.values.find(_.toString == v).foreach(switchTo))
        )
      )).amend(errorFor("language"))

    val timeoutBox = Field("Timeout (seconds)", "one run is stopped after this long",
      input(typ := "number", minAttr := "1", placeholder := "300", disabled := !editable,
        controlled(value <-- timeout.signal, onInput.mapToValue --> timeout), invalid("timeout"))).amend(errorFor("timeout"))

    val memoryBox = Field("Memory limit (MB, optional)", "one run is stopped when it uses more; empty is no limit",
      input(typ := "number", minAttr := "1", placeholder := "no limit", disabled := !editable,
        controlled(value <-- memory.signal, onInput.mapToValue --> memory), invalid("memory"))).amend(errorFor("memory"))

    val templateBox = Field("Start from a template", "replaces the code below with a working example",
      select(
        disabled := !editable,
        option(value := "", "choose a template"),
        children <-- language.signal.map(l => ScriptTemplates.forLanguage(l).zipWithIndex.map((t, n) =>
          option(value := n.toString, t.title))),
        onChange --> { e =>
          val el = e.target.asInstanceOf[dom.HTMLSelectElement]
          el.value.toIntOption.flatMap(ScriptTemplates.forLanguage(language.now()).lift).foreach { t =>
            val keep = code.now().trim.nonEmpty && code.now() != t.code &&
              !ScriptTemplates.forLanguage(language.now()).exists(_.code == code.now())
            if !keep || dom.window.confirm("Replace the code with the template? Your code is lost.") then code.set(t.code)
          }
          el.value = ""
        }
      ))

    val codeField = div(
      cls := "field code-field",
      label(cls := "field-caption", forId := "worker-code", "Code"),
      codeBox(code, editable).amend(idAttr := "worker-code", invalid("code"),
        aria.describedBy <-- error.signal.map(e =>
          if e.exists(_._1 == "code") then "worker-error-code worker-code-keys" else "worker-code-keys")),
      small(idAttr := "worker-code-keys",
        if editable then "Tab adds two spaces. To leave the code box with the keyboard, press Esc, then Tab."
        else "Read only: this server does not run scripts."),
      errorFor("code")
    )
    val boxes = Map("name" -> nameBox, "language" -> languageBox, "timeout" -> timeoutBox, "memory" -> memoryBox,
      "code" -> codeField)

    div(
      cls := "worker-editor",
      p(cls := "crumbs", button(typ := "button", cls := "button link", "Back to the workers", onClick --> (_ => close()))),
      h1(child.text <-- saved.signal.map(_.fold("New worker")(w => s"Worker ${w.name}")),
        child <-- language.signal.map(languageBadge)),
      p(cls := "lead", "The script gets the job's payload and says how it goes with lines it prints. ",
        "Test it below before you save it."),
      code.signal.changes --> (c =>
        if saved.now().exists(_.code == c) then dom.window.sessionStorage.removeItem(draftKey(start))
        else dom.window.sessionStorage.setItem(draftKey(start), c)),
      child.maybe <-- restored.signal.map(on => Option.when(on)(
        div(cls := "notice", role := "status",
          "Your unsaved changes to the code were kept. ",
          button(typ := "button", cls := "button link", "Discard them",
            onClick --> (_ => { code.set(storedCode); restored.set(false); dom.window.sessionStorage.removeItem(draftKey(start)) })))
      )),
      form(
        cls := "card worker-form",
        onSubmit.preventDefault.mapToUnit --> saves,
        onInput --> (_ => error.set(None)),
        onChange --> (_ => error.set(None)),
        div(cls := "worker-fields", nameBox, languageBox, timeoutBox, memoryBox, templateBox),
        Field("Description (optional)", "what the worker does, for the list",
          input(typ := "text", placeholder := "for example sends the welcome email", disabled := !editable,
            controlled(value <-- description.signal, onInput.mapToValue --> description))),
        codeField,
        Option.when(editable)(div(
          cls := "form-end",
          button(typ := "submit", cls := "button primary", child.text <-- saved.signal.map(s => if s.isDefined then "Save changes" else "Save worker")),
          child.maybe <-- saved.signal.map(_.map(w =>
            button(typ := "button", cls := "button danger-outline", "Delete",
              onClick.flatMap { _ =>
                val typed = dom.window.prompt(
                  s"This deletes worker ${w.name}. Jobs that name it as their handler can not run any more. " +
                    s"Type ${w.name} to delete it.", "")
                if typed == w.name then ServerApi.deleteScript(w.name) else EventStream.empty
              } --> {
                case Left(problem) => error.set(Some("" -> problem))
                case Right(ack) =>
                  Toast.ok(ack.message); dom.window.sessionStorage.removeItem(draftKey(start)); close()
              }))),
          errorFor("")
        )),
        saves.events.flatMapSwitch { _ =>
          check() match
            case Left(problem) => EventStream.fromValue(Left(problem))
            case Right((seconds, megabytes)) =>
              val call = saved.now() match
                case None =>
                  ServerApi.createScript(NewScriptWorker(name.now().trim, language.now(), code.now(),
                    description.now().trim, seconds, megabytes))
                case Some(w) =>
                  // An empty box removes a limit the worker had: 0 says so to the server.
                  val memoryChange = megabytes.orElse(Option.when(w.memoryMb.isDefined)(0))
                  ServerApi.changeScript(w.name, ScriptWorkerChange(Some(language.now()), Some(code.now()),
                    Some(description.now().trim), Some(seconds), memoryChange))
              call.map(_.left.map(m => partOf(m) -> m))
        } --> {
          case Left((part, problem)) =>
            error.set(Some(part -> problem))
            boxes.get(part).foreach { box =>
              Option(box.ref.querySelector("input, select, textarea"))
                .foreach(_.asInstanceOf[dom.HTMLElement].focus())
            }
          case Right(w) =>
            val first = saved.now().isEmpty
            saved.set(Some(w)); name.set(w.name); justSaved.set(true); restored.set(false)
            dom.window.sessionStorage.removeItem(draftKey(start))
            if first then Router.replace(Page.Worker(w.name))
            Toast.ok(if first then s"Worker ${w.name} saved." else s"Changes to ${w.name} saved.")
        }
      ),
      child.maybe <-- saved.signal.combineWith(justSaved.signal).map((s, fresh) => s.map(w => useIt(w, fresh))),
      div(
        cls := "worker-below",
        if editable then testPanel(saved.signal.map(_.map(_.name)), language, code, start.map(_.name))
        else div(cls := "card", h2("Test run"), p(cls := "muted small", "Tests need a server that runs scripts.")),
        protocolHelp
      )
    )

  // The server's words say which field an error is about, so it is shown under that field.
  private def partOf(message: String): String =
    val m = message.toLowerCase
    if m.contains("timeout") then "timeout"
    else if m.contains("memory") then "memory"
    else if m.contains("language") || m.contains("runtime") then "language"
    else if m.contains("name") || m.contains("handler") then "name"
    else if m.contains("code") || m.contains("script is empty") then "code"
    else ""

  private def useIt(w: ScriptWorker, fresh: Boolean): HtmlElement =
    div(
      cls := "notice use-it", role := "status",
      Option.when(fresh)(strong("Saved. ")),
      "Use it: enqueue a job with handler ", code(w.name), ", or import many jobs from a file. ",
      div(cls := "actions",
        Router.link(Page.Enqueue, cls := "button", "New job"),
        Router.link(Page.Import(handler = w.name), cls := "button", "Import jobs from a file"))
    )

  /** A code box where Tab indents. Esc, then Tab, moves on as usual. */
  private def codeBox(code: Var[String], editable: Boolean): HtmlElement =
    var escaped = false
    textArea(
      cls := "code-box",
      rows := 22,
      spellCheck := false,
      autoComplete := "off",
      readOnly := !editable,
      controlled(value <-- code.signal, onInput.mapToValue --> code),
      onKeyDown --> { e =>
        if e.key == "Escape" then escaped = true
        else if e.key == "Tab" && !e.shiftKey && !e.ctrlKey && !e.altKey && !e.metaKey && !escaped && editable then
          e.preventDefault()
          val el    = e.target.asInstanceOf[dom.HTMLTextAreaElement]
          val from  = el.selectionStart
          val to    = el.selectionEnd
          val text  = el.value.substring(0, from) + "  " + el.value.substring(to)
          el.value = text
          code.set(text)
          el.selectionStart = from + 2
          el.selectionEnd = from + 2
        else if e.key != "Shift" then escaped = false
      }
    )

  // ---- Test run ------------------------------------------------------------------------

  // The last test payload of a worker is kept in this browser, so the next test starts from it.
  private def payloadKey(worker: String): String = s"zs-test-payload:${Project.current}:$worker"

  // A saved worker starts from the payload of its last test (or empty); a new worker starts
  // from the template's example payload, which goes with its template code.
  private def firstPayload(worker: Option[String]): List[(String, String)] =
    worker match
      case None => ScriptTemplates.samplePayload
      case Some(n) =>
        Option(dom.window.localStorage.getItem(payloadKey(n))).flatMap(parseJson(_).toOption)
          .map(_.toList.sortBy(_._1)).getOrElse(Nil)

  private def testPanel(savedName: Signal[Option[String]], language: Var[ScriptLanguage], code: Var[String],
      startName: Option[String]): HtmlElement =
    val start   = firstPayload(startName)
    val asJson  = Var(false)
    val fields  = KeyValues.Editor(start, "Test payload field")
    val json    = Var(toJson(start.toMap))
    val runs    = EventBus[Unit]()
    val running = Var(false)
    val result  = Var(Option.empty[ScriptTestResult])
    val problem = Var(Option.empty[String])
    var nameNow = Option.empty[String]

    def payload: Either[String, Map[String, String]] =
      if asJson.now() then parseJson(json.now()) else Right(fields.values)

    def switch(toJsonMode: Boolean): Unit =
      if toJsonMode != asJson.now() then
        if toJsonMode then { json.set(toJson(fields.values)); asJson.set(true); problem.set(None) }
        else parseJson(json.now()) match
          case Right(m) => fields.reset(m.toList.sortBy(_._1)); asJson.set(false); problem.set(None)
          case Left(e)  => problem.set(Some(e))

    sectionTag(
      cls := "card test-panel",
      savedName --> (n => nameNow = n),
      h2("Test run"),
      p(cls := "muted small", "Runs the code above once with this payload, outside any job. Nothing is saved; ",
        "it also works before the worker is saved."),
      Field.group("Payload",
        div(cls := "segmented", role := "group", aria.label := "Payload as",
          button(typ := "button", cls := "seg", cls("on") <-- asJson.signal.map(!_), "Fields",
            aria.pressed <-- asJson.signal.map(j => if j then "false" else "true"), onClick --> (_ => switch(false))),
          button(typ := "button", cls := "seg", cls("on") <-- asJson.signal, "JSON",
            aria.pressed <-- asJson.signal.map(j => if j then "true" else "false"), onClick --> (_ => switch(true)))),
        child <-- asJson.signal.map(j =>
          if j then textArea(rows := 6, aria.label := "Test payload as JSON", spellCheck := false,
            controlled(value <-- json.signal, onInput.mapToValue --> json), onInput --> (_ => problem.set(None)),
            aria.invalid <-- problem.signal.map(p => if p.isDefined then "true" else "false"),
            aria.describedBy <-- problem.signal.map(p => if p.isDefined then "test-payload-error" else ""))
          else fields.view),
        child.maybe <-- problem.signal.map(_.map(text =>
          span(cls := "message error field-error", idAttr := "test-payload-error", role := "alert", text)))
      ),
      div(cls := "form-end",
        button(typ := "button", cls := "button primary", disabled <-- running.signal,
          child.text <-- running.signal.map(if _ then "Running..." else "Run"),
          onClick.mapToUnit --> runs)),
      runs.events.flatMapSwitch { _ =>
        payload match
          case Left(e) => EventStream.fromValue(Left(e))
          case Right(p) =>
            running.set(true); problem.set(None)
            nameNow.foreach(n => dom.window.localStorage.setItem(payloadKey(n), toJson(p)))
            ServerApi.testScript(nameNow.getOrElse("draft"), ScriptTest(p, Some(code.now()), Some(language.now())))
              .map(_.left.map(e => s"The test did not run: $e"))
      } --> { reply =>
        running.set(false)
        reply match
          case Left(e)  => problem.set(Some(e)); result.set(None)
          case Right(r) => result.set(Some(r))
      },
      div(aria.live := "polite", child.maybe <-- result.signal.map(_.map(resultView)))
    )

  private def resultView(r: ScriptTestResult): HtmlElement =
    def fact(caption: String, value: Modifier[HtmlElement]) = div(cls := "test-fact", span(caption), strong(value))
    div(
      cls := "test-result",
      div(cls := "test-facts",
        div(cls := "test-fact", span("Result"),
          span(cls := s"badge ${if r.ok then "status-succeeded" else "status-failed"}", if r.ok then "ok" else "failed")),
        fact("Exit code", r.exitCode.fold("none")(_.toString)),
        fact("Time", Format.duration(r.millis)),
        fact("Progress", r.progress.fold("-")(p => s"$p%")),
        fact("Error code", r.errorCode.fold[Modifier[HtmlElement]]("-")(c => code(c))),
        // What the run used: next to the memory limit field, so the limit can be set from it.
        fact("Peak memory", if r.peakRssBytes > 0 then Format.memory(r.peakRssBytes) else "-"),
        fact("CPU", if r.cpuMillis > 0 then Format.cpu(r.cpuMillis) else "-")),
      r.error.map(e => p(cls := "message error block", e)),
      // Why there is no exit code, from the error code (the error itself says the limit).
      Option.when(r.exitCode.isEmpty && !r.ok)(p(cls := "muted small", r.errorCode match
        case Some("memory_limit") => "No exit code: it was stopped for using more memory than its limit."
        case Some("timeout")      => "No exit code: it was stopped because it ran longer than its timeout."
        case _                    => "No exit code: it was stopped or did not start.")),
      pre(cls := "console script-output", aria.label := "Output of the test run",
        if r.output.isEmpty then "(no output)" else r.output.mkString("\n"))
    )

  private def toJson(m: Map[String, String]): String =
    if m.isEmpty then "{}"
    else m.toList.sortBy(_._1).map((k, v) => s"  ${k.toJson}: ${v.toJson}").mkString("{\n", ",\n", "\n}")

  /** A JSON object; numbers and true/false become text, as in a job's payload. */
  def parseJson(text: String): Either[String, Map[String, String]] =
    if text.trim.isEmpty then Right(Map.empty)
    else text.fromJson[Json] match
      case Left(e) => Left(s"This is not valid JSON: $e")
      case Right(Json.Obj(fields)) =>
        Right(fields.toList.map {
          case (k, Json.Str(s)) => k -> s
          case (k, Json.Null)   => k -> ""
          case (k, other)       => k -> other.toJson
        }.toMap)
      case Right(_) => Left("""The payload must be a JSON object, like {"to": "ana@example.com"}.""")

  // ---- How scripts talk ----------------------------------------------------------------

  private def protocolHelp: HtmlElement =
    asideTag(
      cls := "card protocol-help",
      h2("How a script talks to z-strawberries"),
      h3("What it gets"),
      ul(cls := "help-list",
        li("the job's payload as JSON on stdin, and in ", code("ZS_PAYLOAD")),
        li(code("ZS_JOB_ID"), ", ", code("ZS_QUEUE"), ", ", code("ZS_HANDLER"), " and ", code("ZS_ATTEMPT"), " (1, 2, ...)"),
        li(code("ZS_CHECKPOINTS"), ": JSON of the values saved by earlier attempts"),
        li("the server's own environment variables, for example ", code("EMAIL_API_KEY"), " for an email service")),
      h3("What it prints"),
      ul(cls := "help-list",
        li(code("progress: 40"), " sets the job's progress in percent"),
        li(code("checkpoint: key=value"), " saves a value; a retry gets it back"),
        li(code("error_code: some_code"), " then exit non-zero: retry rules can match the code"),
        li("any other line goes to the job's timeline")),
      h3("How it ends"),
      ul(cls := "help-list",
        li("exit 0: the job succeeded; any other exit: the attempt failed"),
        li("Stop, and the timeout, end the process at once"))
    )
