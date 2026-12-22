// Import jobs from a file: drop a CSV or JSON file, see what is in it (columns, empty
// values, repeated rows, a preview), choose the queue, the handler and the timing, and
// enqueue one job per row with POST /jobs/bulk. The file is read in the browser. For large
// files, one stream_import job reads the uploaded file instead (StreamImportForm).
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object ImportPage:
  private final case class FileRows(name: String, size: Long, rows: List[Map[String, String]], overview: PayloadOverview)

  private enum Start:
    case Now, At, After

  /** One job per row (read in the browser), or one job that reads the whole file. */
  private enum Way:
    case PerRow, Whole

  def view(handlerAtStart: String, queueAtStart: String): HtmlElement =
    val file    = Var(Option.empty[FileRows])
    val problem = Var(Option.empty[String])
    val done    = Var(Option.empty[(BulkResult, String)]) // the result and its queue
    val way     = Var(Way.PerRow)
    div(
      cls := "import-page",
      p(cls := "crumbs", Router.link(Page.Enqueue, "New job"), " / Import jobs"),
      h1("Import jobs from a file"),
      div(cls := "segmented", role := "group", aria.label := "How the file becomes jobs",
        List(Way.PerRow -> "One job per row", Way.Whole -> "One job reads the whole file (large files)")
          .map((w, text) =>
            button(typ := "button", cls := "seg", cls("on") <-- way.signal.map(_ == w), text,
              aria.pressed <-- way.signal.map(c => if c == w then "true" else "false"),
              onClick --> (_ => way.set(w))))),
      child <-- way.signal.map {
        case Way.Whole =>
          div(
            p(cls := "lead", "One stream_import job reads a CSV or JSON Lines file of any size and hands " +
              "its rows to your app in chunks; it goes on where it stopped after a failure."),
            StreamImportForm.view(queueAtStart))
        case Way.PerRow =>
          div(
            p(cls := "lead", "One job per row of a CSV file (with a header row) or per object of a JSON array. ",
              "Each row's columns become the job's payload."),
            sectionTag(
              cls := "card bk-card",
              dropZone(file, problem, done),
              child.maybe <-- problem.signal.map(_.map(text =>
                div(cls := "bk-callout error", role := "alert", strong("The file can not be used. "), span(text))))
            ),
            child.maybe <-- file.signal.map(_.map(f => overviewCard(f))),
            child.maybe <-- file.signal.map(_.map(f => enqueueForm(f, handlerAtStart, queueAtStart, done))),
            child.maybe <-- done.signal.map(_.map((r, q) => resultCard(r, q))))
      }
    )

  // ---- The file ------------------------------------------------------------------------

  private def dropZone(file: Var[Option[FileRows]], problem: Var[Option[String]],
      done: Var[Option[(BulkResult, String)]]): HtmlElement =
    val drag = Var(false)

    def read(f: dom.File): Unit =
      val reader = new dom.FileReader()
      reader.onload = _ =>
        val text = reader.result.asInstanceOf[String]
        PayloadFile.parse(f.name, text) match
          case Left(e) =>
            file.set(None); problem.set(Some(s"${f.name}: $e"))
          case Right(rows) =>
            val format = PayloadFile.format(f.name, text)
            file.set(Some(FileRows(f.name, f.size.toLong, rows, PayloadFile.overview(format, rows))))
            problem.set(None); done.set(None)
      reader.onerror = _ => { file.set(None); problem.set(Some(s"${f.name} could not be read.")) }
      reader.readAsText(f)

    val chooser = input(typ := "file", accept := ".csv,.json,text/csv,application/json", cls := "file-input-hidden",
      aria.hidden := true, tabIndex := -1,
      onChange --> { e =>
        val el = e.target.asInstanceOf[dom.HTMLInputElement]
        if el.files.length > 0 then read(el.files(0))
        el.value = ""
      })

    div(
      chooser,
      child <-- file.signal.map {
        case None =>
          // A real button, so the keyboard and screen readers can open the file chooser too.
          button(
            typ := "button",
            cls := "bk-drop",
            cls("dragging") <-- drag.signal,
            onClick --> (_ => chooser.ref.click()),
            onDragOver.preventDefault --> (_ => drag.set(true)),
            onDragLeave --> (_ => drag.set(false)),
            onDrop.preventDefault --> { e =>
              drag.set(false)
              val files = e.dataTransfer.files
              if files.length > 0 then read(files(0))
            },
            strong("Drop a .csv or .json file here, or click to choose one"),
            span(cls := "muted small", s"CSV with a header row, or a JSON array of objects; at most ${thousands(PayloadFile.maxRows)} rows")
          )
        case Some(f) =>
          div(cls := "bk-file",
            div(cls := "bk-file-text",
              strong(f.name),
              span(cls := "muted small", s"${Format.bytes(f.size)}, ${f.overview.format}, ${Format.plural(f.overview.rows, "row")}")),
            button(typ := "button", cls := "button bk-another", "Choose another file",
              onClick --> (_ => chooser.ref.click())))
      }
    )

  private def overviewCard(f: FileRows): HtmlElement =
    val o = f.overview
    val columns = o.columns.map(_.name)
    sectionTag(
      cls := "card import-overview",
      h2("What is in the file"),
      div(cls := "bk-stats four",
        stat(o.format, "format"),
        stat(thousands(o.rows), if o.rows == 1 then "row" else "rows"),
        stat(o.columns.size.toString, if o.columns.size == 1 then "column" else "columns"),
        stat(thousands(o.duplicates), "repeated rows")),
      Option.when(o.problems.nonEmpty)(
        div(cls := "bk-callout warn", role := "note",
          div(strong("Read this before you enqueue:"), ul(o.problems.map(p => li(p)))))),
      h3("Columns"),
      div(cls := "table-scroll",
        table(cls := "columns-table",
          thead(tr(th("Column"), th("Filled"), th("Different values"), th("Examples"))),
          tbody(o.columns.map(c => tr(
            td(code(c.name)),
            td(s"${thousands(c.filled)} of ${thousands(o.rows)}"),
            td(thousands(c.distinct)),
            td(cls := "wrap", c.samples.map(s => span(cls := "kv clip-inline", title := s, cut(s, 40)))))))
        )),
      h3(if o.rows > 10 then "The first 10 rows" else "The rows"),
      div(cls := "table-scroll",
        table(cls := "preview-table",
          thead(tr(th(span(cls := "sr-only", "Row number"), "#"), columns.map(c => th(c)))),
          tbody(f.rows.take(10).zipWithIndex.map((row, i) => tr(
            td(cls := "muted", (i + 1).toString),
            columns.map(c => td(span(cls := "clip", title := row.getOrElse(c, ""), row.getOrElse(c, "")))))))
        ))
    )

  // ---- What to enqueue -----------------------------------------------------------------

  private def enqueueForm(f: FileRows, handlerAtStart: String, queueAtStart: String,
      done: Var[Option[(BulkResult, String)]]): HtmlElement =
    val queue      = Var(queueAtStart)
    val handler    = Var(handlerAtStart)
    val keyColumn  = Var("")
    val start      = Var(Start.Now)
    val at         = Var("")   // datetime-local text
    val after      = Var("")   // minutes
    val spread     = Var("")   // minutes
    val once       = Var("")
    val batchName  = Var(f.name)
    val thenQueue  = Var("")   // the job run when all are done: its queue...
    val thenRun    = Var("")   // ...and its handler; both or neither
    val confirming = Var(false)
    val working    = Var(false)
    val sends      = EventBus[Unit]()
    val error      = Var(Option.empty[(String, String)])
    val rows       = f.overview.rows

    val queueNames   = ServerApi.queueNames.startWith(Nil)
      .map(names => if queueAtStart.nonEmpty then (names :+ queueAtStart).distinct else names)
    val handlerNames = ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
      .map(names => if handlerAtStart.nonEmpty then (names :+ handlerAtStart).distinct else names)

    def errorFor(part: String): Modifier[HtmlElement] =
      child.maybe <-- error.signal.map(_.collect { case (p, text) if p == part =>
        span(cls := "message error field-error", idAttr := s"import-error-$part", role := "alert", text)
      })
    def invalid(part: String): Modifier[HtmlElement] =
      Seq(
        cls("invalid") <-- error.signal.map(_.exists(_._1 == part)),
        aria.invalid <-- error.signal.map(e => if e.exists(_._1 == part) then "true" else "false"),
        aria.describedBy <-- error.signal.map(e => if e.exists(_._1 == part) then s"import-error-$part" else "")
      )

    def minutes(text: String): Option[Long] = text.trim.toLongOption.filter(_ > 0)

    // The request, or what is wrong and where.
    def request(): Either[(String, String), BulkEnqueue] =
      for
        _ <- Either.cond(queue.now().nonEmpty, (), "queue" -> "Choose a queue.")
        _ <- Either.cond(handler.now().nonEmpty, (), "handler" -> "Choose a handler.")
        timing <- start.now() match
          case Start.Now   => Right((None, None))
          case Start.At    =>
            val ms = new js.Date(at.now()).getTime()
            if at.now().trim.isEmpty || ms.isNaN then Left("when" -> "Choose a date and time.")
            else Right((Some(ms.toLong), None))
          case Start.After =>
            minutes(after.now()).map(m => (None, Some(m * 60))).toRight("when" -> "Type a number of minutes above 0.")
        spreadSeconds <-
          if spread.now().trim.isEmpty then Right(None)
          else minutes(spread.now()).map(m => Some(m * 60)).toRight("spread" -> "Type a number of minutes above 0, or leave it empty.")
        _ <- Either.cond(!once.now().trim.exists(_.isWhitespace), (), "once" -> "The prefix has no spaces.")
        _ <- Either.cond(thenQueue.now().nonEmpty || thenRun.now().isEmpty, (), "then" -> "Choose the queue of the job to run, or no handler.")
        _ <- Either.cond(thenRun.now().nonEmpty || thenQueue.now().isEmpty, (), "then" -> "Choose the handler to run, or no queue.")
      yield BulkEnqueue(queue.now(), handler.now(), f.rows,
        keyField = Option(keyColumn.now()).filter(_.nonEmpty),
        runAt = timing._1, delaySeconds = timing._2, spreadSeconds = spreadSeconds,
        idempotencyPrefix = Option(once.now().trim).filter(_.nonEmpty),
        batchName = Option(batchName.now().trim).filter(_.nonEmpty),
        onComplete = Option.when(thenQueue.now().nonEmpty && thenRun.now().nonEmpty)(
          BatchCallback(thenQueue.now(), thenRun.now())))

    val summary: Signal[String] =
      queue.signal.combineWith(handler.signal, start.signal, at.signal, after.signal, spread.signal).map {
        (q, h, s, atText, afterText, spreadText) =>
          val jobs  = s"${thousands(rows)} ${if rows == 1 then "job" else "jobs"}"
          val where = if q.isEmpty then "" else s" into $q"
          val by    = if h.isEmpty then "" else s", handler $h"
          val when  = s match
            case Start.Now   => "starting now"
            case Start.At    => if atText.isEmpty then "starting at a time not chosen yet" else s"starting at ${atText.replace("T", " ")} your time"
            case Start.After => minutes(afterText).fold("starting after a delay not given yet")(m => s"starting in ${Format.plural(m.toInt, "minute")}")
          val spreadWords = minutes(spreadText).fold("") { m =>
            val perMinute = rows.toDouble / m
            val rate =
              if perMinute >= 1 then s"about ${thousands(math.round(perMinute).toInt)} a minute"
              else s"about one every ${Format.seconds(math.round(m * 60.0 / rows))}"
            s", spread over ${Format.plural(m.toInt, "minute")} ($rate)"
          }
          s"$jobs$where$by, $when$spreadWords."
      }

    val queueBox   = Field("Queue", "where the jobs wait for a worker",
      Field.choice(queue, queueNames, "choose a queue").amend(invalid("queue"))).amend(errorFor("queue"))
    val handlerBox = Field("Handler", "the code that runs each job; script workers are in the list once saved",
      Field.choice(handler, handlerNames, "choose a handler").amend(invalid("handler"))).amend(errorFor("handler"))
    val whenBox    = Field.group("When", cls("invalid") <-- error.signal.map(_.exists(_._1 == "when")),
      div(cls := "segmented", role := "group", aria.label := "When the first job runs",
        List(Start.Now -> "Now", Start.After -> "After a delay", Start.At -> "At a time").map((s, text) =>
          button(typ := "button", cls := "seg", cls("on") <-- start.signal.map(_ == s), text,
            aria.pressed <-- start.signal.map(c => if c == s then "true" else "false"),
            onClick --> (_ => { start.set(s); error.set(None); confirming.set(false) })))),
      child <-- start.signal.map {
        case Start.Now => small("the first job runs as soon as a worker is free")
        case Start.At =>
          div(
            input(typ := "datetime-local", aria.label := "Date and time of the first job", invalid("when"),
              controlled(value <-- at.signal, onInput.mapToValue --> at)),
            small(s"the wall clock of this browser (${TimeZones.local})"))
        case Start.After =>
          div(
            input(typ := "number", minAttr := "1", placeholder := "minutes, for example 30",
              aria.label := "Delay in minutes", invalid("when"),
              controlled(value <-- after.signal, onInput.mapToValue --> after)),
            small("minutes from now"))
      },
      errorFor("when"))
    val spreadBox  = Field("Spread over (optional)", "minutes; the jobs start evenly over this time instead of all at once",
      input(typ := "number", minAttr := "1", placeholder := "for example 60", invalid("spread"),
        controlled(value <-- spread.signal, onInput.mapToValue --> spread))).amend(errorFor("spread"))
    val onceBox    = Field("Enqueue once (optional)",
      "a key prefix; row 1 gets the key <prefix>-1 and so on. Importing the same file again with the same prefix enqueues nothing new.",
      input(typ := "text", placeholder := s"for example ${f.name.takeWhile(_ != '.').filter(c => c.isLetterOrDigit || c == '-' || c == '_')}",
        invalid("once"), controlled(value <-- once.signal, onInput.mapToValue --> once))).amend(errorFor("once"))
    val batchBox   = Field("Batch name (optional)", "the jobs of this import form a batch; its progress is on the Batches page",
      input(typ := "text", placeholder := f.name, controlled(value <-- batchName.signal, onInput.mapToValue --> batchName)))
    val thenBox    = Field.group("When all are done, run (optional)",
      cls("invalid") <-- error.signal.map(_.exists(_._1 == "then")),
      div(cls := "two",
        Field.choice(thenQueue, queueNames, "no queue").amend(aria.label := "Queue of the job to run when all are done",
          invalid("then")),
        Field.choice(thenRun, handlerNames, "no handler").amend(aria.label := "Handler to run when all are done",
          invalid("then"))),
      small("one job, once every job of the file has ended; its payload gets batch_id, batch_total, batch_succeeded and batch_failed"),
      errorFor("then"))
    val boxes = Map("queue" -> queueBox, "handler" -> handlerBox, "when" -> whenBox, "spread" -> spreadBox, "once" -> onceBox,
      "then" -> thenBox)

    def focus(part: String): Unit =
      boxes.get(part).foreach(box => Option(box.ref.querySelector("input, select, textarea"))
        .foreach(_.asInstanceOf[dom.HTMLElement].focus()))

    val count = s"${thousands(rows)} ${if rows == 1 then "job" else "jobs"}"
    form(
      cls := "card form import-form",
      onSubmit.preventDefault --> { _ =>
        request() match
          case Left((part, text)) => error.set(Some(part -> text)); focus(part)
          case Right(_)           => confirming.set(true)
      },
      onInput --> (_ => { error.set(None); confirming.set(false) }),
      onChange --> (_ => { error.set(None); confirming.set(false) }),
      h2("Enqueue the jobs"),
      div(cls := "two", queueBox, handlerBox),
      Field("Key column (optional)", "jobs with the same value in this column run one after another, in order",
        select(
          onChange.mapToValue --> keyColumn,
          option(value := "", "no key column"),
          f.overview.columns.map(c => option(value := c.name, c.name)),
          value <-- keyColumn.signal
        )),
      whenBox,
      div(cls := "two", spreadBox, onceBox),
      batchBox,
      thenBox,
      p(cls := "import-summary", role := "status", child.text <-- summary),
      child <-- confirming.signal.combineWith(working.signal).map { (sure, busy) =>
        if !sure then
          div(cls := "form-end", button(typ := "submit", cls := "button primary", s"Enqueue $count"), errorFor(""))
        else
          div(cls := "bk-callout warn confirm-box", role := "alert",
            div(
              strong(s"Enqueue $count now?"),
              p(cls := "small", "They start as described above. To take them back later, stop or delete them in the jobs list."),
              div(cls := "actions",
                button(typ := "button", cls := "button primary", disabled := busy,
                  if busy then "Enqueueing..." else s"Yes, enqueue $count", onClick.mapToUnit --> sends),
                button(typ := "button", cls := "button", disabled := busy, "Cancel",
                  onClick --> (_ => confirming.set(false)))),
              errorFor("")))
      },
      sends.events.flatMapSwitch { _ =>
        request() match
          case Left(e) => EventStream.fromValue(Left(e))
          case Right(req) =>
            working.set(true)
            ServerApi.bulkEnqueue(req).map(_.left.map("" -> _).map(_ -> req.queue))
      } --> { reply =>
        working.set(false)
        reply match
          case Left((part, text)) =>
            error.set(Some(part -> text))
            if part.nonEmpty then { confirming.set(false); focus(part) }
          case Right((r, q)) =>
            confirming.set(false)
            done.set(Some(r -> q))
            Toast.ok(s"Enqueued ${thousands(r.enqueued)} ${if r.enqueued == 1 then "job" else "jobs"} into $q.")
      }
    )

  // ---- The result ----------------------------------------------------------------------

  private def resultCard(r: BulkResult, queue: String): HtmlElement =
    div(
      cls := "bk-done import-done", role := "status",
      div(cls := "bk-done-head",
        div(
          strong(s"Enqueued ${thousands(r.enqueued)} ${if r.enqueued == 1 then "job" else "jobs"}"),
          Option.when(r.existing > 0)(span(cls := "small",
            s"${thousands(r.existing)} ${if r.existing == 1 then "row already had a job and was" else "rows already had a job and were"} skipped")))),
      Option.when(r.firstRunAt.isDefined || r.lastRunAt.isDefined)(
        div(cls := "bk-stats",
          r.firstRunAt.map(t => stat(Format.stamp(t), "first runs at")),
          r.lastRunAt.map(t => stat(Format.stamp(t), "last runs at")))),
      div(cls := "actions",
        r.batchId.map(id => Router.link(Page.Batch(id), cls := "button primary", "Follow the batch")),
        Router.link(Page.Jobs(queue = queue), cls := "button", s"See the jobs of $queue"),
        r.firstId.map(id => Router.link(Page.JobDetail(id), cls := "button", s"Open the first job (${Format.shortId(id)})")))
    )

  // ---- Small pieces --------------------------------------------------------------------

  private def stat(value: String, caption: String): HtmlElement =
    div(cls := "bk-stat", strong(value), span(caption))

  private def cut(text: String, n: Int): String = if text.length <= n then text else text.take(n - 3) + "..."

  /** 2000 -> "2,000". */
  def thousands(n: Int): String =
    val digits = math.abs(n).toString
    val grouped = digits.reverse.grouped(3).mkString(",").reverse
    if n < 0 then "-" + grouped else grouped
