// The Import page's second way: one stream_import job reads the whole file and hands its
// rows to the app in chunks (docs/stream-imports.md). The file is uploaded with POST /files
// (the bytes sent so far are shown), then a small form names the app's URL, the undo URL,
// the queue and the chunk size, enqueues the job and opens its page. The file is never
// read in the browser, so it may be as large as the server allows.
package zstrawberries.dashboard

import scala.scalajs.js
import scala.scalajs.js.URIUtils.encodeURIComponent
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.*

object StreamImportForm:
  private enum Upload:
    case Idle
    case Sending(name: String, sent: Double, total: Double)
    case Done(file: UploadedFile)
    case Failed(message: String)

  def view(queueAtStart: String): HtmlElement =
    val state = Var[Upload](Upload.Idle)
    div(
      sectionTag(cls := "card bk-card", uploadZone(state)),
      child.maybe <-- state.signal.map {
        case Upload.Done(file) => Some(jobForm(file, queueAtStart))
        case _                 => None
      }
    )

  // ---- The upload ----------------------------------------------------------------------

  private def uploadZone(state: Var[Upload]): HtmlElement =
    val chooser = input(typ := "file", accept := ".csv,.jsonl,.ndjson,.txt,text/csv",
      cls := "file-input-hidden", aria.hidden := true, tabIndex := -1,
      onChange --> { e =>
        val el = e.target.asInstanceOf[dom.HTMLInputElement]
        if el.files.length > 0 then send(el.files(0), state)
        el.value = ""
      })
    div(
      chooser,
      child <-- state.signal.map {
        case Upload.Idle | Upload.Failed(_) =>
          button(typ := "button", cls := "bk-drop",
            onClick --> (_ => chooser.ref.click()),
            onDragOver.preventDefault --> (_ => ()),
            onDrop.preventDefault --> { e =>
              val files = e.dataTransfer.files
              if files.length > 0 then send(files(0), state)
            },
            strong("Drop a .csv or .jsonl file here, or click to choose one"),
            span(cls := "muted small", "It is uploaded to the server as it is, of any size up to the " +
              "server's limit; one job then reads it row by row."))
        case Upload.Sending(name, sent, total) =>
          val percent = if total > 0 then (sent * 100 / total).toInt else 0
          div(cls := "bk-file", role := "status",
            div(cls := "bk-file-text",
              strong(s"Uploading $name"),
              span(cls := "muted small",
                s"${Format.bytes(sent.toLong)} of ${Format.bytes(total.toLong)} uploaded ($percent%)")),
            ProgressBar.view(percent))
        case Upload.Done(f) =>
          div(cls := "bk-file",
            div(cls := "bk-file-text",
              strong(f.name),
              span(cls := "muted small", s"${Format.bytes(f.bytes)} uploaded, id ${f.id.take(8)}")),
            button(typ := "button", cls := "button bk-another", "Upload another file",
              onClick --> (_ => chooser.ref.click())))
      },
      child.maybe <-- state.signal.map {
        case Upload.Failed(text) =>
          Some(div(cls := "bk-callout error", role := "alert", strong("The upload did not work. "), span(text)))
        case _ => None
      }
    )

  // XMLHttpRequest, not fetch: only it tells how many bytes went out so far.
  private def send(file: dom.File, state: Var[Upload]): Unit =
    val xhr = new dom.XMLHttpRequest()
    xhr.open("POST", s"/files?name=${encodeURIComponent(file.name)}")
    csrf.foreach(token => xhr.setRequestHeader("X-CSRF-Token", token))
    xhr.upload.onprogress = (e: dom.ProgressEvent) =>
      state.set(Upload.Sending(file.name, e.loaded, if e.lengthComputable then e.total else file.size))
    xhr.onload = _ =>
      if xhr.status == 401 then Auth.needed.set(true)
      if xhr.status >= 200 && xhr.status < 300 then
        xhr.responseText.fromJson[UploadedFile] match
          case Right(f) => state.set(Upload.Done(f)); Toast.ok(s"Uploaded ${f.name}.")
          case Left(e)  => state.set(Upload.Failed(s"Unexpected answer: $e"))
      else state.set(Upload.Failed(message(xhr.status, xhr.responseText)))
    xhr.onerror = _ => state.set(Upload.Failed(Http.offline))
    state.set(Upload.Sending(file.name, 0, file.size))
    xhr.send(file)

  private def csrf: Option[String] =
    dom.document.cookie.split(';').map(_.trim).collectFirst {
      case c if c.startsWith("zs_csrf=") => c.drop("zs_csrf=".length)
    }

  private def message(status: Int, text: String): String =
    text.fromJson[Map[String, String]].toOption.flatMap(_.get("message"))
      .getOrElse(s"The server answered with code $status.").capitalize

  // ---- The job -------------------------------------------------------------------------

  private def jobForm(file: UploadedFile, queueAtStart: String): HtmlElement =
    val url     = Var("")
    val undo    = Var("")
    val queue   = Var(queueAtStart)
    val rows    = Var("500")
    val lower   = file.name.toLowerCase
    val format  = Var(if lower.endsWith(".jsonl") || lower.endsWith(".ndjson") then "jsonl" else "csv")
    val error   = Var(Option.empty[String])
    val working = Var(false)
    val sends   = EventBus[Unit]()
    val queueNames = ServerApi.queueNames.startWith(Nil)
      .map(names => if queueAtStart.nonEmpty then (names :+ queueAtStart).distinct else names)

    def web(text: String) = text.startsWith("http://") || text.startsWith("https://")

    def request(): Either[String, EnqueueRequest] =
      for
        _ <- Either.cond(web(url.now().trim), (), "Type the app's URL, starting with http:// or https://.")
        _ <- Either.cond(undo.now().trim.isEmpty || web(undo.now().trim), (),
               "The undo URL starts with http:// or https://, or stays empty.")
        _ <- Either.cond(queue.now().nonEmpty, (), "Choose a queue.")
        n <- rows.now().trim.toIntOption.filter(n => n >= 1 && n <= 10000)
               .toRight("Rows per chunk is a number from 1 to 10000.")
      yield EnqueueRequest(queue.now(), StreamImports.handler, Map(
        "source"     -> s"upload:${file.id}",
        "url"        -> url.now().trim,
        "format"     -> format.now(),
        "chunk_rows" -> n.toString) ++
        Option(undo.now().trim).filter(_.nonEmpty).map("undo_url" -> _))

    form(
      cls := "card form import-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      onInput --> (_ => error.set(None)),
      h2("Hand the rows to your app"),
      p(cls := "muted small", "One job reads ", strong(file.name),
        " and POSTs its rows to your app in chunks, signed like a webhook call. A Stop sends every " +
          "chunk sent so far to the undo URL, newest first; rows your app rejects can be downloaded " +
          "from the job page."),
      Field("App URL", "each chunk of rows is POSTed here as JSON",
        Field.textBox(url, "https://app.example.com/imports/users")),
      Field("Undo URL (optional)", "on Stop, each chunk sent is POSTed here again, newest first",
        Field.textBox(undo, "https://app.example.com/imports/users/undo")),
      div(cls := "two",
        Field("Queue", "where the job waits for a worker",
          Field.choice(queue, queueNames, "choose a queue")),
        Field("Rows per chunk", "1 to 10000; one call to the app per chunk",
          Field.number(rows, "500"))),
      Field("Format", "CSV with a header row, or one JSON object per line",
        select(
          onChange.mapToValue --> format,
          option(value := "csv", "CSV"),
          option(value := "jsonl", "JSON Lines"),
          value <-- format.signal)),
      child.maybe <-- error.signal.map(_.map(text =>
        span(cls := "message error field-error", role := "alert", text))),
      div(cls := "form-end",
        button(typ := "submit", cls := "button primary", disabled <-- working.signal,
          child.text <-- working.signal.map(busy => if busy then "Enqueueing..." else "Start the import"))),
      sends.events.flatMapSwitch { _ =>
        request() match
          case Left(e)    => EventStream.fromValue(Left(e))
          case Right(req) => working.set(true); ServerApi.enqueue(req)
      } --> { reply =>
        working.set(false)
        reply match
          case Left(text) => error.set(Some(text))
          case Right(job) =>
            Toast.ok(s"Import started: job ${Format.shortId(job.id)}.")
            Router.go(Page.JobDetail(job.id))
      }
    )

  // ---- On the job page -----------------------------------------------------------------

  /** A summary of a stream_import job from its checkpoints, with the rejected rows' link. */
  def summary(jobId: String, checkpoints: Map[String, String]): HtmlElement =
    val p        = StreamImports.progress(checkpoints)
    val rejected = checkpoints.contains(StreamImports.rejects)
    val link     = s"/projects/${encodeURIComponent(Project.current)}/jobs/${encodeURIComponent(jobId)}/rejects"
    sectionTag(
      cls := "card stream-import",
      h2("Import"),
      div(cls := "bk-stats four",
        stat(thousands(p.rowsDone), "rows done"),
        stat(thousands(p.chunksDone), if p.chunksDone == 1 then "chunk" else "chunks"),
        stat(thousands(p.rowsRejected), "rejected"),
        stat(p.percent.map(n => s"$n%").orElse(p.bytesRead.map(b => Format.bytes(b)))
          .getOrElse("-"), if p.percent.isDefined then "of the file read" else "read")),
      Option.when(rejected)(div(cls := "actions",
        a(cls := "button", href := link, download := s"rejects-${jobId.take(8)}.csv",
          "Download rejected rows (CSV)"),
        Option.when(p.rowsRejected > 1000)(span(cls := "muted small",
          "the first 1000 are kept; all are counted"))))
    )

  private def thousands(n: Long): String =
    n.toString.reverse.grouped(3).mkString(",").reverse

  private def stat(value: String, caption: String): HtmlElement =
    div(cls := "bk-stat", strong(value), span(caption))
