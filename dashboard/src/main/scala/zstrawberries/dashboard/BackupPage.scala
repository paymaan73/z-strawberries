// Backup and restore. Download: the whole server or one queue as a JSON file (every job
// with its timeline and side effects, and for the whole server the topics). Restore: pick
// a backup file, see what is in it, choose the whole backup or one of its queues, confirm;
// the server (or the queue) is then exactly as it was when the backup was made.
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.*

object BackupPage:
  private val everything = ""

  def view: HtmlElement =
    val queues = ServerApi.queues.map(_.getOrElse(Nil)).startWith(Nil)
    div(
      cls := "backup-page",
      div(cls := "page-head", div(
        h1("Backup"),
        p(cls := "lead", "Save the whole state, or one queue, as a file. Restoring it makes the server ",
          "(or the queue) exactly as it was: every job with its status, payload, attempts, saved steps, ",
          "timeline and side effects, and the hub topics.")
      )),
      div(cls := "backup-grid", download(queues), restore(queues))
    )

  // ---- Download ------------------------------------------------------------------------

  private def download(queues: Signal[List[QueueInfo]]): HtmlElement =
    val scope   = Var(everything)
    val working = Var(false)
    val clicks  = EventBus[Unit]()
    div(
      cls := "card panel",
      h2("Download a backup"),
      p(cls := "muted small", "Running jobs are saved as running: after a restore they run again from ",
        "their last saved step. Nothing on the server changes."),
      div(cls := "field",
        span(cls := "field-caption", "What"),
        select(
          controlled(value <-- scope.signal, onChange.mapToValue --> scope),
          children <-- queues.map(qs =>
            option(value := everything, s"Everything: all queues and topics (${qs.map(jobsOf).sum} jobs)") ::
              qs.map(q => option(value := q.config.name, s"Queue ${q.config.name} (${jobsOf(q)} jobs)")))
        )),
      button(cls := "button primary", disabled <-- working.signal,
        child.text <-- working.signal.map(if _ then "Preparing..." else "Download backup"),
        onClick.mapToUnit --> clicks),
      clicks.events.tapEach(_ => working.set(true))
        .flatMapSwitch(_ => ServerApi.backupText(Option(scope.now()).filter(_.nonEmpty))) --> { reply =>
          working.set(false)
          reply.flatMap(text => text.fromJson[Backup].map(text -> _)) match
            case Left(error) => Toast.error(error)
            case Right((text, b)) =>
              save(fileName(b), text)
              Toast.ok(s"Backup saved: ${summary(b)} (${Format.bytes(text.length.toLong)})")
        }
    )

  private def jobsOf(q: QueueInfo): Int = q.counts.values.sum

  private def save(name: String, text: String): Unit =
    val blob = new dom.Blob(js.Array(text), new dom.BlobPropertyBag { `type` = "application/json" })
    val url  = dom.URL.createObjectURL(blob)
    val link = dom.document.createElement("a").asInstanceOf[dom.HTMLAnchorElement]
    link.href = url
    link.setAttribute("download", name)
    dom.document.body.appendChild(link)
    link.click()
    dom.document.body.removeChild(link)
    js.timers.setTimeout(1000)(dom.URL.revokeObjectURL(url))

  private def fileName(b: Backup): String =
    val d   = new js.Date(b.createdAt.toDouble)
    def two(n: Double) = f"${n.toInt}%02d"
    val at  = s"${d.getFullYear().toInt}-${two(d.getMonth() + 1)}-${two(d.getDate())}-${two(d.getHours())}${two(d.getMinutes())}"
    s"z-strawberries-backup-${b.queue.getOrElse("all")}-$at.json"

  private def summary(b: Backup): String =
    s"${b.queue.fold("everything")(q => s"queue $q")}, ${Format.plural(b.jobs.size, "job")}" +
      b.topics.fold("")(t => s", ${Format.plural(t.size, "topic")}")

  // ---- Restore -------------------------------------------------------------------------

  private final case class Picked(name: String, size: Long, text: String, backup: Backup)

  private def restore(queues: Signal[List[QueueInfo]]): HtmlElement =
    val picked  = Var(Option.empty[Picked])
    val problem = Var(Option.empty[String])
    val scope   = Var(everything)
    val working = Var(false)
    val done    = Var(Option.empty[RestoreResult])
    val clicks  = EventBus[Unit]()

    def read(file: dom.File): Unit =
      val reader = new dom.FileReader()
      reader.onload = _ =>
        val text = reader.result.asInstanceOf[String]
        text.fromJson[Backup] match
          case Right(b) =>
            picked.set(Some(Picked(file.name, file.size.toLong, text, b))); problem.set(None)
            scope.set(b.queue.getOrElse(everything)); done.set(None)
          case Left(error) =>
            picked.set(None); problem.set(Some(s"${file.name} is not a z-strawberries backup ($error)"))
      reader.readAsText(file)

    div(
      cls := "card panel",
      h2("Restore a backup"),
      p(cls := "muted small", "The jobs there now are removed (running ones are interrupted, their ",
        "side effects stay) and the backup's jobs come back. Unfinished ones go on by themselves."),
      label(
        cls := "dropzone",
        input(typ := "file", accept := ".json,application/json",
          onChange --> { e =>
            val files = e.target.asInstanceOf[dom.HTMLInputElement].files
            if files.length > 0 then read(files(0))
          }),
        onDragOver.preventDefault --> (_ => ()),
        onDrop.preventDefault --> { e =>
          val files = e.dataTransfer.files
          if files.length > 0 then read(files(0))
        },
        child <-- picked.signal.map {
          case None    => span(strong("Choose a backup file"), " or drop it here")
          case Some(p) => span(strong(p.name), s" (${Format.bytes(p.size)})  choose another")
        }
      ),
      child.maybe <-- problem.signal.map(_.map(text => p(cls := "message error block", text))),
      child.maybe <-- picked.signal.map(_.map(p => preview(p.backup, scope))),
      child.maybe <-- picked.signal.combineWith(scope.signal, working.signal).map { (p, s, busy) =>
        p.map(_ =>
          button(cls := "button danger", disabled := busy,
            if busy then "Restoring..." else s"Restore ${if s == everything then "everything" else s"queue $s"}",
            onClick.mapToUnit --> clicks))
      },
      child.maybe <-- done.signal.map(_.map(r =>
        div(cls := "message ok block", strong("Restored. "), r.message,
          s" (${r.removed} jobs removed, ${r.events} events, ${r.sideEffects} side effects" +
            r.topics.fold("")(t => s", $t topics") + ")."))),
      clicks.events
        .filter { _ =>
          val s = if scope.now() == everything then "the WHOLE server" else s"queue ${scope.now()}"
          dom.window.confirm(s"Restore $s from this backup?\n\nEvery job there now is removed and running " +
            "jobs are interrupted. This can not be undone (download a backup first to keep the current state).")
        }
        .tapEach(_ => working.set(true))
        .flatMapSwitch(_ => ServerApi.restore(picked.now().get.text, Option(scope.now()).filter(_.nonEmpty))) --> { reply =>
          working.set(false)
          reply match
            case Left(error) => Toast.error(error)
            case Right(r)    => done.set(Some(r)); Toast.ok(r.message)
        }
    )

  private def preview(b: Backup, scope: Var[String]): HtmlElement =
    val byStatus = b.jobs.groupBy(_.status).toList.sortBy(_._1.ordinal)
    val inQueues = b.jobs.groupBy(_.queue).toList.sortBy(_._1)
    div(
      cls := "backup-preview",
      dl(
        cls := "facts",
        dt("made"), dd(Format.dateTime(b.createdAt)),
        dt("of"), dd(b.queue.fold("the whole server")(q => s"queue $q")),
        dt("version"), dd(b.version),
        dt("jobs"), dd(
          if b.jobs.isEmpty then span("none")
          else span(byStatus.map((s, l) => span(cls := "status-count", Badge.status(s), s" ${l.size}")))),
        dt("history"), dd(s"${Format.plural(b.timeline.size, "event")}, ${Format.plural(b.sideEffects.size, "side effect")}"),
        b.topics.map(t => List(dt("topics"), dd(if t.isEmpty then "none" else t.map(_.name).mkString(", ")))).getOrElse(Nil)
      ),
      Option.when(b.queue.isEmpty && inQueues.nonEmpty)(
        div(cls := "field",
          span(cls := "field-caption", "Restore"),
          select(
            controlled(value <-- scope.signal, onChange.mapToValue --> scope),
            option(value := everything, "Everything in the backup: all queues and topics") ::
              inQueues.map((q, l) => option(value := q, s"Only queue $q (${l.size} jobs; other queues stay as they are)"))
          )))
    )
