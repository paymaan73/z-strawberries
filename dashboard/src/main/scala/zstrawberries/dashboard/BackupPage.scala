// Backup and restore.
//
// Create: pick what to save (everything, or one queue, shown as tiles with their job
// counts), see what the file will contain and download it. Backups downloaded in this
// browser are listed (only their summary is kept, never the file).
//
// Restore: drop a backup file, see what is in it (jobs by status, history, topics), choose
// all of it or one of its queues, read what the restore will do to the server now, tick
// that you understand, restore. The server (or the queue) is then exactly as in the backup.
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*
import zstrawberries.model.*

object BackupPage:
  private val everything = ""
  private val statusOrder = JobStatus.values.toList.map(_.toString)

  def view: HtmlElement =
    val reloads = EventBus[Unit]()
    val queues  = EventStream.merge(EventStream.unit(), reloads.events, EventStream.periodic(10000).mapToUnit)
      .flatMapSwitch(_ => ServerApi.queues).map(_.getOrElse(Nil)).startWith(Nil)
    val topics  = ServerApi.topics.map(_.map(_.size).getOrElse(0)).startWith(0)
    div(
      cls := "backup-page",
      div(
        cls := "backup-head",
        div(
          h1("Backup and restore"),
          p(cls := "lead", "Save the whole state, or one queue, as one file. Restoring it makes the server ",
            "exactly as it was, down to every job's timeline, side effects and saved steps.")
        ),
        child <-- queues.combineWith(topics).map((qs, ts) =>
          div(cls := "server-now",
            span(cls := "dot"),
            div(strong("On the server now"),
              span(s"${Format.plural(qs.map(jobsOf).sum, "job")} in ${Format.plural(qs.size, "queue")}, ${Format.plural(ts, "topic")}"))))
      ),
      Create.view(queues, topics),
      Restore.view(queues, reloads.writer),
      OffsiteSection.view
    )

  private def jobsOf(q: QueueInfo): Int = q.counts.values.sum

  // ---- shared pieces -------------------------------------------------------------------

  private def icon(path: String): SvgElement =
    svg.svg(
      svg.viewBox := "0 0 24 24", svg.width := "22", svg.height := "22", svg.fill := "none",
      svg.stroke := "currentColor", svg.strokeWidth := "2", svg.strokeLineCap := "round", svg.strokeLineJoin := "round",
      svg.path(svg.d := path)
    )

  private val downloadIcon = "M12 3v12m0 0l-5-5m5 5l5-5M4 17v2a2 2 0 002 2h12a2 2 0 002-2v-2"
  private val uploadIcon   = "M12 21V9m0 0l-5 5m5-5l5 5M4 7V5a2 2 0 012-2h12a2 2 0 012 2v2"
  private val fileIcon     = "M14 3H7a2 2 0 00-2 2v14a2 2 0 002 2h10a2 2 0 002-2V8l-5-5zM14 3v5h5M9 13h6M9 17h6"
  private val checkIcon    = "M20 6L9 17l-5-5"
  private val warnIcon     = "M12 9v4m0 4h.01M10.3 3.9L1.8 18a2 2 0 001.7 3h17a2 2 0 001.7-3L13.7 3.9a2 2 0 00-3.4 0z"

  private def sectionHead(iconPath: String, title: String, text: String): HtmlElement =
    div(cls := "bk-section-head",
      div(cls := "bk-icon", icon(iconPath)),
      div(h2(title), p(cls := "muted small", text)))

  /** One bar, a part per status, in the status colors. */
  private def statusBar(counts: Map[String, Int]): HtmlElement =
    val total = counts.values.sum.max(1)
    val parts = statusOrder.flatMap(s => counts.get(s).filter(_ > 0).map(s -> _))
    div(
      div(cls := "bk-bar",
        parts.map((s, n) => div(cls := s"bk-bar-part status-${s.toLowerCase}", title := s"$s: $n",
          width := s"${n * 100.0 / total}%"))),
      div(cls := "bk-legend",
        parts.map((s, n) => span(cls := s"bk-legend-item status-${s.toLowerCase}", span(cls := "bk-swatch"), s"$s ", strong(n.toString))))
    )

  private def stat(value: String, caption: String): HtmlElement =
    div(cls := "bk-stat", strong(value), span(caption))

  private def scopeName(q: String): String = if q == everything then "everything" else s"queue $q"

  // ---- Create --------------------------------------------------------------------------

  private final case class Saved(at: Long, scope: String, jobs: Int, topics: Int, bytes: Long) derives JsonCodec

  private object Create:
    private val storeKey = "zs-backups"
    private val saved: Var[List[Saved]] = Var(
      Option(dom.window.localStorage.getItem(storeKey)).flatMap(_.fromJson[List[Saved]].toOption).getOrElse(Nil))

    def view(queues: Signal[List[QueueInfo]], topics: Signal[Int]): HtmlElement =
      val scope   = Var(everything)
      val working = Var(false)
      val clicks  = EventBus[Unit]()
      sectionTag(
        cls := "card bk-card",
        sectionHead(downloadIcon, "Create a backup",
          "Choose what to save. Running jobs are saved as running and go on from their last saved step " +
            "after a restore. Nothing on the server changes."),
        div(
          cls := "bk-create",
          div(
            cls := "bk-scopes",
            children <-- queues.combineWith(topics).map { (qs, ts) =>
              scopeTile(scope, everything, "Everything", s"${Format.plural(qs.size, "queue")} and ${Format.plural(ts, "topic")}",
                qs.flatMap(_.counts).groupMapReduce(_._1)(_._2)(_ + _)) ::
                qs.sortBy(_.config.name).map(q => scopeTile(scope, q.config.name, q.config.name, state(q), q.counts))
            }
          ),
          asideTag(
            cls := "bk-summary",
            h3("This backup will contain"),
            child <-- queues.combineWith(topics, scope.signal).map { (qs, ts, s) =>
              val chosen = qs.filter(q => s == everything || q.config.name == s)
              val counts = chosen.flatMap(_.counts).groupMapReduce(_._1)(_._2)(_ + _)
              val open   = counts.view.filterKeys(k => !JobStatus.valueOf(k).isFinished).values.sum
              div(
                div(cls := "bk-stats",
                  stat(counts.values.sum.toString, if counts.values.sum == 1 then "job" else "jobs"),
                  stat(open.toString, "unfinished"),
                  stat(if s == everything then ts.toString else "-", if s == everything && ts == 1 then "topic" else "topics")),
                ul(cls := "bk-list",
                  li("every job's payload, attempts, retry rules and saved steps"),
                  li("timelines and side effects"),
                  li(if s == everything then "hub topics and their subscribers" else "no topics (a queue backup)"))
              )
            },
            p(cls := "bk-filename", code(child.text <-- scope.signal.map(s => s"z-strawberries-backup-${if s == everything then "all" else s}-<time>.json"))),
            button(cls := "button primary bk-wide", disabled <-- working.signal,
              icon(downloadIcon),
              child.text <-- working.signal.combineWith(scope.signal).map((w, s) => if w then "Preparing..." else s"Download ${scopeName(s)}"),
              onClick.mapToUnit --> clicks)
          )
        ),
        child.maybe <-- saved.signal.map(list => Option.when(list.nonEmpty)(history(list))),
        clicks.events.tapEach(_ => working.set(true))
          .flatMapSwitch(_ => ServerApi.backupText(Option(scope.now()).filter(_.nonEmpty))) --> { reply =>
            working.set(false)
            reply.flatMap(text => text.fromJson[Backup].map(text -> _)) match
              case Left(error) => Toast.error(s"The backup could not be made: $error")
              case Right((text, b)) =>
                download(fileName(b), text)
                val note = Saved(b.createdAt, b.queue.getOrElse(everything), b.jobs.size, b.topics.fold(0)(_.size), text.length.toLong)
                saved.update(l => (note :: l).take(5))
                dom.window.localStorage.setItem(storeKey, saved.now().toJson)
                Toast.ok(s"Backup of ${scopeName(note.scope)} saved: ${Format.plural(note.jobs, "job")}, ${Format.bytes(note.bytes)}")
          }
      )

    // A few words on the queue's state now, under its count.
    private def state(q: QueueInfo): String =
      val open   = q.counts.view.filterKeys(k => !JobStatus.valueOf(k).isFinished).values.sum
      val failed = q.counts.getOrElse("Failed", 0)
      if q.running > 0 then s"${q.running} running now"
      else if q.counts.isEmpty then "empty"
      else if open > 0 then s"$open unfinished"
      else if failed > 0 then s"all finished, $failed failed"
      else "all finished"

    private def scopeTile(scope: Var[String], value: String, title: String, sub: String, counts: Map[String, Int]): HtmlElement =
      val jobs = counts.values.sum
      button(
        typ := "button",
        cls := "bk-scope",
        cls("everything") := value == everything,
        cls("selected") <-- scope.signal.map(_ == value),
        onClick --> (_ => scope.set(value)),
        div(cls := "bk-scope-top",
          strong(title),
          span(cls := "bk-check", icon(checkIcon))),
        div(cls := "bk-scope-count", strong(jobs.toString), span(if jobs == 1 then " job" else " jobs")),
        div(cls := "bk-mini-bar", statusOrder.flatMap(s => counts.get(s).filter(_ > 0).map(n =>
          div(cls := s"bk-bar-part status-${s.toLowerCase}", width := s"${n * 100.0 / jobs.max(1)}%")))),
        span(cls := "muted small", sub)
      )

    private def history(list: List[Saved]): HtmlElement =
      div(
        cls := "bk-history",
        h3("Downloaded in this browser"),
        table(
          thead(tr(th("When"), th("What"), th("Jobs"), th("Topics"), th("Size"))),
          tbody(list.map(s => tr(
            td(Format.dateTime(s.at)), td(scopeName(s.scope)), td(s.jobs.toString),
            td(if s.scope == everything then s.topics.toString else "-"), td(Format.bytes(s.bytes)))))
        ),
        p(cls := "muted small", "Only this list is kept in the browser; the files are where your browser saved them.")
      )

    private def download(name: String, text: String): Unit =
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
      val d = new js.Date(b.createdAt.toDouble)
      def two(n: Double) = f"${n.toInt}%02d"
      val at = s"${d.getFullYear().toInt}-${two(d.getMonth() + 1)}-${two(d.getDate())}-${two(d.getHours())}${two(d.getMinutes())}"
      s"z-strawberries-backup-${b.queue.getOrElse("all")}-$at.json"

  // ---- Restore -------------------------------------------------------------------------

  private final case class Picked(name: String, size: Long, text: String, backup: Backup)

  private object Restore:
    def view(queues: Signal[List[QueueInfo]], reload: Observer[Unit]): HtmlElement =
      val picked  = Var(Option.empty[Picked])
      val problem = Var(Option.empty[String])
      val scope   = Var(everything)
      val agreed  = Var(false)
      val working = Var(false)
      val done    = Var(Option.empty[RestoreResult])
      val clicks  = EventBus[Unit]()
      val drag    = Var(false)

      def read(file: dom.File): Unit =
        val reader = new dom.FileReader()
        reader.onload = _ =>
          val text = reader.result.asInstanceOf[String]
          text.fromJson[Backup] match
            case Right(b) =>
              picked.set(Some(Picked(file.name, file.size.toLong, text, b))); problem.set(None)
              scope.set(b.queue.getOrElse(everything)); agreed.set(false); done.set(None)
            case Left(_) =>
              picked.set(None)
              problem.set(Some(s"${file.name} is not a z-strawberries backup. Use a file from Create a backup, " +
                "z-strawberries backup or GET /backup."))
        reader.readAsText(file)

      val chooser = input(typ := "file", accept := ".json,application/json", cls := "bk-file-input",
        onChange --> { e =>
          val el = e.target.asInstanceOf[dom.HTMLInputElement]
          if el.files.length > 0 then read(el.files(0))
          el.value = ""
        })

      sectionTag(
        cls := "card bk-card",
        sectionHead(uploadIcon, "Restore from a backup",
          "The server, or one queue, becomes exactly as in the backup. Unfinished jobs go on by themselves."),
        chooser,
        child <-- picked.signal.map {
          case None =>
            // A real button, so the keyboard (Enter or Space) and screen readers can open
            // the file chooser too.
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
              span(cls := "bk-drop-icon", icon(uploadIcon)),
              strong("Drop a backup file here, or click to choose one"),
              span(cls := "muted small", "a .json file from Create a backup, z-strawberries backup or GET /backup")
            )
          case Some(p) => loaded(p, scope, agreed, working, queues, () => chooser.ref.click())
        },
        child.maybe <-- problem.signal.map(_.map(text => div(cls := "bk-callout error", role := "alert", icon(warnIcon), span(text)))),
        child.maybe <-- done.signal.map(_.map(result)),
        clicks.events
          .tapEach(_ => working.set(true))
          .flatMapSwitch(_ => ServerApi.restore(picked.now().get.text, Option(scope.now()).filter(_.nonEmpty))) --> { reply =>
            working.set(false)
            reply match
              case Left(error) =>
                // Said here as well, so it stays next to the restore after the notice is gone.
                problem.set(Some(s"The restore did not happen: $error"))
                Toast.error(error)
              case Right(r) =>
                problem.set(None)
                done.set(Some(r)); picked.set(None); agreed.set(false); reload.onNext(())
                Toast.ok(r.message)
          },
        child.maybe <-- picked.signal.combineWith(agreed.signal, working.signal, scope.signal).map { (p, ok, busy, s) =>
          p.map(_ =>
            div(cls := "bk-actions",
              label(cls := "bk-agree",
                input(typ := "checkbox", checked <-- agreed.signal,
                  onClick.mapToChecked --> { on => agreed.set(on); problem.set(None) }),
                span(s"I understand that the jobs in ${if s == everything then "every queue" else s"queue $s"} are replaced by the backup")),
              button(cls := "button danger", disabled := !ok || busy, icon(uploadIcon),
                if busy then "Restoring..." else s"Restore ${scopeName(s)}",
                onClick.mapToUnit --> clicks)))
        },
        h3(cls := "bk-steps-title", "What a restore does"),
        steps
      )

    private def loaded(p: Picked, scope: Var[String], agreed: Var[Boolean], working: Var[Boolean],
        queues: Signal[List[QueueInfo]], choose: () => Unit): HtmlElement =
      val b       = p.backup
      val counts  = b.jobs.groupBy(_.status.toString).view.mapValues(_.size).toMap
      val open    = b.jobs.count(!_.status.isFinished)
      val inQueue = b.jobs.groupBy(_.queue)
      div(
        cls := "bk-loaded",
        div(cls := "bk-file",
          div(cls := "bk-file-icon", icon(fileIcon)),
          div(cls := "bk-file-text",
            strong(p.name),
            span(cls := "muted small",
              s"${Format.bytes(p.size)}  -  made ${Format.dateTime(b.createdAt)}  -  version ${b.version}  -  ",
              b.queue.fold("the whole server")(q => s"queue $q"))),
          button(typ := "button", cls := "button bk-another", "Choose another", onClick --> (_ => choose()))),
        div(cls := "bk-stats five",
          stat(b.jobs.size.toString, "jobs"),
          stat(open.toString, "unfinished"),
          stat(b.timeline.size.toString, "events"),
          stat(b.sideEffects.size.toString, "side effects"),
          stat(b.topics.fold("-")(_.size.toString), "topics")),
        statusBar(counts),
        h3("What to restore"),
        table(
          cls := "bk-choose",
          thead(tr(th(span(cls := "sr-only", "Choose")), th("Queue"), th("In the backup"), th("On the server now"), th("Change"))),
          tbody(
            children <-- queues.map { now =>
              val byName = now.map(q => q.config.name -> q).toMap
              val rows   = Option.when(b.queue.isEmpty)(everything).toList ++ inQueue.keys.toList.sorted
              rows.map { value =>
                val name     = if value == everything then "everything" else s"queue $value"
                val inBackup = if value == everything then b.jobs.size else inQueue(value).size
                val nowJobs  = if value == everything then now.map(jobsOf).sum else byName.get(value).fold(0)(jobsOf)
                val running  = if value == everything then now.map(_.running).sum else byName.get(value).fold(0)(_.running)
                tr(
                  cls("selected") <-- scope.signal.map(_ == value),
                  onClick --> (_ => { scope.set(value); agreed.set(false) }),
                  td(input(typ := "radio", nameAttr := "bk-scope", aria.label := s"Restore $name",
                    checked <-- scope.signal.map(_ == value))),
                  td(if value == everything then strong("Everything", span(cls := "muted small",
                    if b.topics.isDefined then " all queues and topics" else "")) else code(value)),
                  td(inBackup.toString),
                  td(nowJobs.toString, Option.when(running > 0)(span(cls := "badge status-running", s"$running running"))),
                  td(change(inBackup - nowJobs))
                )
              }
            }
          )
        ),
        child <-- queues.combineWith(scope.signal).map((now, s) => impact(b, s, now))
      )

    private def change(diff: Int): HtmlElement =
      if diff == 0 then span(cls := "muted", "same number of jobs")
      else if diff > 0 then span(cls := "bk-diff up", s"+${Format.plural(diff, "job")}")
      else span(cls := "bk-diff down", s"-${Format.plural(-diff, "job")}")

    // What the restore will do, in plain words, with the numbers of now.
    private def impact(b: Backup, s: String, now: List[QueueInfo]): HtmlElement =
      val part    = b.jobs.filter(j => s == everything || j.queue == s)
      val here    = now.filter(q => s == everything || q.config.name == s)
      val removed = here.map(jobsOf).sum
      val running = here.map(_.running).sum
      val again   = part.count(j => j.status == JobStatus.Enqueued || j.status == JobStatus.Running)
      val later   = part.count(_.status == JobStatus.Scheduled)
      div(
        cls := "bk-callout warn",
        icon(warnIcon),
        div(
          strong(s"Restoring ${scopeName(s)} will:"),
          ul(
            li(s"remove the ${Format.plural(removed, "job")} there now" +
              (if running > 0 then s", interrupting ${running} running (their side effects stay)" else "")),
            li(s"bring back ${Format.plural(part.size, "job")} as they were, with their timelines and side effects"),
            li(s"run $again again (running ones go on after their last saved step) and schedule $later for their time"),
            if s == everything then li(b.topics.fold("keep the topics as they are")(t => s"replace the topics with the backup's ${t.size}"))
            else li("leave the other queues and the topics as they are")
          ),
          span(cls := "small", "This can not be undone. To keep the state of now, create a backup first.")
        )
      )

    private def result(r: RestoreResult): HtmlElement =
      div(
        cls := "bk-done",
        div(cls := "bk-done-head",
          div(cls := "bk-icon ok", icon(checkIcon)),
          div(strong("Restored"), span(cls := "muted small", r.message))),
        div(cls := "bk-stats five",
          stat(r.jobs.toString, "jobs restored"),
          stat(r.removed.toString, "removed"),
          stat(r.enqueued.toString, "running again"),
          stat(r.scheduled.toString, "scheduled"),
          stat(r.topics.fold("-")(_.toString), "topics")),
        Router.link(Page.Jobs(queue = r.queue.getOrElse("")), cls := "button", "See the jobs")
      )

  // ---- How it works --------------------------------------------------------------------

  private def steps: HtmlElement =
    div(
      cls := "bk-steps",
      step("1", "What goes", "Waiting jobs leave their lanes, scheduled ones stop waiting, running ones are interrupted; then all are deleted."),
      step("2", "What comes back", "The backup's jobs with their status, payload, attempts, saved steps, idempotency keys, timelines and side effects."),
      step("3", "What goes on", "Unfinished jobs run again as after a restart: running ones after their last saved step, scheduled ones at their time.")
    )

  private def step(n: String, title: String, text: String): HtmlElement =
    div(cls := "bk-step", span(cls := "bk-step-n", n), div(strong(title), p(cls := "muted small", text)))
