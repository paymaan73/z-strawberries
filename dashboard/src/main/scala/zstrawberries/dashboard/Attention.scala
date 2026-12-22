// "Needs attention" on the Overview: what a person should look at now, the most serious
// first, each with the way to act on it. It gathers what other pages show: failed and stuck
// jobs, paused queues and queues that can not keep up (GET /queues), open circuits
// (GET /circuits), alerts that fire (GET /alerts/incidents?open=true), payload drift
// (GET /schemas) and a disk or heap that is nearly full (GET /system). A call the person may
// not make (a viewer without a role in a page) or that fails just adds nothing.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object Attention:
  enum Level:
    case Critical, Warning, Info

  enum Action:
    case Open(page: Page, text: String)
    case Scroll(id: String, text: String)
    case Resume(queue: String)

  final case class Concern(key: String, level: Level, title: String, detail: String, action: Option[Action])

  final case class Sources(
      queues: Option[List[QueueInfo]],
      system: Option[SystemInfo],
      circuits: Option[CircuitOverview],
      incidents: Option[List[Incident]],
      schemas: Option[List[SchemaSummary]]
  )

  def concerns(src: Sources): List[Concern] =
    val qs = src.queues.getOrElse(Nil)
    val failed = qs.map(_.counts.getOrElse("Failed", 0)).sum
    val stuck = qs.map(_.stuck).sum
    val paused = qs.filter(_.paused)
    val open = src.circuits.toList.flatMap(_.circuits).filter(_.state != CircuitState.Closed)
    val firing = src.incidents.getOrElse(Nil).filter(i => i.open && i.ackedAt.isEmpty)
    val drifting = src.schemas.getOrElse(Nil).filter(_.drifting > 0)
    List(
      // Alerts that fire, the most severe first.
      Option.when(firing.nonEmpty) {
        val worst = firing.map(_.severity).maxBy(_.ordinal)
        Concern("alerts", if worst == Severity.Critical then Level.Critical else Level.Warning,
          if firing.size == 1 then "1 alert is firing" else s"${firing.size} alerts are firing",
          firing.take(2).map(_.title).mkString("; ") + (if firing.size > 2 then "; ..." else ""),
          Some(Action.Open(Page.Alerts, "Open alerts")))
      },
      Option.when(open.nonEmpty) {
        val held = open.map(_.held).sum
        Concern("circuits", Level.Critical,
          if open.size == 1 then s"Circuit open for ${open.head.host}"
          else s"${open.size} circuits are open",
          (if open.size > 1 then open.map(_.host).take(3).mkString(", ") + ". " else "") +
            (if held > 0 then s"${Format.plural(held, "job")} held until the host answers again."
             else "Jobs that call it are held until it answers again."),
          Some(Action.Open(Page.Circuits, "Open circuits")))
      },
      diskConcern(src.system),
      Option.when(failed > 0)(Concern("failed", Level.Warning,
        s"${Format.plural(failed, "job")} failed",
        "They will not run again by themselves: retry, replay or remove them.",
        Some(Action.Open(Page.Jobs(status = "Failed"), "Review failed jobs")))),
      Option.when(stuck > 0)(Concern("stuck", Level.Warning,
        if stuck == 1 then "1 job is stuck" else s"$stuck jobs are stuck",
        "No activity for longer than the limit of their queue. Stop it, or kill it if it does not respond.",
        Some(Action.Open(Page.Busy, "See running jobs")))),
      Option.when(drifting.nonEmpty)(Concern("drift", Level.Warning,
        if drifting.size == 1 then s"Payload of ${drifting.head.handler} changed"
        else s"Payloads of ${drifting.size} handlers changed",
        { val n = drifting.map(_.drifting).sum
          s"${Format.plural(n, "field")} ${if n == 1 then "differs" else "differ"} from the learned schema in the newest payloads." },
        Some(Action.Open(
          if drifting.size == 1 then Page.SchemaDetail(drifting.head.handler) else Page.Schemas,
          "Compare with the schema")))),
      heapConcern(src.system)
    ).flatten ++
      // Paused queues: one line each, with the button to resume.
      paused.map(q => Concern(s"paused-${q.config.name}", Level.Info,
        s"Queue ${q.config.name} is paused",
        (if q.waiting > 0 then s"${Format.plural(q.waiting, "job")} waiting; " else "") +
          "none of its jobs starts until it is resumed" +
          q.pausedSince.fold("")(t => s" (paused ${Format.ago(t, scala.scalajs.js.Date.now().toLong)})") + ".",
        Some(Action.Resume(q.config.name)))) ++
      // Queues whose workers can not keep up.
      qs.filterNot(_.paused).flatMap(q => q.saturation.flatMap(_.hint).map(hint =>
        Concern(s"busy-${q.config.name}", Level.Info, s"Queue ${q.config.name} can not keep up", hint,
          Some(Action.Open(Page.Jobs(queue = q.config.name), "Open queue")))))

  private def diskConcern(system: Option[SystemInfo]): Option[Concern] =
    system.filter(_.diskTotal > 0).flatMap { s =>
      val used = 1 - s.diskFree.toDouble / s.diskTotal
      Option.when(used >= 0.85)(Concern("disk", if used >= 0.95 then Level.Critical else Level.Warning,
        if used >= 0.95 then "Disk almost full" else "Disk filling up",
        s"${Format.percent(used)} of the ${Format.bytes(s.diskTotal)} disk is used, " +
          s"${Format.bytes(s.diskFree)} free. The job log (${Format.bytes(s.dataBytes)}) needs room: " +
          "when the disk is full, new jobs can not be stored.",
        Some(Action.Scroll("resources", "See storage"))))
    }

  private def heapConcern(system: Option[SystemInfo]): Option[Concern] =
    system.filter(_.heapMax > 0).flatMap { s =>
      val used = s.heapUsed.toDouble / s.heapMax
      Option.when(used >= 0.9)(Concern("heap", Level.Warning, "Memory nearly used up",
        s"The server uses ${Format.bytes(s.heapUsed)} of its ${Format.bytes(s.heapMax)} heap.",
        Some(Action.Scroll("resources", "See memory"))))
    }

  def view(sources: Signal[Sources]): HtmlElement =
    val list = sources.map(src =>
      concerns(src).sortBy(_.level.ordinal))
    val ready = sources.map(_.queues.isDefined)
    htmlTag("section")(
      cls := "attention",
      aria.label := "Needs attention",
      child <-- list.map(_.isEmpty).combineWith(ready).distinct.map {
        case (_, false) => emptyNode
        case (true, true) =>
          div(cls := "all-clear", role := "status",
            span(cls := "all-clear-icon", Icons("check-circle")),
            div(strong("All clear"),
              span(cls := "muted", " No failed or stuck jobs, open circuits, firing alerts or payload drift.")))
        case (false, true) =>
          div(
            cls := "card attention-card",
            div(cls := "card-title-row",
              h2(cls := "card-title", "Needs attention"),
              span(cls := "count-badge", text <-- list.map(_.size.toString))),
            ul(cls := "attention-list", children <-- list.split(_.key)((key, first, c) => row(first, c)))
          )
      }
    )

  private def row(first: Concern, c: Signal[Concern]): HtmlElement =
    li(
      cls := "attention-item",
      cls <-- c.map(x => s"level-${x.level.toString.toLowerCase}"),
      span(cls := "attention-icon", child <-- c.map(_.level).distinct.map {
        case Level.Critical => Icons("error")
        case Level.Warning  => Icons("warning")
        case Level.Info     => Icons("info")
      }),
      div(cls := "attention-text",
        strong(text <-- c.map(_.title)),
        span(cls := "muted", text <-- c.map(_.detail))),
      first.action.map(actionView)
    )

  private def actionView(action: Action): HtmlElement =
    action match
      case Action.Open(page, text) =>
        Router.link(page, cls := "button small attention-action", text, Icons("arrow"))
      case Action.Scroll(id, text) =>
        button(typ := "button", cls := "button small attention-action", text,
          onClick --> (_ => Option(dom.document.getElementById(id)).foreach(
            _.asInstanceOf[dom.HTMLElement].scrollIntoView(true))))
      case Action.Resume(queue) =>
        val working = Var(false)
        button(typ := "button", cls := "button small attention-action", disabled <-- working.signal,
          Icons("play"), "Resume",
          onClick --> { _ =>
            working.set(true)
            ServerApi.pauseQueue(queue, false).foreach { reply =>
              working.set(false)
              reply match
                case Left(e)  => Toast.error(e)
                case Right(_) =>
                  Toast.ok(s"Queue $queue resumed.")
                  QueueCard.changed.emit(())
            }(unsafeWindowOwner)
          })
