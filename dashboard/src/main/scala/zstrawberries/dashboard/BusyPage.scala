// Busy: what runs right now, like Sidekiq's Busy tab. Every running job of every project (in
// a cluster, of every node), longest running first, with where it runs, since when, its
// attempt, its newest timeline line and the CPU and memory it used so far. A running job can
// be stopped (its side effects are undone) or interrupted (they are kept). Paused queues are
// listed with a Resume button. Reloads every 2 s, in place: rows are keyed by job id.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object BusyPage:
  /** A job without a new timeline line for this long is marked as quiet. */
  private val quietAfterMs = 60000L

  def view: HtmlElement =
    val project = Var("") // "" = every project
    val again   = EventBus[Unit]()
    val refresh = () =>
      EventStream.merge(EventStream.unit(), EventStream.periodic(2000).mapToUnit, again.events)
    val busy    =
      Refresh.keep(project.signal, refresh)(p => ServerApi.busy(Option(p).filter(_.nonEmpty)))
    val names   =
      ServerApi.org.map(_.toOption.toList.flatMap(_.projects.map(_.name))).startWith(Nil)
    div(
      cls := "busy-page",
      h1("Busy"),
      p(cls := "lead", "The jobs running right now, in every project and on every node, longest " +
        "running first. Updates every 2 seconds."),
      div(cls := "filters", Field("Project", "", Field.choice(project, names, "every project"))),
      child <-- Loaded.live(busy)(report => body(report, again.writer))
    )

  private def body(report: Signal[BusyReport], reload: Observer[Unit]): HtmlElement =
    val jobs    = report.map(_.jobs)
    val cluster = report.map(_.nodes.size > 1).distinct
    div(
      children <-- report.map(_.nodes.filterNot(_.answered)).distinct.map(_.map(n =>
        div(cls := "notice warn", role := "status",
          strong(s"Node ${n.node} did not answer. "),
          "Its running jobs are missing from this list " +
            s"(${n.message.getOrElse("no reason given")}).")
      )),
      child <-- report.map(_.pausedQueues).distinct.map(paused =>
        if paused.isEmpty then emptyNode else pausedNotice(paused, reload)),
      div(
        cls := "tiles busy-tiles",
        tile("running now", jobs.map(_.size.toString)),
        tile("longest running",
          jobs.map(_.headOption.fold("-")(j => Format.span(j.runningMillis)))),
        tile("projects busy", jobs.map(_.map(_.project).distinct.size.toString)),
        tile("nodes answering",
          report.map(r => s"${r.nodes.count(_.answered)} of ${r.nodes.size}"))
      ),
      child <-- jobs.map(_.isEmpty).distinct.map(empty =>
        if empty then p(cls := "empty", "No job is running right now.")
        else
          table(
            cls := "jobs-table busy-table",
            thead(tr(th("Job"), th("Project"), th("Queue"), th(cls := "opt", "Handler"),
              child <-- cluster.map(on => if on then th("Node") else emptyNode),
              th("Running for"), th(cls := "opt", "Attempt"), th(cls := "opt", "Doing now"),
              th(cls := "opt", "CPU"), th(cls := "opt", "Memory"), th("Actions"))),
            tbody(children <-- jobs.split(_.id)((id, first, job) =>
              row(id, first, job, cluster, reload)))
          ))
    )

  private def tile(caption: String, value: Signal[String]): HtmlElement =
    div(cls := "tile", strong(text <-- value), span(caption))

  private def row(id: String, first: BusyJob, job: Signal[BusyJob], cluster: Signal[Boolean],
      reload: Observer[Unit]): HtmlElement =
    val link = Page.address(Page.JobDetail(id), first.project)
    val busy = Var(false)
    tr(
      td(a(href := link, title := id, code(Format.shortId(id)))),
      td(div(cls := "clip", title := first.project, first.project)),
      td(div(cls := "clip", title := first.queue, first.queue)),
      td(cls := "opt", div(cls := "clip", title := first.handler, first.handler)),
      child <-- cluster.map(on => if on then td(text <-- job.map(_.node)) else emptyNode),
      td(
        title := s"started ${Format.stamp(first.startedAt)}",
        strong(text <-- job.map(j => Format.span(j.runningMillis))),
        child <-- job.map(_.progress).distinct.map(p =>
          if p <= 0 then emptyNode else div(cls := "muted small", s"$p% done"))
      ),
      td(cls := "opt", text <-- job.map(j => s"${j.attempt} of ${j.maxAttempts}")),
      td(cls := "opt busy-activity", child <-- job.map(activity)),
      td(cls := "opt",
        text <-- job.map(j => if j.cpuMillis > 0 then Format.cpu(j.cpuMillis) else "-")),
      td(cls := "opt", text <-- job.map(memory)),
      td(
        cls := "busy-actions",
        button(cls := "button tiny danger-outline", disabled <-- busy.signal,
          title := "Interrupt it and undo its side effects, newest first", "Stop",
          onClick --> (_ => act(first, revert = true, busy, reload))),
        button(cls := "button tiny", disabled <-- busy.signal,
          title := "Interrupt it and keep its side effects", "Interrupt",
          onClick --> (_ => act(first, revert = false, busy, reload)))
      )
    )

  // The newest timeline line, and a mark when the job has said nothing for a while.
  private def activity(j: BusyJob): HtmlElement =
    val now   = j.startedAt + j.runningMillis
    val quiet = j.runningMillis > quietAfterMs && j.activityAt.exists(_ < now - quietAfterMs)
    div(
      j.activity.fold[HtmlElement](span(cls := "muted", "-"))(t =>
        div(cls := "clip", title := t, t)),
      Option.when(quiet)(span(cls := "pill quiet-pill",
        title := "No new timeline line for over a minute: it may be stuck, or just slow", "quiet"))
    )

  private def memory(j: BusyJob): String =
    if j.peakRssBytes > 0 then s"${Format.memory(j.peakRssBytes)} peak"
    else if j.allocatedBytes > 0 then s"${Format.memory(j.allocatedBytes)} allocated"
    else "-"

  private def act(j: BusyJob, revert: Boolean, busy: Var[Boolean], reload: Observer[Unit]): Unit =
    val id = Format.shortId(j.id)
    val question =
      if revert then s"Stop job $id of ${j.project} and undo its side effects?"
      else s"Interrupt job $id of ${j.project}? Its side effects are kept."
    if dom.window.confirm(question) then
      busy.set(true)
      val call =
        if revert then ServerApi.stopIn(j.project, j.id) else ServerApi.interruptIn(j.project, j.id)
      call.foreach { reply =>
        busy.set(false)
        reply match
          case Left(e)  => Toast.error(e)
          case Right(_) =>
            Toast.ok(if revert then s"Job $id stopped and reverted." else s"Job $id interrupted.")
        reload.onNext(())
      }(unsafeWindowOwner)

  private def pausedNotice(paused: List[PausedQueue], reload: Observer[Unit]): HtmlElement =
    div(
      cls := "notice warn paused-notice", role := "status",
      strong(if paused.size == 1 then "1 queue is paused. "
        else s"${paused.size} queues are paused. "),
      "Their jobs wait; running ones went on to their end.",
      ul(paused.map(q =>
        li(
          code(s"${q.project}/${q.queue}"),
          span(cls := "muted small", s" since ${Format.stamp(q.since)} "),
          button(cls := "button small", "Resume", onClick --> (_ =>
            ServerApi.pauseQueueIn(q.project, q.queue, on = false).foreach {
              case Left(e)  => Toast.error(e)
              case Right(_) =>
                Toast.ok(s"Queue ${q.queue} of ${q.project} resumed.")
                reload.onNext(())
            }(unsafeWindowOwner)))
        )))
    )
