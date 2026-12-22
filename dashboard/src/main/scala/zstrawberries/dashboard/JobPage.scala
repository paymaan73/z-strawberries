// One job's page: header, action buttons, progress, side effects, timeline and family, and
// for an ended job the Replay section (ReplayView).
// It listens to this job's live events (SSE) and reloads the job after each of them.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object JobPage:
  def view(jobId: String): HtmlElement =
    val reloads = EventBus[Unit]() // the action buttons ask for a reload here
    val refresh = EventStream.merge(
      Refresh.onEvents(LiveEvents.ofJob(jobId), 250),
      reloads.events
    )
    val details = Refresh.load(refresh)(ServerApi.job(jobId))
    val loaded  = details.map(_.flatMap(_.toOption))
    val queues  = ServerApi.queues.map(_.getOrElse(Nil)).startWith(Nil)
    val shownId = if jobId.length > 12 then Format.shortId(jobId) else jobId
    div(
      p(cls := "crumbs", Router.link(Page.Jobs(), "Jobs"), " / ", code(shownId)),
      // The heading is drawn again only when what it says changes.
      child <-- details.distinctBy {
        case Some(Right(d)) => Some(Right((d.job.handler, d.job.status, JobHeader.explain(d), d.job.error)))
        case other          => other
      }.map {
        case None              => Loaded.placeholder(90)
        case Some(Right(d))    => JobHeader.heading(d)
        case Some(Left(error)) =>
          val missing = error.startsWith("No job")
          div(
            Loaded.problem(error,
              title = if missing then "Job not found" else "This job can not be shown",
              note = s"This dashboard shows project ${Project.current}. The job may be in another project, " +
                "it may have been deleted, or the address may be mistyped.",
              back = Some(Page.Jobs() -> "Back to jobs"),
              retry = () => reloads.emit(())),
            Option.when(missing)(elsewhere(jobId))
          )
      },
      // The buttons stay on the page while the parts around them are redrawn, so the
      // answer of a slow Stop (it waits for the undos) is not lost. They sit right under
      // the title, so they are found without scrolling past a long payload.
      JobActions.view(jobId, loaded, reloads.writer),
      // Built once when the job arrives, then updated in place: a running job reloads
      // every 250 ms, and a focused link or button must stay where it is.
      child <-- loaded.map(_.isDefined).distinct.map { has =>
        if !has then emptyNode
        else body(loaded.map(_.get), queues, reloads.writer)
      }
    )

  // The job without what changes all the time while it runs (progress, used CPU).
  private def steady(job: Job): Job = job.copy(updatedAt = 0L, progress = 0, usage = None)

  private def body(d: Signal[JobDetails], queues: Signal[List[QueueInfo]], reload: Observer[Unit])
      : HtmlElement =
    // Each part is drawn again only when its own data changes.
    def part[K](key: JobDetails => K)(draw: K => HtmlElement): Modifier[HtmlElement] =
      child <-- d.map(key).distinct.map(draw)
    div(
      JobHeader.facts(d),
      // A bar only says something for jobs that report progress (as in the jobs table).
      child.maybe <-- d.map(x => x.job.status == JobStatus.Running || x.job.progress > 0).distinct.map(show =>
        Option.when(show)(ProgressBar.view(d.map(_.job.progress).distinct))),
      // A stream_import job: rows, chunks, rejected rows and how much of the file is read.
      child.maybe <-- d.map(x => Option.when(x.job.handler == StreamImports.handler)(
        (x.job.id, x.job.checkpoints))).distinct.map(_.map((id, saved) =>
        StreamImportForm.summary(id, saved))),
      part(x => (steady(x.job), x.children))((job, kids) => FamilyView.view(job, kids)),
      child <-- d.map(x => (steady(x.job), x.job.queue)).distinct
        .combineWith(queues.map(_.map(_.config)).distinct)
        .map((job, q, qs) => RetryView.view(job, qs.find(_.name == q))),
      sectionTag(
        h2(text <-- d.map { x =>
          val undone = x.sideEffects.count(_.undo == UndoStatus.Undone)
          if x.sideEffects.isEmpty then "Side effects"
          else if undone == 0 then s"Side effects (${x.sideEffects.size})"
          else s"Side effects (${x.sideEffects.size}, $undone undone)"
        }),
        p(cls := "muted small", "Every HTTP call and SQL query the job made, and whether it was undone."),
        part(x => (x.sideEffects, x.job.status == JobStatus.Running))((effects, running) =>
          SideEffectsView.view(effects, running))
      ),
      // The failed attempts with what the app said: its error, the group, the backtrace.
      part(_.failures)(failures),
      sectionTag(
        h2(text <-- d.map(x => s"Timeline (${Format.plural(x.timeline.size, "event")})")),
        p(cls := "muted small", s"Clock times are in your time zone, ${TimeZones.local}."),
        part(_.timeline)(TimelineView.view)
      ),
      // Drawn again only when the job ends or runs again, so the form keeps what was typed.
      part(x => Option.when(x.job.status.isFinished)(x.job.copy(updatedAt = 0L, usage = None)))(
        _.fold(div())(job => ReplayView.view(job, reload)))
    )

  private def failures(list: List[AttemptFailure]): HtmlElement =
    if list.isEmpty then div()
    else
      sectionTag(
        cls := "attempt-failures",
        h2(s"Failed attempts (${list.size})"),
        p(cls := "muted small", "The newest failed attempts, with the backtrace the app sent. " +
          "Each belongs to an error group."),
        list.reverse.zipWithIndex.map { (f, i) =>
          htmlTag("details")(
            cls := "attempt-failure",
            htmlAttr("open", com.raquo.laminar.codecs.BooleanAsAttrPresenceCodec) := i == 0,
            htmlTag("summary")(
              strong(s"Attempt ${f.attempt}"), " ",
              span(cls := "error-text", s"${f.errorClass}: ${f.message}".take(300)),
              span(cls := "muted small", s" ${Format.stamp(f.at)}"),
              Option.when(!f.retry)(span(cls := "pill warn-pill", "retry: false")),
              f.service.map(sv => span(cls := "pill", s"service $sv"))
            ),
            p(cls := "small", Router.link(Page.ErrorDetail(f.group), "Error group ", code(f.group.take(8)))),
            ErrorsPage.backtrace(f.backtrace)
          )
        }
      )

  // Looks for the job in the other projects, so a link from another project still leads to it.
  private def elsewhere(jobId: String): HtmlElement =
    val found: EventStream[List[String]] = ServerApi.org.flatMapSwitch {
      case Left(_) => EventStream.fromValue(Nil)
      case Right(o) =>
        val others = o.projects.map(_.name).filterNot(_ == Project.current)
        if others.isEmpty then EventStream.fromValue(Nil)
        else EventStream.combineSeq(others.map(p => ServerApi.jobIn(p, jobId).map(r => Option.when(r.isRight)(p))))
          .map(_.flatten.toList)
    }
    div(
      aria.live := "polite",
      child <-- found.map {
        case Nil => emptyNode
        case projects =>
          div(cls := "notice", role := "status",
            "This job is in project ", projects.map(p =>
              a(href := Page.address(Page.JobDetail(jobId), p), cls := "button", s"Open it in $p")))
      }
    )
