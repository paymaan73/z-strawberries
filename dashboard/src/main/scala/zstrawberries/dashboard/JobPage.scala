// One job's page: header, action buttons, progress, side effects, timeline and family.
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
      child <-- details.map {
        case None              => Loaded.placeholder(90)
        case Some(Right(d))    => JobHeader.heading(d)
        case Some(Left(error)) =>
          Loaded.problem(error,
            title = if error.startsWith("No job") then "Job not found" else "This job can not be shown",
            note = "It may have been deleted, or the address may be mistyped.",
            back = Some(Page.Jobs() -> "Back to jobs"),
            retry = () => reloads.emit(()))
      },
      // The buttons stay on the page while the parts around them are redrawn, so the
      // answer of a slow Stop (it waits for the undos) is not lost. They sit right under
      // the title, so they are found without scrolling past a long payload.
      JobActions.view(jobId, loaded, reloads.writer),
      child <-- loaded.combineWith(queues).map((d, qs) =>
        d.fold(emptyNode)(x => body(x, qs.find(_.config.name == x.job.queue).map(_.config))))
    )

  private def body(d: JobDetails, queue: Option[QueueConfig]): HtmlElement =
    val undone = d.sideEffects.count(_.undo == UndoStatus.Undone)
    val effectsTitle =
      if d.sideEffects.isEmpty then "Side effects"
      else if undone == 0 then s"Side effects (${d.sideEffects.size})"
      else s"Side effects (${d.sideEffects.size}, $undone undone)"
    val running = d.job.status == JobStatus.Running
    div(
      JobHeader.facts(d),
      // A bar only says something for jobs that report progress (as in the jobs table).
      Option.when(running || d.job.progress > 0)(ProgressBar.view(d.job.progress)),
      FamilyView.view(d.job, d.children),
      RetryView.view(d.job, queue),
      sectionTag(
        h2(effectsTitle),
        p(cls := "muted small", "Every HTTP call and SQL query the job made, and whether it was undone."),
        SideEffectsView.view(d.sideEffects, running)
      ),
      sectionTag(
        h2(s"Timeline (${Format.plural(d.timeline.size, "event")})"),
        p(cls := "muted small", s"Clock times are in your time zone, ${TimeZones.local}."),
        TimelineView.view(d.timeline)
      )
    )
