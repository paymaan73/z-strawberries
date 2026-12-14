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
    div(
      p(cls := "crumbs", Router.link(Page.Jobs(), "Jobs"), " / ", code(Format.shortId(jobId))),
      child <-- Loaded.view(details)(d => JobHeader.view(d)),
      // The buttons stay on the page while the parts around them are redrawn, so the
      // answer of a slow Stop (it waits for the undos) is not lost.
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
    div(
      ProgressBar.view(d.job.progress),
      FamilyView.view(d.job, d.children),
      RetryView.view(d.job, queue),
      sectionTag(
        h2(effectsTitle),
        p(cls := "muted small", "Every HTTP call and SQL query the job made, and whether it was undone."),
        SideEffectsView.view(d.sideEffects)
      ),
      sectionTag(h2(s"Timeline (${d.timeline.size} events)"), TimelineView.view(d.timeline))
    )
