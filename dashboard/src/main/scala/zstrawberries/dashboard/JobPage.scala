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
    val status  = details.map(_.flatMap(_.toOption).map(_.job.status))
    div(
      p(Router.link(Page.Jobs, "Back to all jobs")),
      child <-- Loaded.view(details)(d => JobHeader.view(d.job)),
      // The buttons stay on the page while the parts around them are redrawn, so the
      // answer of a slow Stop (it waits for the undos) is not lost.
      JobActions.view(jobId, status, reloads.writer),
      child <-- details.map(_.flatMap(_.toOption).fold(emptyNode)(body))
    )

  private def body(d: JobDetails): HtmlElement =
    div(
      ProgressBar.view(d.job.progress),
      FamilyView.view(d.job, d.children),
      sectionTag(h2("Side effects"), SideEffectsView.view(d.sideEffects)),
      sectionTag(h2("Timeline"), TimelineView.view(d.timeline))
    )
