// Scheduled: jobs that wait for their time. Recurring ones (every N seconds, cron) are
// templates: each time they fire, a new run is enqueued as their child. Each job can be
// given a new time (in any time zone) or run now.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{EventKind, Job}

object ScheduledPage:
  def view: HtmlElement =
    val editing = Var(Option.empty[String]) // the job whose new time is being typed
    val reloads = EventBus[Unit]()
    // Only events that change what is scheduled reload the list (not every step of every
    // running job). While a new time is being typed the list stays still.
    val changes = LiveEvents.all.filter(e => scheduling.contains(e.kind))
    val refresh = EventStream.merge(Refresh.onEvents(changes, 1000).filter(_ => editing.now().isEmpty), reloads.events)
    val jobs    = Refresh.load(refresh)(ServerApi.jobs(None, Some("Scheduled"), 100000))
    val ctx     = Ctx(editing, () => { editing.set(None); reloads.emit(()) })
    div(
      h1("Scheduled"),
      p(cls := "lead", "Delayed and recurring jobs, the next run first. Give any of them a new time, ",
        "in any time zone, or run it now."),
      // Updated in place: each job's rows are keyed by its id, so focus and scroll stay.
      child <-- Loaded.live(jobs) { all =>
        val sorted    = all.map(_.sortBy(_.runAt.getOrElse(0L)))
        val recurring = sorted.map(_.filter(_.isRecurring))
        val once      = sorted.map(_.filterNot(_.isRecurring))
        div(child <-- all.map(_.isEmpty).distinct.map(empty =>
          if empty then
            p(
              cls := "empty",
              "Nothing is scheduled. Choose \"After a delay\", \"At a time\", \"Repeat\" or ",
              "\"Cron\" on ", Router.link(Page.Enqueue, "New job"), ", or send ",
              code("delaySeconds"), ", ", code("runAtLocal"), " with ", code("timeZone"), ", ",
              code("everySeconds"), " or ", code("cron"), " with POST /jobs."
            )
          else
            div(
              sectionTag(h2(text <-- recurring.map(r => s"Recurring (${r.size})")), jobTable(recurring, ctx)),
              sectionTag(h2(text <-- once.map(o => s"Delayed, run once (${o.size})")), jobTable(once.map(_.take(shown)), ctx),
                child <-- once.map(_.size).distinct.map(n =>
                  if n <= shown then emptyNode
                  else
                    p(cls := "muted",
                      s"The next $shown are shown; ${n - shown} more come after them. ",
                      Router.link(Page.Jobs(status = "Scheduled"), "See them all in Jobs"), ".")))
            )))
      }
    )

  // Every recurring job is shown; of the jobs that run once, the next ones.
  private val shown = 200

  private final case class Ctx(editing: Var[Option[String]], changed: () => Unit)

  // The events after which the scheduled jobs are different.
  private val scheduling: Set[EventKind] =
    Set(EventKind.Scheduled, EventKind.Rescheduled, EventKind.Enqueued, EventKind.ChildAdded, EventKind.Deleted)

  private def jobTable(jobs: Signal[List[Job]], ctx: Ctx): HtmlElement =
    div(child <-- jobs.map(_.isEmpty).distinct.map(empty =>
      if empty then p(cls := "muted", "None.")
      else
        table(
          cls := "sched-table stack-table",
          thead(
            tr(th("Job"), th("Queue"), th(cls := "opt", "Handler"), th("Repeats"), th("Next run"),
              th(span(cls := "sr-only", "Actions")))
          ),
          // One tbody per job (its row and its form row), keyed by the job's id.
          children <-- jobs.split(_.id)((id, _, job) => tbody(rows(id, job, ctx)))
        )))

  private def rows(id: String, job: Signal[Job], ctx: Ctx): List[HtmlElement] =
    val open = ctx.editing.signal.map(_.contains(id))
    List(
      tr(
        cls := "clickable",
        onClick --> (_ => Router.go(Page.JobDetail(id))),
        td(Router.link(Page.JobDetail(id), code(Format.shortId(id)))),
        td(dataAttr("label") := "Queue", text <-- job.map(_.queue)),
        td(cls := "opt", dataAttr("label") := "Handler", text <-- job.map(_.handler)),
        td(cls := "wrap", dataAttr("label") := "Repeats", text <-- job.map(Format.repeats)),
        td(
          cls := "wrap", dataAttr("label") := "Next run",
          text <-- job.map(Format.nextRun),
          " ",
          // Only this text changes, every second.
          span(cls := "muted", text <-- job.map(_.runAt.getOrElse(0L)).combineWith(Clock.now).map(Format.until(_, _)))
        ),
        td(
          onClick.stopPropagation --> (_ => ()),
          div(
            cls := "row-actions",
            button(cls := "button tiny primary", typ := "button", "Reschedule",
              aria.expanded <-- open,
              onClick --> (_ => ctx.editing.update(e => if e.contains(id) then None else Some(id)))),
            button(cls := "button tiny", typ := "button", "Run now",
              onClick.compose(_.sample(job)) --> (j => RescheduleForm.runNow(j, _ => ctx.changed())))
          )
        )
      ),
      tr(
        cls := "edit-row",
        display <-- open.map(if _ then "" else "none"),
        // The form starts from the job as it is when the form opens.
        td(colSpan := 6, child <-- open.distinct.withCurrentValueOf(job).map((isOpen, j) =>
          if isOpen then RescheduleForm.view(j, () => ctx.editing.set(None), _ => ctx.changed())
          else emptyNode))
      )
    )
