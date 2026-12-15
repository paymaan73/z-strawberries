// Scheduled: jobs that wait for their time. Recurring ones (every N seconds, cron) are
// templates: each time they fire, a new run is enqueued as their child. Each job can be
// given a new time (in any time zone) or run now.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object ScheduledPage:
  def view: HtmlElement =
    val editing = Var(Option.empty[String]) // the job whose new time is being typed
    val reloads = EventBus[Unit]()
    // While a new time is being typed the list stays still, so the form is not redrawn.
    val refresh = EventStream.merge(Refresh.onAnyChange.filter(_ => editing.now().isEmpty), reloads.events)
    val jobs    = Refresh.load(refresh)(ServerApi.jobs(None, Some("Scheduled"), 100000))
    val ctx     = Ctx(editing, () => { editing.set(None); reloads.emit(()) })
    div(
      h1("Scheduled"),
      p(cls := "lead", "Delayed and recurring jobs, the next run first. Give any of them a new time, ",
        "in any time zone, or run it now."),
      child <-- Loaded.view(jobs) { all =>
        val (recurring, once) = all.sortBy(_.runAt.getOrElse(0L)).partition(_.isRecurring)
        if all.isEmpty then
          p(
            cls := "empty",
            "Nothing is scheduled. Choose \"After a delay\", \"At a time\", \"Repeat\" or ",
            "\"Cron\" on ", Router.link(Page.Enqueue, "New job"), ", or send ",
            code("delaySeconds"), ", ", code("runAtLocal"), " with ", code("timeZone"), ", ",
            code("everySeconds"), " or ", code("cron"), " with POST /jobs."
          )
        else
          div(
            sectionTag(h2(s"Recurring (${recurring.size})"), jobTable(recurring, ctx)),
            sectionTag(h2(s"Delayed, run once (${once.size})"), jobTable(once.take(shown), ctx),
              Option.when(once.size > shown)(p(cls := "muted",
                s"The next $shown are shown; ${once.size - shown} more come after them. ",
                Router.link(Page.Jobs(status = "Scheduled"), "See them all in Jobs"), ".")))
          )
      }
    )

  // Every recurring job is shown; of the jobs that run once, the next ones.
  private val shown = 200

  private final case class Ctx(editing: Var[Option[String]], changed: () => Unit)

  private def jobTable(jobs: List[Job], ctx: Ctx): HtmlElement =
    if jobs.isEmpty then p(cls := "muted", "None.")
    else
      table(
        cls := "sched-table stack-table",
        thead(
          tr(th("Job"), th("Queue"), th(cls := "opt", "Handler"), th("Repeats"), th("Next run"),
            th(span(cls := "sr-only", "Actions")))
        ),
        tbody(jobs.flatMap(job => rows(job, ctx)))
      )

  private def rows(job: Job, ctx: Ctx): List[HtmlElement] =
    val next = job.runAt.getOrElse(0L)
    val open = ctx.editing.signal.map(_.contains(job.id))
    List(
      tr(
        cls := "clickable",
        onClick --> (_ => Router.go(Page.JobDetail(job.id))),
        td(Router.link(Page.JobDetail(job.id), code(Format.shortId(job.id)))),
        td(dataAttr("label") := "Queue", job.queue),
        td(cls := "opt", dataAttr("label") := "Handler", job.handler),
        td(cls := "wrap", dataAttr("label") := "Repeats", Format.repeats(job)),
        td(
          cls := "wrap", dataAttr("label") := "Next run",
          Format.nextRun(job),
          " ",
          // Only this text changes, every second.
          span(cls := "muted", text <-- Clock.now.map(now => Format.until(next, now)))
        ),
        td(
          onClick.stopPropagation --> (_ => ()),
          div(
            cls := "row-actions",
            button(cls := "button tiny primary", typ := "button", "Reschedule",
              aria.expanded <-- open,
              onClick --> (_ => ctx.editing.update(e => if e.contains(job.id) then None else Some(job.id)))),
            button(cls := "button tiny", typ := "button", "Run now",
              onClick --> (_ => RescheduleForm.runNow(job, _ => ctx.changed())))
          )
        )
      ),
      tr(
        cls := "edit-row",
        display <-- open.map(if _ then "" else "none"),
        td(colSpan := 6, child <-- open.map(isOpen =>
          if isOpen then RescheduleForm.view(job, () => ctx.editing.set(None), _ => ctx.changed())
          else emptyNode))
      )
    )
