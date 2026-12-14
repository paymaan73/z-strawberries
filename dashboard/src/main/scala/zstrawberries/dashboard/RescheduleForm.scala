// A small form that gives a scheduled job a new time (POST /jobs/{id}/reschedule). It
// starts filled with the job's current timing, in the job's time zone.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.Job

object RescheduleForm:
  def view(job: Job, close: () => Unit, done: Job => Unit): HtmlElement =
    val zone  = job.timeZone.getOrElse(TimeZones.local)
    val start =
      if job.cron.isDefined then When.Cron
      else if job.everySeconds.isDefined then When.Every
      else When.At
    val picker = WhenPicker(List(When.Later, When.At, When.Every, When.Cron), start, zone)
    picker.amount.set(start match
      case When.Cron  => job.cron.getOrElse("")
      case When.Every => job.everySeconds.fold("")(_.toString)
      case _          => job.runAt.fold("")(t => TimeZones.wallClock(t, zone).replace(' ', 'T'))
    )
    val busy  = Var(false)
    val error = Var(Option.empty[String])

    def save(): Unit =
      picker.timing match
        case Left(problem) => error.set(Some(problem))
        case Right(req) =>
          busy.set(true)
          ServerApi.reschedule(job.id, req).foreach { reply =>
            busy.set(false)
            reply match
              case Left(problem) => error.set(Some(problem))
              case Right(moved) =>
                Toast.ok(s"Job ${Format.shortId(job.id)} rescheduled: next run ${Format.nextRun(moved)}.")
                done(moved)
          }(unsafeWindowOwner)

    div(
      cls := "reschedule",
      onClick.stopPropagation --> (_ => ()), // clicks here do not open the job
      strong("New time for this job"),
      span(cls := "muted small", s" now: ${Format.repeats(job)}, next run ${Format.nextRun(job)}"),
      picker.view,
      // A change to the time clears the error about it.
      EventStream.merge(picker.when.signal.changes.mapToUnit, picker.amount.signal.changes.mapToUnit,
        picker.zone.signal.changes.mapToUnit) --> (_ => error.set(None)),
      div(
        cls := "form-end",
        button(typ := "button", cls := "button primary", disabled <-- busy.signal,
          child.text <-- busy.signal.map(b => if b then "Saving..." else "Save new time"),
          onClick --> (_ => save())),
        button(typ := "button", cls := "button", "Cancel", onClick --> (_ => close())),
        child.maybe <-- error.signal.map(_.map(text => span(cls := "message error", role := "alert", text)))
      )
    )

  /** Runs a scheduled job now. A recurring one gets one extra run and keeps its schedule. */
  def runNow(job: Job, done: Job => Unit): Unit =
    val note = if job.isRecurring then " It also keeps its schedule." else ""
    if org.scalajs.dom.window.confirm(s"Run job ${Format.shortId(job.id)} now?$note") then
      ServerApi.runNow(job.id).foreach {
        case Left(problem) => Toast.error(problem)
        case Right(run) =>
          if run.id == job.id then Toast.ok(s"Job ${Format.shortId(job.id)} runs now.")
          else Toast.ok(s"Run ${Format.shortId(run.id)} of job ${Format.shortId(job.id)} started; the schedule stays.")
          done(run)
      }(unsafeWindowOwner)
