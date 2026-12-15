// "When should the job run?": now, after a delay, at a time, every N seconds, or on a cron
// line. A time and a cron line are read in a time zone (this browser's zone by default).
// Used by the New job form and to reschedule a job.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.RescheduleRequest

enum When:
  case Now, Later, At, Every, Cron

final class WhenPicker(choices: List[When], start: When, zoneAtStart: String = TimeZones.local):
  val when   = Var(start)
  val amount = Var("") // seconds for Later and Every, a date-time for At, a cron line
  val zone   = Var(zoneAtStart)

  def view: HtmlElement =
    div(
      cls := "when-picker",
      div(cls := "segmented", role := "group", aria.label := "When to run", choices.map(choice)),
      child <-- when.signal.map(field),
      when.signal.changes --> (_ => amount.set("")) // a new choice starts empty
    )

  /** The timing as request fields (empty = now), or what is wrong with it. */
  def timing: Either[String, RescheduleRequest] =
    val text = amount.now().trim
    def seconds = text.toLongOption.filter(_ > 0).toRight("Type a number of seconds above 0.")
    val tz = Some(zone.now())
    when.now() match
      case When.Now   => Right(RescheduleRequest())
      case When.Later => seconds.map(s => RescheduleRequest(delaySeconds = Some(s)))
      case When.Every => seconds.map(s => RescheduleRequest(everySeconds = Some(s)))
      case When.Cron  => Either.cond(text.nonEmpty, RescheduleRequest(cron = Some(text), timeZone = tz), "Type a cron line.")
      case When.At    =>
        for
          _ <- Either.cond(text.nonEmpty, (), "Choose a date and time.")
          // The server refuses a time in the past (a mistyped year would run the job at
          // once); say so here already when the time is in this browser's zone.
          _ <- Either.cond(!(zone.now() == TimeZones.local && inThePast(text)), (),
                 "This time is in the past. To run the job now, choose Now (or Run now).")
        yield RescheduleRequest(runAtLocal = Some(text), timeZone = tz)

  // A datetime-local value ("2026-12-31T09:30") is read by the browser in its own zone.
  private def inThePast(local: String): Boolean =
    val at = new scala.scalajs.js.Date(local).getTime()
    !at.isNaN && at < scala.scalajs.js.Date.now() - 60000

  private def choice(w: When): HtmlElement =
    val text = w match
      case When.Now   => "Now"
      case When.Later => "After a delay"
      case When.At    => "At a time"
      case When.Every => "Repeat"
      case When.Cron  => "Cron"
    button(typ := "button", cls := "seg", cls("on") <-- when.signal.map(_ == w), text,
      aria.pressed <-- when.signal.map(c => if c == w then "true" else "false"),
      onClick --> (_ => when.set(w)))

  private def field(w: When): HtmlElement =
    w match
      case When.Now   => div(small("as soon as a worker is free"))
      case When.Later =>
        div(Field.number(amount, "seconds, for example 60").amend(aria.label := "Delay in seconds"),
          small("seconds from now"))
      case When.Every =>
        div(Field.number(amount, "seconds, for example 300").amend(aria.label := "Repeat every N seconds"),
          small(child.text <-- amount.signal.map(_.trim.toLongOption.filter(_ > 0)
            .fold("runs again every N seconds")(n => s"runs again every ${Format.every(n)}"))))
      case When.At =>
        div(
          cls := "when-row",
          input(typ := "datetime-local", aria.label := "Date and time",
            controlled(value <-- amount.signal, onInput.mapToValue --> amount)),
          zonePicker,
          small(child.text <-- zone.signal.map(z => s"the wall clock in $z"))
        )
      case When.Cron =>
        div(
          cls := "when-row",
          Field.textBox(amount, "0 9 * * 1-5").amend(aria.label := "Cron line"),
          zonePicker,
          small(child.text <-- amount.signal.combineWith(zone.signal).map((line, z) =>
            Format.cronWords(line).fold("")(w => s"$w; ") +
              s"minute hour day month weekday, in $z (daylight saving is followed)"))
        )

  private def zonePicker: HtmlElement =
    select(
      cls := "zone",
      title := "Time zone",
      aria.label := "Time zone",
      controlled(value <-- zone.signal, onChange.mapToValue --> zone),
      TimeZones.all.map(z => option(value := z, if z == TimeZones.local then s"$z (this browser)" else z))
    )
