// Quiet mode (no new job starts, running ones end), shown on every page while it is on,
// with the button to turn it on (on the server card) and off (in the banner).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.QuietState

object Quiet:
  /** The server's quiet state, read every 3 s while the dashboard is open. */
  val state: Var[Option[QuietState]] = Var(None)

  def watch: Modifier[HtmlElement] =
    EventStream.merge(EventStream.unit(), EventStream.periodic(3000).mapToUnit)
      .flatMapSwitch(_ => ServerApi.quietState) --> (_.toOption.foreach(s => state.set(Some(s))))

  def quiet(): Unit   = change(ServerApi.quiet, "Quiet: no new job starts; running jobs go on until they end")
  def resume(): Unit  = change(ServerApi.resume, "Resumed: jobs start again")

  private def change(call: EventStream[Reply[QuietState]], done: String): Unit =
    call.foreach {
      case Right(s) => state.set(Some(s)); Toast.ok(done)
      case Left(e)  => Toast.error(e)
    }(unsafeWindowOwner)

  def banner: HtmlElement =
    div(
      child.maybe <-- state.signal.map(_.filter(_.quiet).map { s =>
        div(cls := "quiet-banner", role := "status",
          strong("Quiet. "),
          if s.running == 0 then "No new job starts, and none is running: the server can be restarted safely."
          else s"No new job starts; ${Format.plural(s.running, "job")} still running. New jobs are kept and start after resume.",
          button(cls := "button small", onClick --> (_ => resume()), "Resume"))
      })
    )

  /** On the server card: turn quiet mode on before a restart. */
  def toggle: HtmlElement =
    div(
      child <-- state.signal.map {
        case Some(s) if s.quiet => span(cls := "pill", "Quiet")
        case _ =>
          button(cls := "button small", onClick --> (_ => quiet()),
            title := "Start no new job and let the running ones end, for example before a restart", "Quiet")
      }
    )
