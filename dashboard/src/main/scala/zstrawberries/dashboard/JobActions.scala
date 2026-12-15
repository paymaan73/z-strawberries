// The buttons of a job. A running job can be stopped (its side effects are undone) or
// interrupted (they are kept); a scheduled job can get a new time or run now; a job that
// is not running can be deleted; an ended job that did not succeed can run again. Only the buttons
// that work now are shown, each asks for confirmation, and the answer comes as a notice.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object JobActions:
  enum Action:
    case Stop, Interrupt, Delete, RunAgain

  def view(jobId: String, details: Signal[Option[JobDetails]], reload: Observer[Unit]): HtmlElement =
    val clicks  = EventBus[Action]()
    val busy    = Var(false)
    val editing = Var(Option.empty[Job]) // the reschedule form is open for this job
    def changed(): Unit = { editing.set(None); reload.onNext(()) }
    div(
      div(
        cls := "actions",
        children <-- details.combineWith(busy.signal).map {
          case (None, _)          => Nil
          case (Some(d), working) => schedule(d.job, editing, changed) ++ buttons(d, working, clicks.writer)
        }
      ),
      child <-- editing.signal.map(_.fold(emptyNode)(job =>
        RescheduleForm.view(job, () => editing.set(None), _ => changed()))),
      clicks.events
        .filter(action => dom.window.confirm(question(action, jobId)))
        .tapEach(_ => busy.set(true))
        .flatMapSwitch(action => send(jobId, action).map(action -> _)) --> {
        case (action, reply) =>
          busy.set(false)
          reply match
            case Left(error) => Toast.error(error)
            case Right(text) =>
              Toast.ok(text)
              if action == Action.Delete then Router.go(Page.Jobs()) else reload.onNext(())
      }
    )

  // A scheduled job: give it a new time, or run it now.
  private def schedule(job: Job, editing: Var[Option[Job]], changed: () => Unit): List[HtmlElement] =
    if job.status != JobStatus.Scheduled then Nil
    else
      List(
        button(cls := "button primary", "Reschedule", onClick --> (_ => editing.set(Some(job)))),
        button(cls := "button", "Run now", onClick --> (_ => RescheduleForm.runNow(job, _ => changed())))
      )

  private def buttons(d: JobDetails, working: Boolean, clicks: Observer[Action]): List[HtmlElement] =
    val running = d.job.status == JobStatus.Running
    val effects = Format.plural(d.sideEffects.size, "side effect")
    if running then
      List(
        button(cls := "button danger", disabled := working, onClick.mapTo(Action.Stop) --> clicks,
          if working then "Working..." else "Stop and revert"),
        button(cls := "button", disabled := working, onClick.mapTo(Action.Interrupt) --> clicks, "Interrupt"),
        span(cls := "muted small hint",
          s"Stop undoes its $effects, newest first. Interrupt keeps them.")
      )
    else
      val again = JobsPage.retryable.contains(d.job.status) && !d.job.isRecurring
      Option.when(again)(
        button(cls := "button primary", disabled := working, onClick.mapTo(Action.RunAgain) --> clicks,
          if working then "Working..." else "Run again")
      ).toList ++ List(
        button(cls := "button danger-outline", disabled := working, onClick.mapTo(Action.Delete) --> clicks,
          if d.job.status == JobStatus.Scheduled then "Cancel and delete" else "Delete")
      )

  private def question(action: Action, jobId: String): String =
    val id = Format.shortId(jobId)
    action match
      case Action.Stop      => s"Stop job $id and undo its side effects?"
      case Action.Interrupt => s"Interrupt job $id? Its side effects are kept."
      case Action.Delete    => s"Delete job $id and its history? This can not be undone."
      case Action.RunAgain  => s"Run job $id again? It starts from the first attempt; its saved steps are kept."

  private def send(jobId: String, action: Action): EventStream[Reply[String]] =
    val id = Format.shortId(jobId)
    action match
      case Action.Stop      => ServerApi.stop(jobId).map(_.map(_ => s"Job $id stopped and reverted."))
      case Action.Interrupt => ServerApi.interrupt(jobId).map(_.map(_ => s"Job $id interrupted."))
      case Action.Delete    => ServerApi.delete(jobId).map(_.map(_ => s"Job $id deleted."))
      case Action.RunAgain  => ServerApi.retryJob(jobId).map(_.map(_ => s"Job $id is back in its queue."))
