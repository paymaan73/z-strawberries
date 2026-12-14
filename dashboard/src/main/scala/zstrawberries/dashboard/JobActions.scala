// The Stop / Interrupt / Delete buttons of a job and the server's answer to them.
// Stop and Interrupt only work on a running job; Delete only on a job that is NOT running.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.JobStatus

object JobActions:
  enum Action:
    case Stop, Interrupt, Delete

  def view(jobId: String, status: Signal[Option[JobStatus]], reload: Observer[Unit])
      : HtmlElement =
    val clicks  = EventBus[Action]()
    val answer  = Var[Option[Reply[String]]](None)
    val running = status.map(_.contains(JobStatus.Running))
    div(
      cls := "actions",
      button(
        cls := "button danger", "Stop (revert)",
        title := "Interrupt the job and undo its side effects, newest first",
        disabled <-- running.map(!_), onClick.mapTo(Action.Stop) --> clicks
      ),
      button(
        cls := "button", "Interrupt",
        title := "Interrupt the job and keep its side effects",
        disabled <-- running.map(!_), onClick.mapTo(Action.Interrupt) --> clicks
      ),
      button(
        cls := "button", "Delete",
        title <-- running.map(r => if r then "A running job can not be deleted" else ""),
        disabled <-- running, onClick.mapTo(Action.Delete) --> clicks
      ),
      clicks.events --> (action => answer.set(Some(Right(s"$action: waiting for the server")))),
      clicks.events.flatMapSwitch(action => send(jobId, action).map(action -> _)) --> {
        case (Action.Delete, Right(_)) => Router.go(Page.Jobs) // the job is gone
        case (_, reply) =>
          answer.set(Some(reply))
          reload.onNext(())
      },
      child.maybe <-- answer.signal.map(_.map(show))
    )

  // The server's answer as one sentence. Errors (like the 409) keep the server's words.
  private def send(jobId: String, action: Action): EventStream[Reply[String]] =
    action match
      case Action.Stop =>
        ServerApi.stop(jobId).map(_.map(job => s"Stopped: status ${job.status}, work reverted."))
      case Action.Interrupt =>
        ServerApi.interrupt(jobId).map(_.map(job => s"Interrupted: status ${job.status}."))
      case Action.Delete =>
        ServerApi.delete(jobId).map(_.map(_.message))

  private def show(reply: Reply[String]): HtmlElement =
    reply match
      case Left(error) => span(cls := "message error", error)
      case Right(text) => span(cls := "message ok", text)
