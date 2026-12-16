// The buttons of a job. A running job can be stopped (its side effects are undone),
// interrupted (they are kept) or, when it does not respond, killed; a scheduled job can
// get a new time or run now; a job that is not running can be deleted; an ended job that
// did not succeed can run again. Only the buttons that work now are shown, each asks for
// confirmation, and the answer comes as a notice.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object JobActions:
  enum Action:
    case Stop, Interrupt, Kill, Delete, RunAgain

  def view(jobId: String, details: Signal[Option[JobDetails]], reload: Observer[Unit]): HtmlElement =
    val clicks  = EventBus[Action]()
    val busy    = Var(false)
    val editing = Var(Option.empty[Job]) // the reschedule form is open for this job
    def changed(): Unit = { editing.set(None); reload.onNext(()) }
    div(
      div(
        cls := "actions",
        // The buttons are drawn again only when other buttons apply (the status changed), not
        // on every reload or while one works: a focused button keeps its focus.
        children <-- details.distinctBy(_.map(d => (d.job.status, d.job.isRecurring))).map {
          case None    => Nil
          case Some(d) => schedule(d.job, details, editing, changed) ++ buttons(d, details, busy.signal, clicks.writer)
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

  // A scheduled job: give it a new time, or run it now (the job as it is at the click).
  private def schedule(first: Job, details: Signal[Option[JobDetails]], editing: Var[Option[Job]],
      changed: () => Unit): List[HtmlElement] =
    val job = details.map(_.map(_.job))
    if first.status != JobStatus.Scheduled then Nil
    else
      List(
        button(cls := "button primary", "Reschedule",
          onClick.compose(_.sample(job)) --> (j => editing.set(j))),
        button(cls := "button", "Run now",
          onClick.compose(_.sample(job)) --> (_.foreach(j => RescheduleForm.runNow(j, _ => changed()))))
      )

  // `d` is the job when its status changed: it decides which buttons there are.
  private def buttons(d: JobDetails, details: Signal[Option[JobDetails]], working: Signal[Boolean],
      clicks: Observer[Action]): List[HtmlElement] =
    {
      val running = d.job.status == JobStatus.Running
      if running then
        List(
          button(cls := "button danger", disabled <-- working, onClick.mapTo(Action.Stop) --> clicks,
            child.text <-- working.map(if _ then "Working..." else "Stop and revert")),
          button(cls := "button", disabled <-- working, onClick.mapTo(Action.Interrupt) --> clicks, "Interrupt"),
          button(cls := "button danger-outline", disabled <-- working,
            onClick.mapTo(Action.Kill) --> clicks,
            title := "End it now as Failed, without waiting for it to respond", "Kill"),
          span(cls := "muted small hint", child.text <-- details.map(_.fold("")(x =>
            s"Stop undoes its ${Format.plural(x.sideEffects.size, "side effect")}, newest first. " +
              "Interrupt keeps them. Kill ends a job that does not respond.")))
        )
      else
        val again = JobsPage.retryable.contains(d.job.status) && !d.job.isRecurring
        Option.when(again)(
          button(cls := "button primary", disabled <-- working, onClick.mapTo(Action.RunAgain) --> clicks,
            child.text <-- working.map(if _ then "Working..." else "Run again"))
        ).toList ++ List(
          button(cls := "button danger-outline", disabled <-- working, onClick.mapTo(Action.Delete) --> clicks,
            if d.job.status == JobStatus.Scheduled then "Cancel and delete" else "Delete")
        )
    }

  private def question(action: Action, jobId: String): String =
    val id = Format.shortId(jobId)
    action match
      case Action.Stop      => s"Stop job $id and undo its side effects?"
      case Action.Interrupt => s"Interrupt job $id? Its side effects are kept."
      case Action.Kill      =>
        s"Kill job $id? It is closed as Failed at once and not run again. Its work is left " +
          "behind without waiting, so a side effect it had started may still finish. Use Stop " +
          "first when the job still responds."
      case Action.Delete    => s"Delete job $id and its history? This can not be undone."
      case Action.RunAgain  => s"Run job $id again? It starts from the first attempt; its saved steps are kept."

  private def send(jobId: String, action: Action): EventStream[Reply[String]] =
    val id = Format.shortId(jobId)
    action match
      case Action.Stop      => ServerApi.stop(jobId).map(_.map(_ => s"Job $id stopped and reverted."))
      case Action.Interrupt => ServerApi.interrupt(jobId).map(_.map(_ => s"Job $id interrupted."))
      case Action.Kill      => ServerApi.kill(jobId).map(_.map(_ => s"Job $id killed."))
      case Action.Delete    => ServerApi.delete(jobId).map(_.map(_ => s"Job $id deleted."))
      case Action.RunAgain  => ServerApi.retryJob(jobId).map(_.map(_ => s"Job $id is back in its queue."))
