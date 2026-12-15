// One batch's page: how far it is, its jobs by status, the job that runs when all are done,
// and a button that runs the jobs that ended without success again. Reloads on live events.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object BatchPage:
  def view(id: String): HtmlElement =
    val reloads = EventBus[Unit]()
    val batch   = Refresh.load(EventStream.merge(Refresh.onEvents(LiveEvents.all, 1000), reloads.events))(
      ServerApi.batch(id))
    val loaded  = batch.map(_.flatMap(_.toOption))
    div(
      cls := "batch-page",
      p(cls := "crumbs", Router.link(Page.Batches, "Batches"), " / ", code(id)),
      child <-- batch.map {
        case None              => Loaded.placeholder(160)
        case Some(Left(error)) =>
          Loaded.problem(error,
            title = if error.toLowerCase.contains("no batch") then "Batch not found" else "This batch can not be shown",
            note = "The address may be mistyped, or the batch belongs to another project.",
            back = Some(Page.Batches -> "Back to batches"),
            retry = () => reloads.emit(()))
        case Some(Right(b))    => body(b)
      },
      // The buttons stay on the page while the parts above are redrawn by live events, so
      // the answer of a slow call is not lost.
      actions(id, loaded, reloads.writer)
    )

  private def body(b: BatchInfo): HtmlElement =
    div(
      div(cls := "job-header",
        h1(nameOf(b), " ", state(b)),
        p(cls := "lead", explain(b))),
      ProgressBar.view(percent(b)),
      dl(
        cls := "card job-facts",
        fact("id", code(b.id)),
        fact("queue", Router.link(Page.Jobs(queue = b.queue), b.queue)),
        fact("handler", b.handler),
        fact("jobs", b.total.toString),
        fact("created", Format.stamp(b.createdAt)),
        fact("ended", b.endedAt.fold[Node](span(cls := "muted", "not yet"))(t => Format.stamp(t))),
        fact("when all are done", callback(b))
      ),
      sectionTag(
        h2("Jobs by status"),
        if b.counts.isEmpty then p(cls := "muted small", "No jobs.")
        else
          div(cls := "counts",
            JobStatus.values.toList.map(_.toString).filter(b.counts.contains).map(s =>
              Router.link(Page.Jobs(status = s, batch = b.id), title := s"Show the ${s.toLowerCase} jobs of this batch",
                Badge.named(s), " ", b.counts(s).toString)))
      )
    )

  // The link to the batch's jobs, and the unsuccessful jobs run again after a confirmation;
  // the answer comes as a notice.
  private def actions(id: String, batch: Signal[Option[BatchInfo]], reload: Observer[Unit]): HtmlElement =
    val busy   = Var(false)
    val clicks = EventBus[BatchInfo]()
    div(
      cls := "actions",
      children <-- batch.combineWith(busy.signal).map {
        case (None, _)          => Nil
        case (Some(b), working) =>
          val n    = b.failed
          val jobs = if n == 1 then "job" else "jobs"
          List(Router.link(Page.Jobs(batch = b.id), cls := "button", "See the jobs of this batch")) ++
            Option.when(n > 0)(
              button(cls := "button primary", typ := "button", disabled := working,
                onClick.mapTo(b) --> clicks.writer,
                if working then "Working..." else s"Run the $n unsuccessful $jobs again")).toList
      },
      clicks.events
        .filter(b => dom.window.confirm(
          s"Run the ${Format.plural(b.failed, "unsuccessful job")} of this batch again?" +
            b.callbackJobId.fold("")(_ => " The job that ran when all were done does not run a second time.")))
        .tapEach(_ => busy.set(true))
        .flatMapSwitch(_ => ServerApi.retryBatch(id)) --> { reply =>
        busy.set(false)
        reply match
          case Left(error) => Toast.error(error)
          case Right(r)    =>
            val text = r.message.trim.capitalize
            Toast.ok(if text.endsWith(".") then text else text + ".")
            reload.onNext(())
      }
    )

  private def callback(b: BatchInfo): Node =
    b.onComplete match
      case None     => span(cls := "muted", "nothing")
      case Some(cb) =>
        span(
          s"run ${cb.handler} in ${cb.queue}",
          b.callbackJobId match
            case Some(jobId) => span(" (", Router.link(Page.JobDetail(jobId), "job ", code(Format.shortId(jobId))), ")")
            case None        => span(cls := "muted", " (once every job has ended)")
        )

  private def explain(b: BatchInfo): String =
    val left = b.total - b.finished
    if b.done then
      if b.failed == 0 then s"All ${Format.plural(b.total, "job")} succeeded."
      else s"All ${Format.plural(b.total, "job")} ended: ${b.succeeded} succeeded, ${b.failed} did not."
    else
      s"${b.finished} of ${Format.plural(b.total, "job")} ended (${b.succeeded} succeeded, ${b.failed} did not); " +
        s"$left still to go."

  private def fact(name: String, value: Modifier[HtmlElement]): Modifier[HtmlElement] =
    Seq(dt(name), dd(value))

  /** The name, or the id for a batch without one. */
  def nameOf(b: BatchInfo): String = if b.name.trim.isEmpty then b.id else b.name

  def percent(b: BatchInfo): Int = if b.total <= 0 then 100 else b.finished * 100 / b.total

  /** "done" or "running", as a badge in the colors of the job statuses. */
  def state(b: BatchInfo): HtmlElement =
    if !b.done then span(cls := "badge status-running", "running")
    else if b.failed == 0 then span(cls := "badge status-succeeded", "done")
    else span(cls := "badge status-failed", title := s"${b.failed} of its jobs did not succeed", "done")

  /** A thin bar, finished of total, and the succeeded and failed jobs (for the list). */
  def progress(b: BatchInfo): HtmlElement =
    div(
      span(cls := "progress-cell", ProgressBar.small(percent(b)), span(cls := "small", s"${b.finished} of ${b.total}")),
      div(cls := "small muted",
        s"${b.succeeded} succeeded",
        Option.when(b.failed > 0)(span(", ", span(cls := "error-text", s"${b.failed} did not"))))
    )
