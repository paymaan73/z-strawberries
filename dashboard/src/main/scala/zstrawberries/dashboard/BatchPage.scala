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
      // Built once and then updated in place while the batch runs (live events reload it
      // every second): a focused link keeps its focus.
      child <-- batch.distinctBy {
        case None              => "loading"
        case Some(Left(error)) => s"error: $error"
        case Some(Right(_))    => "data"
      }.map {
        case None              => Loaded.placeholder(160)
        case Some(Left(error)) =>
          Loaded.problem(error,
            title = if error.toLowerCase.contains("no batch") then "Batch not found" else "This batch can not be shown",
            note = "The address may be mistyped, or the batch belongs to another project.",
            back = Some(Page.Batches -> "Back to batches"),
            retry = () => reloads.emit(()))
        case Some(Right(b))    => body(loaded.map(_.getOrElse(b)))
      },
      // The buttons stay on the page while the parts above are redrawn by live events, so
      // the answer of a slow call is not lost.
      actions(id, loaded, reloads.writer)
    )

  private def body(b: Signal[BatchInfo]): HtmlElement =
    div(
      div(cls := "job-header",
        h1(text <-- b.map(nameOf), " ", child <-- b.distinctBy(x => (x.done, x.failed)).map(state)),
        p(cls := "lead", text <-- b.map(explain))),
      ProgressBar.view(b.map(percent).distinct),
      dl(
        cls := "card job-facts",
        fact("id", code(text <-- b.map(_.id))),
        fact("queue", child <-- b.map(_.queue).distinct.map(q => Router.link(Page.Jobs(queue = q), q))),
        fact("handler", text <-- b.map(_.handler)),
        fact("jobs", text <-- b.map(_.total.toString)),
        fact("created", text <-- b.map(x => Format.stamp(x.createdAt))),
        fact("ended", child <-- b.map(_.endedAt).distinct.map(
          _.fold[Node](span(cls := "muted", "not yet"))(t => Format.stamp(t)))),
        fact("when all are done", child <-- b.distinctBy(x => (x.onComplete, x.callbackJobId)).map(callback))
      ),
      sectionTag(
        h2("Jobs by status"),
        child.maybe <-- b.map(_.counts.isEmpty).distinct.map(none => Option.when(none)(p(cls := "muted small", "No jobs."))),
        // One link per status, keyed by status: only its number changes.
        div(cls := "counts",
          children <-- b.map(x => JobStatus.values.toList.map(_.toString).filter(x.counts.contains).map(s => s -> x.counts(s)))
            .split(_._1) { (s, _, count) =>
              Router.link(Page.Jobs(status = s, batch = ""), title := s"Show the ${s.toLowerCase} jobs of this batch",
                href <-- b.map(x => Page.address(Page.Jobs(status = s, batch = x.id), Project.current)),
                Badge.named(s), " ", text <-- count.map(_._2.toString))
            })
      )
    )

  // The link to the batch's jobs, and the unsuccessful jobs run again after a confirmation;
  // the answer comes as a notice.
  private def actions(id: String, batch: Signal[Option[BatchInfo]], reload: Observer[Unit]): HtmlElement =
    val busy   = Var(false)
    val clicks = EventBus[BatchInfo]()
    div(
      cls := "actions",
      // Drawn again only when the run-again button comes or goes, so a focused button stays.
      children <-- batch.distinctBy(_.map(_.failed > 0)).map {
        case None    => Nil
        case Some(b) =>
          List(Router.link(Page.Jobs(batch = b.id), cls := "button", "See the jobs of this batch")) ++
            Option.when(b.failed > 0)(
              button(cls := "button primary", typ := "button", disabled <-- busy.signal,
                onClick.compose(_.sample(batch).collect { case Some(now) => now }) --> clicks.writer,
                child.text <-- busy.signal.combineWith(batch.map(_.fold(0)(_.failed))).map { (working, n) =>
                  if working then "Working..." else s"Run the $n unsuccessful ${if n == 1 then "job" else "jobs"} again"
                })).toList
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
