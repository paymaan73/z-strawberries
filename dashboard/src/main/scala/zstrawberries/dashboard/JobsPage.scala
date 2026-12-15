// Jobs: the newest jobs, filtered by queue, status and batch (kept in the address) and by a
// search box (id, handler, key or payload). Reloads on live events. A list of ended jobs
// (Failed, for example) can be run again as a whole.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.{Job, JobStatus, RetryJobs}

object JobsPage:
  private val limit = 500

  def view(startQueue: String, startStatus: String, startBatch: String): HtmlElement =
    val queue  = Var(startQueue)  // "" = all queues
    val status = Var(startStatus) // "" = all statuses
    val batch  = Var(startBatch)  // "" = all batches (and jobs of none)
    val search = Var("")
    // A new filter starts a new load; inside it, every live event reloads the list.
    val filters = queue.signal.combineWith(status.signal, batch.signal)
    val jobs = filters.flatMapSwitch { (q, s, b) =>
      Refresh.load(Refresh.onAnyChange)(ServerApi.jobs(chosen(q), chosen(s), limit, chosen(b)))
    }
    val shown = jobs.combineWith(search.signal).map { (reply, text) =>
      reply.map(_.map(_.filter(matches(_, text.trim.toLowerCase))))
    }
    val filtered = filters.combineWith(search.signal).map((q, s, b, t) =>
      q.nonEmpty || s.nonEmpty || b.nonEmpty || t.nonEmpty)
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      h1("Jobs"),
      p(cls := "lead", "Newest first. Click a job to see what it did, step by step."),
      // The address follows the filters, so a filtered list can be bookmarked or shared.
      filters --> ((q, s, b) => Router.replace(Page.Jobs(q, s, b))),
      div(
        cls := "filters",
        Field("Search", "", Field.search(search, "id, handler, key or payload")),
        Field("Queue", "", Field.choice(queue, queueNames, "all queues")),
        Field("Status", "", Field.choice(status, Val(statusNames), "all statuses")),
        child <-- batch.signal.map(b =>
          if b.isEmpty then emptyNode
          else
            div(cls := "field batch-filter",
              span(cls := "field-caption", "Batch"),
              span(Router.link(Page.Batch(b), code(b)), " ",
                button(cls := "button link", typ := "button", "Show all batches",
                  aria.label := s"Show the jobs of every batch, not only $b", onClick --> (_ => batch.set("")))))
        ),
        child <-- filtered.map(on =>
          if !on then emptyNode
          else
            button(
              cls := "button link clear", typ := "button", "Clear filters",
              onClick --> { _ => queue.set(""); status.set(""); batch.set(""); search.set("") }
            )
        )
      ),
      child <-- filters.map((q, s, b) => runAgain(q, s, b)),
      child <-- Loaded.view(shown.combineWith(filtered).map((r, f) => r.map(_.map(_ -> f)))) {
        (list, isFiltered) =>
          div(
            p(cls := "muted small count", countText(list.size)),
            if list.nonEmpty then JobsTable.view(list)
            else if isFiltered then p(cls := "empty", "No jobs match these filters.")
            else
              p(
                cls := "empty",
                "No jobs yet. Enqueue one with ",
                Router.link(Page.Enqueue, "New job"),
                ", from your app, or with the command line: ",
                code("z-strawberries enqueue QUEUE HANDLER")
              )
          )
      }
    )

  // Ended jobs can run again: count them first (a dry run with the same filters), then a
  // button runs them all after a confirmation. The search box is not part of the filter.
  private def runAgain(q: String, s: String, b: String): Node =
    val status = JobStatus.values.find(_.toString == s).filter(retryable.contains)
    status.fold(emptyNode) { st =>
      def request(dry: Boolean) = RetryJobs(queue = chosen(q), batch = chosen(b), statuses = List(st), dryRun = dry)
      val reloads = EventBus[Unit]()
      val counted = Refresh.load(EventStream.merge(Refresh.onEvents(LiveEvents.all, 3000), reloads.events))(
        ServerApi.retryJobs(request(dry = true)))
      val busy  = Var(false)
      val runs  = EventBus[Int]()
      val where = List(chosen(q).map(n => s"of queue $n"), chosen(b).map(n => s"of batch $n")).flatten.mkString(" ")
      div(
        cls := "actions run-again",
        child <-- counted.combineWith(busy.signal).map {
          case (None, _)                     => emptyNode
          case (Some(Left(error)), _)        => span(cls := "muted small", error)
          case (Some(Right(r)), _) if r.retried == 0 => emptyNode
          case (Some(Right(r)), working)     =>
            val n = r.retried
            span(
              button(cls := "button", typ := "button", disabled := working, onClick.mapTo(n) --> runs.writer,
                if working then "Working..." else s"Run all $n again"),
              span(cls := "muted small hint",
                s" Every ${s.toLowerCase} job${if where.isEmpty then "" else " " + where}, also those not shown in the list.")
            )
        },
        runs.events
          .filter(n => dom.window.confirm(
            s"Run ${Format.plural(n, "job")} again? ${if n == 1 then "It starts" else "They start"} from the first attempt; saved steps are kept."))
          .tapEach(_ => busy.set(true))
          .flatMapSwitch(_ => ServerApi.retryJobs(request(dry = false))) --> { reply =>
          busy.set(false)
          reply match
            case Left(error) => Toast.error(error)
            case Right(r)    => Toast.ok(sentence(r.message)); reloads.emit(())
        }
      )
    }

  private def sentence(text: String): String =
    val t = text.trim.capitalize
    if t.endsWith(".") then t else t + "."

  /** The statuses of ended jobs that can be run again. */
  val retryable: Set[JobStatus] =
    Set(JobStatus.Failed, JobStatus.Stopped, JobStatus.Interrupted, JobStatus.Cancelled, JobStatus.Dropped)

  private def countText(n: Int): String =
    if n >= limit then s"The newest $limit jobs" else Format.plural(n, "job")

  private def matches(job: Job, text: String): Boolean =
    text.isEmpty || (job.id :: job.handler :: job.key.toList ++ job.payload.values ++ job.error.toList)
      .exists(_.toLowerCase.contains(text))

  private def chosen(text: String): Option[String] = Option(text).filter(_.nonEmpty)

  private val statusNames: List[String] = JobStatus.values.toList.map(_.toString)
