// Jobs: the newest jobs, filtered by queue, status and batch (kept in the address), by
// priority and by a search box (id, handler, key, payload, error or unique key; the server
// searches every job). 500 at a
// time, with a button for older ones. Reloads on live events. A list of ended jobs (Failed,
// for example) can be run again as a whole.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.{JobStatus, Priority, RetryJobs}

object JobsPage:
  private val pageSize = 500

  def view(startQueue: String, startStatus: String, startBatch: String): HtmlElement =
    val queue  = Var(startQueue)  // "" = all queues
    val status = Var(startStatus) // "" = all statuses
    val batch  = Var(startBatch)  // "" = all batches (and jobs of none)
    val search = Var("")
    val level  = Var("")          // "" = every priority, else "0" to "9"
    val pages  = Var(1)           // "Show older jobs" adds a page of 500
    // The server searches every job, not only those shown; it is asked once typing pauses.
    val searched = search.signal.map(_.trim).composeChanges(_.debounce(300)).distinct
    // Loaded with the filters, and again on live events; a new filter keeps the old list on
    // screen until its answer arrives.
    val filters = queue.signal.combineWith(status.signal, batch.signal)
    val wanted  = filters.combineWith(searched, level.signal, pages.signal)
    // One more than shown: then we know whether there are older jobs.
    val jobs = Refresh.keep(wanted, () => Refresh.onAnyChange) { (q, s, b, t, l, n) =>
      ServerApi.jobs(chosen(q), chosen(s), n * pageSize + 1, chosen(b), chosen(t), chosen(l))
    }
    val filtered = filters.combineWith(search.signal, level.signal).map((q, s, b, t, l) =>
      q.nonEmpty || s.nonEmpty || b.nonEmpty || t.trim.nonEmpty || l.nonEmpty)
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      h1("Jobs"),
      p(cls := "lead", "Newest first. Click a job to see what it did, step by step."),
      // The address follows the filters, so a filtered list can be bookmarked or shared.
      filters --> ((q, s, b) => Router.replace(Page.Jobs(q, s, b))),
      // Other filters show the newest page again.
      filters.combineWith(searched, level.signal).changes --> (_ => pages.set(1)),
      div(
        cls := "filters",
        Field("Search", "", Field.search(search, "id, handler, key, payload or error")),
        Field("Queue", "", Field.choice(queue, queueNames, "all queues")),
        Field("Status", "", Field.choice(status, Val(statusNames), "all statuses")),
        Field("Priority", "", Field.choice(level, Val(priorityNames), "every priority")),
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
              onClick --> { _ =>
                queue.set(""); status.set(""); batch.set(""); search.set(""); level.set("")
              }
            )
        )
      ),
      child <-- filters.map((q, s, b) => runAgain(q, s, b)),
      // Updated in place: rows are keyed by job id, so focus and scroll stay on a reload.
      child <-- Loaded.live(jobs.combineWith(filtered, pages.signal).map((r, f, n) => r.map(_.map((_, f, n))))) {
        state =>
          val list    = state.map((all, _, n) => all.take(n * pageSize))
          val more    = state.map((all, _, n) => all.size > n * pageSize)
          val isEmpty = list.map(_.isEmpty).distinct
          div(
            p(cls := "muted small count", text <-- state.map((all, _, n) => countText(all.size, n * pageSize))),
            child <-- isEmpty.combineWith(state.map(_._2)).distinct.map { (empty, isFiltered) =>
              if !empty then JobsTable.view(list)
              else if isFiltered then p(cls := "empty", "No jobs match these filters.")
              else
                p(
                  cls := "empty",
                  "No jobs yet. Enqueue one with ",
                  Router.link(Page.Enqueue, "New job"),
                  ", from your app, or with the command line: ",
                  code("z-strawberries enqueue QUEUE HANDLER")
                )
            },
            child <-- more.distinct.map(on =>
              if !on then emptyNode
              else
                div(cls := "actions",
                  button(cls := "button", typ := "button", s"Show $pageSize older jobs",
                    onClick --> (_ => pages.update(_ + 1))))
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

  // `found` is one more than `shown` when there are older jobs.
  private def countText(found: Int, shown: Int): String =
    if found > shown then s"The newest $shown jobs" else Format.plural(found, "job")

  private def chosen(text: String): Option[String] = Option(text).filter(_.nonEmpty)

  private val statusNames: List[String] = JobStatus.values.toList.map(_.toString)

  // Highest first, as they start.
  private val priorityNames: List[String] =
    (Priority.highest to Priority.lowest by -1).toList.map(_.toString)
