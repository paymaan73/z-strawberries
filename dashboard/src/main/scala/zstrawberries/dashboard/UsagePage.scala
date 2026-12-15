// Usage: the jobs that used the most CPU, the script workers that held the most memory, and
// the Scala handlers that allocated the most. Memory and allocation are different measures
// (a peak versus a running total), so they are never ranked in one list. Running jobs show
// what they used so far. Filters: running only, one queue, how many. Reloads every 3 s, in
// place: rows are keyed by job id, so focus and scroll stay.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{JobUsageRow, TopUsage}

object UsagePage:
  private val limits = List(10, 25, 50)

  def view: HtmlElement =
    val running = Var(false)
    val queue   = Var("") // "" = all queues
    val limit   = Var(10)
    val filters = running.signal.combineWith(queue.signal, limit.signal)
    // A new filter loads at once (the old lists stay until then); then every 3 s.
    val usage = Refresh.keep(filters, () => EventStream.merge(EventStream.unit(), EventStream.periodic(3000).mapToUnit)) {
      (r, q, n) => ServerApi.usage(n, r, Option(q).filter(_.nonEmpty))
    }
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      cls := "usage-page",
      h1("Usage"),
      p(cls := "lead", "CPU each job used; memory each script worker's process held at its peak; memory each " +
        "Scala handler allocated in the server (freed again by the garbage collector)."),
      div(
        cls := "filters",
        Field("Queue", "", Field.choice(queue, queueNames, "all queues")),
        Field("Show", "",
          select(
            aria.label := "How many jobs to show",
            onChange.mapToValue.map(_.toIntOption.getOrElse(10)) --> limit,
            limits.map(n => option(value := n.toString, s"top $n")),
            value <-- limit.signal.map(_.toString)
          )),
        label(cls := "usage-toggle",
          input(typ := "checkbox", checked <-- running.signal, onInput.mapToChecked --> running),
          span("Running only"))
      ),
      child <-- Loaded.live(usage.combineWith(running.signal).map((r, on) => r.map(_.map(_ -> on)))) { state =>
        body(state.map(_._1), state.map(_._2))
      }
    )

  private def body(top: Signal[TopUsage], onlyRunning: Signal[Boolean]): HtmlElement =
    val nothing = top.map(t => t.cpu.isEmpty && t.memory.isEmpty && t.allocated.isEmpty).distinct
    div(
      child <-- top.map(_.jvmMeasured).distinct.map(measured =>
        if measured then emptyNode
        else
          div(cls := "notice warn", role := "note",
            strong("Scala handlers are not measured. "),
            "This server's JVM can not measure the CPU and memory of a thread, so only script workers are shown.")),
      child <-- nothing.combineWith(onlyRunning).distinct.map { (empty, only) =>
        if empty then
          p(cls := "empty",
            if only then "No running job uses CPU or memory right now."
            else "No jobs measured yet. A job is measured while it runs; its numbers show here once it has used some CPU or memory.")
        else
          div(
            p(cls := "muted small count",
              text <-- top.map(t => s"${Format.plural(t.measured, "job")} measured, ${t.running} running now")),
            div(
              cls := "usage-grid",
              panel("Most CPU", "CPU", "CPU time, summed over all its threads or processes", top.map(_.cpu),
                _.cpuMillis, r => Format.cpu(r.cpuMillis)),
              panel("Most memory", "Peak memory",
                "Script workers: the highest memory their process and the programs it started held",
                top.map(_.memory), _.peakRssBytes, r => Format.memory(r.peakRssBytes)),
              panel("Most allocated", "Allocated",
                "Scala handlers: bytes they allocated in the server; grows with run time, freed by the garbage collector",
                top.map(_.allocated), _.allocatedBytes, r => Format.memory(r.allocatedBytes))
            )
          )
      }
    )

  // One list: the biggest first, each with a bar as long as its share of the top row. The
  // rows are keyed by job id, so a reload changes their numbers in place.
  private def panel(heading: String, column: String, hint: String, rows: Signal[List[JobUsageRow]],
      amount: JobUsageRow => Long, shown: JobUsageRow => String): HtmlElement =
    val top = rows.map(_.headOption.map(amount).filter(_ > 0).getOrElse(1L))
    sectionTag(
      cls := "card usage-panel",
      h2(heading),
      p(cls := "muted small", hint),
      child <-- rows.map(_.isEmpty).distinct.map(empty =>
        if empty then p(cls := "muted small usage-none", "No jobs.")
        else
          table(
            cls := "jobs-table usage-table",
            // On narrow screens the queue goes first: the handler says what code was heavy.
            thead(tr(th("Job"), th(cls := "opt", "Queue"), th("Handler"), th("Status"), th(column))),
            tbody(children <-- rows.split(_.id)((id, _, row) =>
              this.row(id, row, row.combineWith(top).map((r, t) => (amount(r) * 100 / t).toInt), row.map(shown))))
          ))
    )

  private def row(id: String, r: Signal[JobUsageRow], percent: Signal[Int], shown: Signal[String]): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(id))),
      td(Router.link(Page.JobDetail(id), title := id, code(Format.shortId(id)))),
      td(cls := "opt", child <-- r.map(x => div(cls := "clip", title := x.queue, x.queue))),
      td(child <-- r.map(x => div(cls := "clip", title := x.handler, x.handler))),
      td(cls := "status-cell", child <-- r.map(x => Badge.status(x.status))),
      td(
        cls := "usage-cell",
        div(cls := "usage-value",
          strong(text <-- shown),
          child <-- r.map(_.running).distinct.map(on =>
            if on then span(cls := "usage-live", title := "Still running: this number is still growing", "so far")
            else emptyNode)),
        div(cls := "progress usage-bar", title <-- percent.map(p => s"$p% of the top job"),
          div(cls := "progress-fill", width <-- percent.map(p => s"${p.max(1)}%")))
      )
    )
