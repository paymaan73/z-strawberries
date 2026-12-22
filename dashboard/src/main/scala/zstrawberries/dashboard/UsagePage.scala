// Usage: the jobs that used the most CPU, the script workers that held the most memory, and
// the Scala handlers that allocated the most. Memory and allocation are different measures
// (a peak versus a running total), so they are never ranked in one list: the page shows one
// measure at a time, chosen with the tiles or the switch above the table. Running jobs show
// what they used so far. Filters: running only, one queue, how many. Reloads every 3 s, in
// place: rows are keyed by job id, so focus and scroll stay.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{JobUsageRow, TopUsage}

object UsagePage:
  private val limits = List(10, 25, 50)

  /** One measure: its name, the column heading, what it means, and how to read a row. */
  private final case class Measure(
      key: String,
      tab: String,
      column: String,
      title: String,
      hint: String,
      rows: TopUsage => List[JobUsageRow],
      amount: JobUsageRow => Long,
      shown: Long => String,
      emptyTitle: String,
      emptyHint: String
  )

  private val cpu = Measure("cpu", "CPU time", "CPU", "Most CPU",
    "CPU time, summed over all the job's threads or processes.",
    _.cpu, _.cpuMillis, Format.cpu,
    "No CPU measured yet", "A job is measured while it runs; it shows here once it has used some CPU.")

  private val memory = Measure("memory", "Peak memory", "Peak memory", "Most memory",
    "Script workers: the highest memory their process and the programs it started held.",
    _.memory, _.peakRssBytes, Format.memory,
    "No script workers measured", "Peak memory is measured for script workers only. Scala handlers are ranked under Allocated.")

  private val allocated = Measure("allocated", "Allocated", "Allocated", "Most allocated",
    "Scala handlers: bytes allocated in the server. Grows with run time; the garbage collector frees it again.",
    _.allocated, _.allocatedBytes, Format.memory,
    "No allocation measured yet", "Scala handlers show here once they have allocated memory in the server.")

  private val measures = List(cpu, memory, allocated)

  def view: HtmlElement =
    val running = Var(false)
    val queue   = Var("") // "" = all queues
    val limit   = Var(10)
    val chosen  = Var(cpu)
    val filters = running.signal.combineWith(queue.signal, limit.signal)
    // A new filter loads at once (the old lists stay until then); then every 3 s.
    val usage = Refresh.keep(filters, () => EventStream.merge(EventStream.unit(), EventStream.periodic(3000).mapToUnit)) {
      (r, q, n) => ServerApi.usage(n, r, Option(q).filter(_.nonEmpty))
    }
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      cls := "usage-page",
      div(cls := "page-heading",
        h1("Usage"),
        p(cls := "lead", "Which jobs used the most CPU and memory. Running jobs show what they used so far.")),
      child <-- Loaded.live(usage.combineWith(running.signal).map((r, on) => r.map(_.map(_ -> on)))) { state =>
        val top = state.map(_._1)
        div(
          notMeasured(top),
          tiles(top, chosen),
          div(
            cls := "card usage-card",
            div(
              cls := "usage-toolbar",
              div(cls := "segmented", role := "group", aria.label := "Measure",
                measures.map(m =>
                  button(typ := "button", cls := "seg", cls("on") <-- chosen.signal.map(_ == m),
                    aria.pressed <-- chosen.signal.map(c => if c == m then "true" else "false"),
                    onClick --> (_ => chosen.set(m)), m.tab,
                    span(cls := "seg-count", text <-- top.map(t => m.rows(t).size.toString))))),
              div(cls := "usage-filters",
                select(cls := "usage-select", aria.label := "Queue",
                  onChange.mapToValue --> queue,
                  option(value := "", "All queues"),
                  children <-- queueNames.map(_.map(q => option(value := q, q))),
                  value <-- queue.signal),
                select(cls := "usage-select", aria.label := "How many jobs to show",
                  onChange.mapToValue.map(_.toIntOption.getOrElse(10)) --> limit,
                  limits.map(n => option(value := n.toString, s"Top $n")),
                  value <-- limit.signal.map(_.toString)),
                label(cls := "usage-toggle",
                  input(typ := "checkbox", checked <-- running.signal, onInput.mapToChecked --> running),
                  span("Running only")))
            ),
            child <-- chosen.signal.map(m => p(cls := "usage-hint muted small", m.hint)),
            child <-- chosen.signal.map(m => usageTable(top, m, state.map(_._2)))
          )
        )
      }
    )

  private def notMeasured(top: Signal[TopUsage]): Node =
    div(child <-- top.map(_.jvmMeasured).distinct.map(measured =>
      if measured then emptyNode
      else
        div(cls := "notice warn", role := "note",
          strong("Scala handlers are not measured. "),
          "This server's JVM can not measure the CPU and memory of a thread, so only script workers are shown.")))

  // Four numbers at the top. The three measure tiles show the heaviest job and switch the table.
  private def tiles(top: Signal[TopUsage], chosen: Var[Measure]): HtmlElement =
    def leader(m: Measure): HtmlElement =
      val first = top.map(t => m.rows(t).headOption)
      button(
        typ := "button",
        cls := "kpi usage-kpi",
        cls("on") <-- chosen.signal.map(_ == m),
        aria.pressed <-- chosen.signal.map(c => if c == m then "true" else "false"),
        onClick --> (_ => chosen.set(m)),
        div(cls := "kpi-head", span(cls := "kpi-label", m.title)),
        div(cls := "kpi-value", text <-- first.map(_.fold("-")(r => m.shown(m.amount(r))))),
        div(cls := "kpi-delta", text <-- first.map(_.fold("Nothing measured")(r => s"${r.handler} on ${r.queue}")))
      )
    div(
      cls := "kpis usage-kpis",
      div(cls := "kpi usage-kpi static",
        div(cls := "kpi-head", span(cls := "kpi-label", "Jobs measured")),
        div(cls := "kpi-value", text <-- top.map(_.measured.toString)),
        div(cls := "kpi-delta", text <-- top.map(t =>
          if t.running == 0 then "None running now" else s"${t.running} running now"))),
      leader(cpu),
      leader(memory),
      leader(allocated)
    )

  // One list: the biggest first, each with a bar as long as its share of the top row. The rows
  // are keyed by job id, so a reload changes their numbers in place.
  private def usageTable(top: Signal[TopUsage], m: Measure, onlyRunning: Signal[Boolean]): HtmlElement =
    val rows = top.map(m.rows)
    val most = rows.map(_.headOption.map(m.amount).filter(_ > 0).getOrElse(1L))
    div(child <-- rows.map(_.isEmpty).distinct.combineWith(onlyRunning).distinct.map { (empty, only) =>
      if empty then
        if only then EmptyState("usage", "Nothing running", "No running job uses CPU or memory right now.", None)
        else EmptyState("usage", m.emptyTitle, m.emptyHint, None)
      else
        div(cls := "table-scroll",
          table(
            cls := "jobs-table data-table usage-table",
            thead(tr(th("Job"), th(cls := "opt", "Queue"), th("Handler"), th("Status"),
              th(cls := "usage-col", m.column))),
            tbody(children <-- rows.split(_.id)((id, _, row) =>
              this.row(id, row, row.combineWith(most).map((r, t) => (m.amount(r) * 100 / t).toInt),
                row.map(r => m.shown(m.amount(r))))))
          ))
    })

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
