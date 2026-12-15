// Usage: the jobs that used the most CPU and the most memory, side by side. Running jobs
// show what they used so far. Filters: running only, one queue, how many. Reloads every 3 s.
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
    // A new filter starts a new load; inside it the numbers are fetched again every 3 s.
    val usage = filters.flatMapSwitch { (r, q, n) =>
      Refresh.load(EventStream.periodic(3000).mapToUnit)(ServerApi.usage(n, r, Option(q).filter(_.nonEmpty)))
    }
    val queueNames = ServerApi.queueNames.startWith(Nil)
    div(
      cls := "usage-page",
      h1("Usage"),
      p(cls := "lead", "CPU and memory each job used. Scala handlers: memory they allocated in the server. " +
        "Script workers: highest memory of their process."),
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
      child <-- Loaded.view(usage.combineWith(running.signal).map((r, on) => r.map(_.map(_ -> on)))) {
        (top, onlyRunning) => body(top, onlyRunning)
      }
    )

  private def body(top: TopUsage, onlyRunning: Boolean): HtmlElement =
    div(
      Option.when(!top.jvmMeasured)(
        div(cls := "notice warn", role := "note",
          strong("Scala handlers are not measured. "),
          "This server's JVM can not measure the CPU and memory of a thread, so only script workers are shown.")),
      if top.cpu.isEmpty && top.memory.isEmpty then
        p(cls := "empty",
          if onlyRunning then "No running job uses CPU or memory right now."
          else "No jobs measured yet. A job is measured while it runs; its numbers show here once it has used some CPU or memory.")
      else
        div(
          p(cls := "muted small count",
            s"${Format.plural(top.measured, "job")} measured, ${top.running} running now"),
          div(
            cls := "usage-grid",
            panel("Most CPU", "CPU", "CPU time, summed over all its threads or processes", top.cpu,
              _.cpuMillis, r => Format.cpu(r.cpuMillis), _ => ""),
            panel("Most memory", "Memory", "allocated: a Scala handler; peak RSS: a script worker's process", top.memory,
              _.memoryBytes, r => Format.memory(r.memoryBytes),
              r => if r.peakRssBytes > 0 then "peak RSS" else "allocated")
          )
        )
    )

  // One list: the biggest first, each with a bar as long as its share of the top row.
  private def panel(heading: String, column: String, hint: String, rows: List[JobUsageRow], amount: JobUsageRow => Long,
      shown: JobUsageRow => String, kind: JobUsageRow => String): HtmlElement =
    val top = rows.headOption.map(amount).filter(_ > 0).getOrElse(1L)
    sectionTag(
      cls := "card usage-panel",
      h2(heading),
      p(cls := "muted small", hint),
      if rows.isEmpty then p(cls := "muted small usage-none", "No jobs.")
      else
        table(
          cls := "jobs-table usage-table",
          thead(tr(th("Job"), th("Queue"), th(cls := "opt", "Handler"), th("Status"), th(column))),
          tbody(rows.map(r => row(r, (amount(r) * 100 / top).toInt, shown(r), kind(r))))
        )
    )

  private def row(r: JobUsageRow, percent: Int, shown: String, kind: String): HtmlElement =
    tr(
      cls := "clickable",
      onClick --> (_ => Router.go(Page.JobDetail(r.id))),
      td(Router.link(Page.JobDetail(r.id), title := r.id, code(Format.shortId(r.id)))),
      td(div(cls := "clip", title := r.queue, r.queue)),
      td(cls := "opt", div(cls := "clip", title := r.handler, r.handler)),
      td(cls := "status-cell", Badge.status(r.status)),
      td(
        cls := "usage-cell",
        div(cls := "usage-value",
          strong(shown),
          Option.when(kind.nonEmpty)(span(cls := "muted small", kind)),
          Option.when(r.running)(span(cls := "usage-live", title := "Still running: this number is still growing",
            "so far"))),
        div(cls := "progress usage-bar", title := s"$percent% of the top job",
          div(cls := "progress-fill", width := s"${percent.max(1)}%"))
      )
    )
