// Overview: how the jobs, the workers and the server are doing, on one page. From the top:
// the server's state and quick actions, the job numbers with their trend, what needs
// attention, the queues next to the workers and the server, resource usage, the newest
// jobs and, folded, every queue's settings. Job numbers follow the live events (and a
// reading every 10 s for the trend); the server's resources are read every 5 s; circuits,
// alerts and schemas every 15 s.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object OverviewPage:
  def view: HtmlElement =
    // A pause or resume reloads the queues at once.
    val reload = EventStream.merge(Refresh.onAnyChange, QueueCard.changed.events,
      EventStream.periodic(10000).mapToUnit)
    val queues = Refresh.load(reload)(ServerApi.queues)
    val system = Refresh.load(EventStream.periodic(5000).mapToUnit)(ServerApi.system)
    val slow = () => EventStream.periodic(15000).mapToUnit
    val circuits = Refresh.load(slow())(ServerApi.circuits)
    val incidents = Refresh.load(slow())(AlertsApi.openIncidents)
    val schemas = Refresh.load(slow())(SchemasApi.list)
    val sources = queues.combineWith(system, circuits, incidents, schemas).map((q, s, c, i, sc) =>
      Attention.Sources(q.flatMap(_.toOption), s.flatMap(_.toOption), c.flatMap(_.toOption),
        i.flatMap(_.toOption), sc.flatMap(_.toOption)))
    div(
      cls := "overview",
      queues --> (_.flatMap(_.toOption).foreach(KpiHistory.record)),
      div(
        cls := "page-header",
        div(cls := "page-heading",
          h1("Overview"),
          p(cls := "lead", s"Project ${Project.current}: jobs, workers and the server at a glance.")),
        div(cls := "page-actions",
          child <-- system.map(_.flatMap(_.toOption).fold(emptyNode)(health)),
          Quiet.toggle,
          Router.link(Page.Jobs(), cls := "button", Icons("jobs"), "All jobs"))
      ),
      // The parts with links follow the data in place (Loaded.live), so a focused link keeps
      // its focus when the numbers change.
      child <-- Loaded.live(queues, 112)(kpis),
      Attention.view(sources),
      div(
        cls := "overview-grid",
        div(cls := "overview-main", child <-- Loaded.live(queues, 360)(QueueTable.view)),
        div(cls := "overview-side",
          child <-- Loaded.live(queues, 170)(WorkersCard.view),
          child <-- Loaded.live(system, 190)(ServerCard.view))
      ),
      div(cls := "section-head", idAttr := "resources",
        h2(cls := "section-title", "Resource usage"),
        span(cls := "muted small", "Last 10 minutes, a reading every 5 s. Hover a chart for its values.")),
      child <-- Loaded.view(system, 240)(ResourceCards.view),
      RecentJobs.view,
      child <-- Loaded.live(queues, 60)(details)
    )

  // The status pill at the top right: running, version and uptime.
  private def health(info: SystemInfo): HtmlElement =
    div(
      cls := "health", role := "status",
      span(cls := "status-dot"),
      strong("Running"),
      span(cls := "health-sep", "v" + info.version),
      span(cls := "health-sep", s"up ${Format.span(info.now - info.startedAt)}")
    )

  // Every queue as a card (its limits, lanes, retry rules and counts), folded by default.
  private def details(queues: Signal[List[QueueInfo]]): HtmlElement =
    htmlTag("details")(
      cls := "queue-details",
      htmlTag("summary")(
        span(cls := "summary-title", text <-- queues.map(q => s"Queue settings and lanes (${q.size})")),
        span(cls := "muted small", "Limits, retry rules, lanes and job counts of every queue")
      ),
      div(cls := "cards", children <-- queues.split(_.config.name)((name, _, info) => QueueCard.view(name, info)))
    )

  // The job numbers: what each status counts now, its trend while this page is open, and a
  // link to those jobs. Color only where it means something: failed jobs in red.
  private def kpis(queues: Signal[List[QueueInfo]]): HtmlElement =
    val history = KpiHistory.readings.signal
    def kpi(name: String, css: String, target: Page, pick: KpiHistory.Reading => Int,
        upIsBad: Boolean, upIsGood: Boolean): HtmlElement =
      val now = queues.map(q => pick(KpiHistory.of(q)))
      val series = history.map(_.toList.map(r => (r.at, pick(r))))
      val change = series.map(KpiHistory.change)
      Router.link(
        target,
        cls := s"kpi $css",
        cls("alert") <-- now.map(n => upIsBad && n > 0),
        div(cls := "kpi-head", span(cls := "status-dot"), span(cls := "kpi-label", name),
          Icons("arrow", "kpi-go")),
        strong(cls := "kpi-value", text <-- now.map(Format.thousands)),
        div(
          cls := "kpi-foot",
          span(
            cls := "kpi-delta",
            cls <-- change.map((d, _) =>
              if d > 0 && upIsBad then "worse" else if d > 0 && upIsGood then "better" else "flat"),
            text <-- change.map(_._2)
          ),
          child <-- series.map(s => Chart.spark(s.map(_._2.toDouble),
            s"$name over the last ${s.size} readings"))
        )
      )
    div(
      cls := "kpis",
      kpi("Running", "status-running", Page.Jobs(status = "Running"), _.running, false, false),
      kpi("Waiting", "status-enqueued", Page.Jobs(status = "Enqueued"), _.waiting, false, false),
      kpi("Scheduled", "status-scheduled", Page.Scheduled, _.scheduled, false, false),
      kpi("Succeeded", "status-succeeded", Page.Jobs(status = "Succeeded"), _.succeeded, false, true),
      kpi("Failed", "status-failed", Page.Jobs(status = "Failed"), _.failed, true, false)
    )
