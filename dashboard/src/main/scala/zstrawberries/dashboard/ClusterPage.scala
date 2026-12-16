// Cluster: every node as one view, from GET /cluster/overview (the node that answers asks
// the others): ready or not, draining, versions, the projects it leads, its running jobs, CPU
// and memory, with Drain and Undrain buttons. Below, which node leads each project and which
// node it prefers. Reloads every 3 s, in place.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object ClusterPage:
  def view: HtmlElement =
    val again   = EventBus[Unit]()
    val refresh =
      EventStream.merge(EventStream.unit(), EventStream.periodic(3000).mapToUnit, again.events)
    val data    = Refresh.load(refresh)(ServerApi.clusterOverview)
    div(
      cls := "cluster-page",
      h1("Cluster"),
      p(cls := "lead", "Every node of the cluster: whether it takes traffic, what it leads and " +
        "runs, and what it uses. Drain a node before maintenance: it hands its projects to the " +
        "others and leads nothing."),
      // A single server has no /cluster/overview (404): say so instead of an error.
      child <-- data.map(_.exists(_.left.exists(_.contains("404")))).distinct.map(alone =>
        if alone then p(cls := "empty", "This server runs alone, not as a cluster. See " +
          "docs/cluster.md to run three or more nodes.")
        else div(child <-- Loaded.live(data, 300)(overview => body(overview, again.writer))))
    )

  private def body(o: Signal[ClusterOverview], reload: Observer[Unit]): HtmlElement =
    div(
      children <-- o.map(_.nodes.filterNot(_.reachable)).distinct.map(_.map(n =>
        div(cls := "notice warn", role := "status", strong(s"Node ${n.node} did not answer. "),
          s"Its numbers are missing below (${n.message.getOrElse("no reason given")})."))),
      p(cls := "muted small count", text <-- o.map(x =>
        s"${Format.plural(x.nodes.size, "node")}, cluster version ${x.clusterVersion}, " +
          s"answered by ${x.answeredBy}")),
      div(cls := "cards node-cards",
        children <-- o.map(x => x.nodes.map(_ -> x.answeredBy)).split(_._1.node)((id, _, n) =>
          card(id, n.map(_._1), n.map(_._2 == id), reload))),
      h2(cls := "section-title", "Projects"),
      table(
        cls := "jobs-table placement-table",
        thead(tr(th("Project"), th("Leader"), th("Prefers"), th(cls := "opt", "Note"))),
        tbody(children <-- o.map(_.projects).split(_.project)((name, _, p) =>
          tr(
            td(name),
            td(child <-- p.map(_.leader.fold[HtmlElement](
              span(cls := "muted", "no leader right now"))(l => strong(l)))),
            td(text <-- p.map(_.preferred)),
            td(cls := "opt muted small", text <-- p.map(x =>
              if x.leader.isEmpty then "an election is under way, or the project is starting"
              else if !x.leader.contains(x.preferred) then
                s"moves back to ${x.preferred} with a graceful handover once that node is ready"
              else ""))
          )))
      )
    )

  private def card(id: String, n: Signal[NodeOverview], self: Signal[Boolean],
      reload: Observer[Unit]): HtmlElement =
    val busy = Var(false)
    sectionTag(
      cls := "card panel node-card",
      cls("node-down") <-- n.map(!_.reachable),
      div(
        cls := "panel-head",
        h2(id),
        child <-- n.map(state),
        child <-- self.map(on => if on then span(cls := "muted small", "answered") else emptyNode)
      ),
      child <-- n.map { x =>
        if !x.reachable then p(cls := "muted", x.message.getOrElse("Not reachable."))
        else
          dl(
            cls := "facts",
            fact("Version",
              (if x.appVersion.isEmpty then "unknown" else x.appVersion) +
                s" (protocol ${x.version})"),
            fact("Up",
              if x.startedAt > 0 then s"since ${Format.stamp(x.startedAt)}" else "unknown"),
            fact("Leads", if x.leading.isEmpty then "nothing" else x.leading.mkString(", ")),
            fact("Running", Format.plural(x.running, "job")),
            fact("CPU", Format.percent(x.cpu)),
            fact("Memory",
              if x.heapMax > 0 then
                s"${Format.bytes(x.heapUsed)} of ${Format.bytes(x.heapMax)} heap"
              else Format.bytes(x.heapUsed)),
            fact("Readiness", x.readiness)
          )
      },
      child <-- n.map(x => (x.reachable, x.draining)).distinct.map { (up, draining) =>
        if !up then emptyNode
        else
          div(
            cls := "actions",
            button(
              cls := (if draining then "button" else "button danger-outline"),
              disabled <-- busy.signal,
              if draining then "Undrain" else "Drain",
              title := (if draining then "Let it lead projects again"
                else "Hand every project it leads to other nodes; running jobs may end first"),
              onClick --> (_ => drain(id, !draining, busy, reload))
            )
          )
      }
    )

  private def state(x: NodeOverview): HtmlElement =
    if !x.reachable then span(cls := "pill node-pill down", "Not reachable")
    else if x.draining then span(cls := "pill node-pill draining", "Draining")
    else if x.ready then span(cls := "pill node-pill", "Ready")
    else span(cls := "pill node-pill waiting", title := x.readiness, "Not ready")

  private def fact(name: String, value: String): List[HtmlElement] = List(dt(name), dd(value))

  private def drain(id: String, on: Boolean, busy: Var[Boolean], reload: Observer[Unit]): Unit =
    val question =
      if on then s"Drain node $id? It hands every project it leads to the other nodes " +
        "(running jobs may end first, up to the shutdown timeout) and leads nothing until it " +
        "is undrained."
      else s"Undrain node $id? It may lead projects again; the projects it prefers come back " +
        "to it."
    if dom.window.confirm(question) then
      busy.set(true)
      ServerApi.drainNode(id, on).foreach { reply =>
        busy.set(false)
        reply match
          case Left(e)  => Toast.error(e)
          case Right(_) =>
            Toast.ok(if on then s"Node $id is draining." else s"Node $id may lead again.")
        reload.onNext(())
      }(unsafeWindowOwner)
