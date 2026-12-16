// GET /busy: what runs right now, in every project. A single server answers from its own
// engines. A cluster node answers with the engines it runs (the projects it leads) and asks
// every other node for theirs (`?local=true`, with the server's key, a short timeout each),
// so any node shows the whole cluster. A node that does not answer is listed as such and the
// report is marked partial: its jobs are missing, not finished.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.engine.{Busy, Engine, Time}
import zstrawberries.model.*

object BusyRoutes:
  /** What this node knows: its name, the engines it runs, and the paused queues. */
  final case class Local(
      node: String,
      engines: UIO[List[(String, Engine)]],
      paused: UIO[List[PausedQueue]])

  /** The other nodes of a cluster, as (node id, base URL of its HTTP API), and how to call
    * them. */
  final case class Peers(
      nodes: List[(String, String)],
      client: Client,
      serverKey: Option[String],
      timeout: Duration = 2.seconds)

  /** A single server passes no peers. */
  def routes(local: Local, peers: Option[Peers] = None): Routes[Any, Response] =
    Routes(Endpoints.busy.implement { (project, onlyHere) =>
      val mine = here(local, project)
      peers.filter(p => p.nodes.nonEmpty && !onlyHere.contains(true)) match
        case None => mine
        case Some(p) =>
          for
            self   <- mine
            others <- ZIO.foreachPar(p.nodes)((id, url) => ask(id, url, project, p))
          yield merge(self, others)
    })

  /** This node's part: its running jobs and every paused queue (of one project or all). */
  def here(local: Local, project: Option[String]): UIO[BusyReport] =
    for
      now     <- Time.now
      engines <- local.engines.map(_.filter((name, _) => project.forall(_ == name)))
      jobs    <- ZIO.foreach(engines)((_, e) => Busy.rows(e)).map(_.flatten)
      paused  <- local.paused.map(_.filter(p => project.forall(_ == p.project)))
      node     = BusyNode(local.node, answered = true, jobs.size)
    yield BusyReport(sorted(jobs), List(node), partial = false, paused, now)

  /** Another node's own part, or why it is missing. */
  private def ask(id: String, base: String, project: Option[String], p: Peers)
      : UIO[Either[BusyNode, BusyReport]] =
    val only  = project.fold("")(name => s"&project=${java.net.URLEncoder.encode(name, "UTF-8")}")
    val auth  = p.serverKey.fold(Headers.empty)(k => Headers("Authorization" -> s"Bearer $k"))
    val call =
      for
        url  <- ZIO.fromEither(URL.decode(s"$base/busy?local=true$only"))
        res  <- p.client.batched(Request.get(url).addHeaders(auth))
        text <- res.body.asString
        _    <- ZIO.fail(RuntimeException(s"answered ${res.status.code}"))
                  .unless(res.status.isSuccess)
        out  <- ZIO.fromEither(text.fromJson[BusyReport]).mapError(RuntimeException(_))
      yield out
    call
      .timeoutFail(RuntimeException(s"no answer within ${p.timeout.toMillis} ms"))(p.timeout)
      .fold(
        e => Left(BusyNode(id, answered = false, 0, Option(e.getMessage).orElse(Some(e.toString)))),
        Right(_)
      )

  /** This node's report with the others': jobs of all, every node's state, partial if any
    * node is missing. Paused queues come from this node's copy, which knows every project. */
  def merge(self: BusyReport, others: List[Either[BusyNode, BusyReport]]): BusyReport =
    val reports = others.collect { case Right(r) => r }
    val missing = others.collect { case Left(n) => n }
    BusyReport(
      jobs = sorted(self.jobs ++ reports.flatMap(_.jobs)),
      nodes = (self.nodes ++ reports.flatMap(_.nodes) ++ missing).sortBy(_.node),
      partial = missing.nonEmpty || reports.exists(_.partial),
      pausedQueues = self.pausedQueues,
      at = self.at
    )

  // During a handover a job may show on two nodes for a moment: keep one.
  private def sorted(jobs: List[BusyJob]): List[BusyJob] =
    jobs.distinctBy(_.id).sortBy(j => (-j.runningMillis, j.id))
