// The API in cluster mode. A project's leader answers from its engine; any other node
// forwards the request to that project's leader and streams the answer back, so clients can
// call any node. Changes to the project list go to the meta group's leader the same way.
// Live events are answered by every node from its own copy of the project's log.
package zstrawberries.cluster

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.{ApiDocs, ApiRoutes, LiveRoutes, ProjectRoutes, SystemMonitor}
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.{Engine, ProjectDirectory, WorkSwitch}
import zstrawberries.model.{ClusterOverview, NodeOverview, ProjectPlacement}

object ClusterRoutes:
  private val forwardedHeader = "X-ZStrawberries-Forwarded"

  /** The paths only a project's leader can answer. */
  private val leaderOnly =
    Set("jobs", "queues", "handlers", "topics", "races", "flows", "scripts", "migrate", "batches",
      "usage", "alerts", "circuits", "schemas", "errors", "webhooks", "workers")

  /** How one project answers on this node. `more`: routes of the engine besides the API's
    * own (the alert API). `files`: the project's uploads, kept on the node that received
    * them, so this node answers them itself (docs/stream-imports.md). */
  def project(name: String, member: ClusterProjects.Member, console: Routes[Client, Response],
      more: Engine => Routes[Any, Response] = _ => Routes.empty,
      files: Routes[Any, Response] = Routes.empty): Answer =
    req =>
      req.path.segments.headOption match
        case Some("events")                 => LiveRoutes.eventsFrom(member.node.liveEvents)(req).merge
        case Some("console")                => console(req).merge
        case Some("files")                  => files(req).merge
        case Some(first) if leaderOnly(first) => answer(name, member, req, more)
        case _ => ZIO.succeed(ProjectRoutes.error(Status.NotFound,
                    s"not available in a cluster: ${req.method} ${req.path.encode}"))

  private def answer(name: String, member: ClusterProjects.Member, req: Request,
      more: Engine => Routes[Any, Response]): ZIO[Client & Scope, Nothing, Response] =
    member.leader.engine.flatMap {
      case Some(engine) =>
        // A 500 here usually means we lost the leadership while answering: say "retry".
        (ApiRoutes.routes(engine) ++ more(engine)).runZIO(req).flatMap { response =>
          if response.status != Status.InternalServerError then ZIO.succeed(response)
          else member.node.isLeaderReady.map(leading => if leading then response else unavailable)
        }
      case None =>
        member.node.leader.flatMap {
          case Some(peer) if peer.id != member.node.config.self.id && req.rawHeader(forwardedHeader).isEmpty =>
            forward(peer, req.addHeader(ProjectRoutes.header, name))
          case _ => ZIO.succeed(unavailable)
        }
    }

  /** The project list: read on any node, changed on the meta group's leader. */
  def manage(projects: ClusterProjects): Routes[Client, Response] =
    val local = ProjectRoutes.manage(projects)
    def go(req: Request): ZIO[Client, Nothing, Response] =
      ZIO.scoped {
        projects.cluster.metaLeaderReady.flatMap { leading =>
          if req.method == Method.GET || leading then local(req).merge
          else projects.cluster.metaStatus.map(_.leader.flatMap(projects.cluster.config.peer)).flatMap {
            case Some(peer) if peer.id != projects.cluster.config.self.id && req.rawHeader(forwardedHeader).isEmpty =>
              forward(peer, req)
            case _ => ZIO.succeed(unavailable)
          }
        }
      }
    val route = Handler.fromFunctionZIO[Request](go)
    Routes(
      Method.ANY / "org" -> route,
      Method.ANY / "projects" -> route,
      Method.ANY / "projects" / string("project") -> handler((_: String, req: Request) => go(req))
    )

  /** What /cluster tells about this node besides Raft: its load and running jobs. */
  final case class Extras(monitor: SystemMonitor, work: WorkSwitch)

  /** GET /cluster: this node, the leader of the project list, and every project's leader. */
  def status(projects: ClusterProjects, control: NodeControl, extras: Extras)
      : Routes[Any, Response] =
    Routes(Method.GET / "cluster" ->
      handler(statusOf(projects, control, extras).map(s => Response.json(s.toJson))))

  def statusOf(projects: ClusterProjects, control: NodeControl, extras: Extras)
      : UIO[ClusterStatus] =
    for
      default <- projects.member("default").someOrElseZIO(ZIO.dieMessage("no default project"))
      self    <- default.node.status
      meta    <- projects.cluster.metaStatus
      org     <- projects.org
      ready   <- control.readiness
      roles   <- ZIO.foreach(org.projects) { p =>
                   projects.member(p.name).flatMap {
                     case Some(m) =>
                       m.node.status.zipWith(m.leader.state)((s, engine) =>
                         ProjectRole(p.name, s.role, s.leader, s.term, s.appliedIndex, engine,
                           m.node.machine.unreadableEntries))
                     case None    => ZIO.succeed(ProjectRole(p.name, "JOINING", None, 0, 0))
                   }
                 }
      load    <- extras.monitor.load
      running <- extras.work.running
      leading <- control.leading
      registry = projects.cluster.registry
    yield ClusterStatus(self.node, self.role, self.leader, self.term, self.appliedIndex,
      self.peers, meta.leader, roles, Protocol.version, registry.current.clusterVersion,
      ready.ready, ready.reason, ready.draining,
      roles.map(_.unreadableEntries).sum + registry.unreadableEntries, ApiDocs.version, running, load.cpu, load.heapUsed, load.heapMax, load.startedAt, leading)

  /** GET /cluster/overview: every node's /cluster, asked by this node (with the server's key,
    * a short timeout each). A node that does not answer is listed as not reachable. */
  def overview(projects: ClusterProjects, control: NodeControl, extras: Extras, client: Client,
      serverKey: Option[String], wait: Duration = 2.seconds): Routes[Any, Response] =
    val config = projects.cluster.config
    def ask(peer: Peer): UIO[NodeOverview] =
      val auth = serverKey.fold(Headers.empty)(k => Headers("Authorization" -> s"Bearer $k"))
      (for
        url  <- ZIO.fromEither(URL.decode(s"${peer.httpUrl}/cluster"))
        res  <- client.batched(Request.get(url).addHeaders(auth))
        text <- res.body.asString
        _    <- ZIO.fail(RuntimeException(s"answered ${res.status.code}"))
                  .unless(res.status.isSuccess)
        out  <- ZIO.fromEither(text.fromJson[ClusterStatus]).mapError(RuntimeException(_))
      yield nodeOf(out))
        .timeoutFail(RuntimeException(s"no answer within ${wait.toMillis} ms"))(wait)
        .catchAll(e => ZIO.succeed(NodeOverview(peer.id, reachable = false,
          Some(Option(e.getMessage).getOrElse(e.toString)))))
    Routes(Method.GET / "cluster" / "overview" -> handler {
      for
        self   <- statusOf(projects, control, extras)
        others <- ZIO.foreachPar(config.peers.filterNot(_.id == config.self.id))(ask)
        nodes   = (nodeOf(self) :: others).sortBy(_.node)
        placed  = self.projects.map { p =>
                    val prefers = ClusterServer.preferredNode(config, p.project)
                    ProjectPlacement(p.project, p.leader, prefers)
                  }
        partial = others.exists(!_.reachable)
        view    = ClusterOverview(self.node, self.clusterVersion, nodes, placed, partial)
      yield Response.json(view.toJson)
    })

  private def nodeOf(s: ClusterStatus): NodeOverview =
    NodeOverview(s.node, reachable = true, None, s.ready, s.readiness, s.draining, s.version,
      s.appVersion, s.leading, s.running, s.cpu, s.heapUsed, s.heapMax, s.startedAt,
      s.unreadableEntries)

  /** GET /cluster/nodes/{id}, POST .../drain and .../undrain: answered by that node (the
    * others forward the call to it). */
  def drain(projects: ClusterProjects, control: NodeControl): Routes[Client, Response] =
    val self = projects.cluster.config.self.id
    def act(id: String, req: Request, change: UIO[Unit]): ZIO[Client, Nothing, Response] =
      if id == self then
        for
          _       <- change
          on      <- control.draining
          leading <- control.leading
        yield Response.json(DrainState(self, on, leading).toJson)
      else projects.cluster.config.peer(id) match
        case None => ZIO.succeed(ProjectRoutes.error(Status.NotFound, s"no node '$id' in this cluster"))
        case Some(peer) if req.rawHeader(forwardedHeader).isEmpty => ZIO.scoped(forward(peer, req))
        case Some(_) => ZIO.succeed(unavailable)
    Routes(
      Method.GET / "cluster" / "nodes" / string("id") ->
        handler((id: String, req: Request) => act(id, req, ZIO.unit)),
      Method.POST / "cluster" / "nodes" / string("id") / "drain" ->
        handler((id: String, req: Request) => act(id, req, control.drain)),
      Method.POST / "cluster" / "nodes" / string("id") / "undrain" ->
        handler((id: String, req: Request) => act(id, req, control.undrain))
    )

  final case class ProjectRole(
      project: String,
      role: String,
      leader: Option[String],
      term: Long,
      appliedIndex: Long,
      engine: String = "follower",  // on this node: follower, starting, running, handing over
      unreadableEntries: Long = 0
  ) derives JsonCodec
  final case class ClusterStatus(
      node: String,
      role: String,          // in the default project's group, as before
      leader: Option[String],
      term: Long,
      appliedIndex: Long,
      peers: List[String],
      projectListLeader: Option[String],
      projects: List[ProjectRole],
      version: Int = 0,         // this node's protocol version (see Protocol); 0 on 0.7.0
      clusterVersion: Int = 0,  // the version every node has reached
      ready: Boolean = true,    // as GET /readyz
      readiness: String = "ready",
      draining: Boolean = false,
      unreadableEntries: Long = 0, // Raft changes this node could not read: alert when above 0
      appVersion: String = "",  // the release this node runs (empty from 0.9.0 and older)
      running: Int = 0,         // jobs running on this node now
      cpu: Double = 0,          // this process, share of all cores (0 to 1)
      heapUsed: Long = 0,
      heapMax: Long = 0,
      startedAt: Long = 0,
      leading: List[String] = Nil // projects this node leads; "(project list)": the meta group
  ) derives JsonCodec

  /** What a drain or undrain answers: this node's state and what it still leads. */
  final case class DrainState(node: String, draining: Boolean, leading: List[String]) derives JsonCodec

  private def forward(peer: Peer, req: Request): ZIO[Client & Scope, Nothing, Response] =
    val target = URL.decode(peer.httpUrl + req.url.encode).toOption
    target match
      case None => ZIO.succeed(unavailable)
      case Some(url) =>
        val kept    = req.headers.toList.filterNot(_.headerName.equalsIgnoreCase("host"))
        val headers = Headers(kept*) ++ Headers(forwardedHeader -> "1")
        val outgoing = Request(method = req.method, url = url, headers = headers, body = req.body)
        ZIO.serviceWithZIO[Client](_.request(outgoing))
          .catchAll(error => ZIO.logWarning(s"forward to ${peer.id} failed: $error").as(unavailable))

  private val unavailable: Response =
    Response.json("""{"message":"no leader right now; retry in a moment"}""")
      .status(Status.ServiceUnavailable)
      .addHeader("Retry-After", "1")
