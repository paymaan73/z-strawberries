// The API in cluster mode. A project's leader answers from its engine; any other node
// forwards the request to that project's leader and streams the answer back, so clients can
// call any node. Changes to the project list go to the meta group's leader the same way.
// Live events are answered by every node from its own copy of the project's log.
package zstrawberries.cluster

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.{ApiRoutes, LiveRoutes, ProjectRoutes}
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.ProjectDirectory

object ClusterRoutes:
  private val forwardedHeader = "X-ZStrawberries-Forwarded"

  /** The paths only a project's leader can answer. */
  private val leaderOnly = Set("jobs", "queues", "handlers", "topics", "races", "flows", "scripts", "migrate", "batches", "usage")

  /** How one project answers on this node. */
  def project(name: String, member: ClusterProjects.Member, console: Routes[Client, Response]): Answer =
    req =>
      req.path.segments.headOption match
        case Some("events")                 => LiveRoutes.eventsFrom(member.node.liveEvents)(req).merge
        case Some("console")                => console(req).merge
        case Some(first) if leaderOnly(first) => answer(name, member, req)
        case _ => ZIO.succeed(ProjectRoutes.error(Status.NotFound,
                    s"not available in a cluster: ${req.method} ${req.path.encode}"))

  private def answer(name: String, member: ClusterProjects.Member, req: Request): ZIO[Client & Scope, Nothing, Response] =
    member.leader.engine.flatMap {
      case Some(engine) =>
        // A 500 here usually means we lost the leadership while answering: say "retry".
        ApiRoutes.routes(engine).runZIO(req).flatMap { response =>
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

  /** GET /cluster: this node, the leader of the project list, and every project's leader. */
  def status(projects: ClusterProjects): Routes[Any, Response] =
    Routes(Method.GET / "cluster" -> handler {
      for
        default <- projects.member("default").someOrElseZIO(ZIO.dieMessage("no default project"))
        self    <- default.node.status
        meta    <- projects.cluster.metaStatus
        org     <- projects.org
        roles   <- ZIO.foreach(org.projects) { p =>
                     projects.member(p.name).flatMap {
                       case Some(m) => m.node.status.map(s => ProjectRole(p.name, s.role, s.leader, s.term, s.appliedIndex))
                       case None    => ZIO.succeed(ProjectRole(p.name, "JOINING", None, 0, 0))
                     }
                   }
      yield Response.json(ClusterStatus(self.node, self.role, self.leader, self.term, self.appliedIndex,
        self.peers, meta.leader, roles).toJson)
    })

  final case class ProjectRole(project: String, role: String, leader: Option[String], term: Long, appliedIndex: Long)
      derives JsonCodec
  final case class ClusterStatus(
      node: String,
      role: String,          // in the default project's group, as before
      leader: Option[String],
      term: Long,
      appliedIndex: Long,
      peers: List[String],
      projectListLeader: Option[String],
      projects: List[ProjectRole]
  ) derives JsonCodec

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
