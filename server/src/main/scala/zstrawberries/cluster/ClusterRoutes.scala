// The API in cluster mode. The leader answers from its engine; any other node forwards the
// request to the leader and streams the answer back, so clients can call any node.
package zstrawberries.cluster

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.{ApiRoutes, LiveRoutes}

object ClusterRoutes:
  private val forwardedHeader = "X-ZStrawberries-Forwarded"

  /** The paths only the leader can answer. */
  private val leaderOnly = List("jobs", "queues", "handlers", "topics", "races", "flows")

  def routes(node: RaftNode, leader: LeaderEngine): Routes[Client, Response] =
    val dispatch = Handler.scoped[Client](handler((req: Request) => answer(node, leader, req)))
    val api      = Routes.fromIterable(leaderOnly.flatMap { name =>
      List(Method.ANY / name -> dispatch, Method.ANY / name / trailing -> dispatch)
    })
    // /events is answered by every node from its own copy of the replicated log.
    api ++ LiveRoutes.eventsFrom(node.liveEvents) ++ Routes(
      // GET /cluster: this node's view of the cluster (role, leader, term, applied index).
      Method.GET / "cluster" -> handler(node.status.map(s => Response.json(s.toJson)))
    )

  private def answer(node: RaftNode, leader: LeaderEngine, req: Request): ZIO[Client & Scope, Nothing, Response] =
    leader.engine.flatMap {
      case Some(engine) =>
        // A 500 here usually means we lost the leadership while answering: say "retry".
        ApiRoutes.routes(engine).runZIO(req).flatMap { response =>
          if response.status != Status.InternalServerError then ZIO.succeed(response)
          else node.isLeaderReady.map(leading => if leading then response else unavailable)
        }
      case None =>
        node.leader.flatMap {
          case Some(peer) if peer.id != node.config.self.id && req.rawHeader(forwardedHeader).isEmpty =>
            forward(peer, req)
          case _ => ZIO.succeed(unavailable)
        }
    }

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
