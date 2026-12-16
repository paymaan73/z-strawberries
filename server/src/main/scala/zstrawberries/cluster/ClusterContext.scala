// The assistant's business context in a cluster: it lives in the default project's
// replicated log, so every node reads the same text from its own copy. A change is
// committed by the default project's leader; another node sends it there over HTTP (with
// the server's key) and waits until its own copy has it.
package zstrawberries.cluster

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.ai.ContextStore
import zstrawberries.engine.Projects
import zstrawberries.model.*
import zstrawberries.model.ApiError.Conflict
import zstrawberries.store.LogEntry

object ClusterContext:
  def store(projects: ClusterProjects, client: Client, serverKey: Option[String]): ContextStore =
    new ContextStore:
      private def member = projects.member(Projects.builtInName)

      def get: UIO[Option[AssistantContext]] =
        member.map(_.flatMap(_.node.machine.current.aiContext))

      def save(context: AssistantContext): IO[ApiError, Unit] =
        // Older nodes would skip the new entry: wait until every node runs a build that knows it.
        val reached = projects.cluster.registry.current.clusterVersion >= Protocol.aiContext
        ZIO.unless(reached)(ZIO.fail(Conflict("the cluster is being upgraded: saving the " +
          "business context works once every node runs 0.9.0 or newer"))) *>
        member.someOrFail(Conflict("the default project is not running yet; retry")).flatMap { m =>
          m.node.isLeaderReady.flatMap {
            case true =>
              m.node.submit(Chunk(LogEntry.AiContextSaved(context)))
                .mapError(e => Conflict(s"the change was not committed: ${e.getMessage}; retry"))
            case false =>
              m.node.leader.flatMap {
                case Some(peer) if peer.id != m.node.config.self.id =>
                  forward(peer, context) *> seen(m, context)
                case _ => ZIO.fail(Conflict("no leader right now; retry in a moment"))
              }
          }
        }

      private def forward(peer: Peer, context: AssistantContext): IO[ApiError, Unit] =
        val auth =
          serverKey.map(k => Headers("Authorization" -> s"Bearer $k")).getOrElse(Headers.empty)
        val request = Request.put(
          s"${peer.httpUrl}/assistant/context",
          Body.fromString(ContextUpdate(context.text).toJson))
          .addHeaders(auth ++ Headers("Content-Type" -> "application/json"))
        ZIO.scoped(client.request(request).flatMap(r => r.body.asString.map(r.status -> _)))
          .mapError(e => Conflict(s"could not reach the leader ${peer.id}: ${e.getMessage}; retry"))
          .flatMap { (status, body) =>
            ZIO.unless(status.isSuccess)(
              ZIO.fail(Conflict(s"the leader ${peer.id} answered ${status.code}: $body")))
          }.unit

      // Our copy of the log catches up within a moment; then the answer shows the new text.
      private def seen(m: ClusterProjects.Member, context: AssistantContext): UIO[Unit] =
        ZIO.succeed(m.node.machine.current.aiContext.map(_.text).getOrElse(""))
          .repeat(Schedule.recurUntil[String](_ == context.text.trim) && Schedule.spaced(50.millis))
          .timeout(3.seconds).unit
