// Access control in a cluster: keys, users, settings and the audit log live in the meta Raft
// group, so every node applies the same changes in the same order and has the same state
// (audit hashes included: they are computed when a change is applied). Any node may write:
// a Raft client sends the change to the meta group's leader over the Raft port, and the call
// returns once this node's own copy has applied it. Nothing is written before every node
// runs protocol version 6 (see Protocol); until then changes answer 409 and audit records
// wait in memory.
package zstrawberries.cluster

import java.util.concurrent.TimeUnit
import org.apache.ratis.client.{RaftClient, RaftClientConfigKeys}
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.protocol.{Message, RaftGroup, RaftPeer}
import org.apache.ratis.retry.RetryPolicies
import org.apache.ratis.util.TimeDuration
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.engine.Projects.Saved
import zstrawberries.model.{ApiError, AuditRecord, Role}
import zstrawberries.model.ApiError.Conflict
import zstrawberries.security.{SecurityChange, SecurityState, SecurityStore}
import zstrawberries.store.LineCipher

final class ClusterSecurityStore(server: ClusterServer, meta: MetaClient) extends SecurityStore:
  def state: UIO[SecurityState] = ZIO.succeed(server.registry.security)

  def change(c: SecurityChange): IO[ApiError, Unit] =
    gate *> workerGate(c) *> submit(c).mapError(e =>
      Conflict(s"the change was not committed: ${e.getMessage}; retry"))

  // The Worker role is a new value in grants: older nodes could not read it.
  private def workerGate(c: SecurityChange): IO[ApiError, Unit] =
    val grants = c match
      case SecurityChange.KeyPut(k)  => k.info.grants
      case SecurityChange.UserPut(u) => u.grants
      case _                         => Nil
    val reached = server.registry.current.clusterVersion
    ZIO.when(grants.exists(_.role == Role.Worker) && reached < Protocol.pullWorkers)(
      ZIO.fail(Conflict("the cluster is being upgraded: the worker role works once every " +
        s"node runs 0.15.0 or newer (cluster version ${Protocol.pullWorkers}, now $reached)"))).unit

  def audit(entries: Chunk[AuditRecord]): Task[Unit] =
    ZIO.when(entries.nonEmpty)(
      gate.mapError(e => RuntimeException(e.message)) *>
        submit(SecurityChange.AuditAppended(entries.toList))).unit

  private def gate: IO[ApiError, Unit] =
    ZIO.unless(server.registry.current.clusterVersion >= Protocol.security)(ZIO.fail(Conflict(
      "the cluster is being upgraded: access control changes are saved once every node " +
        "runs a build with protocol version 6"))).unit

  // Committed by the meta leader; then wait until this node has applied it too.
  private def submit(c: SecurityChange): Task[Unit] =
    val change: RegistryMachine.Change = RegistryMachine.Change.Security(c)
    meta.send(server.registry.encode(change)).flatMap { index =>
      ZIO.succeed(server.registry.appliedIndex)
        .repeat(Schedule.recurUntil[Long](_ >= index) && Schedule.spaced(20.millis))
        .timeoutFail(RuntimeException("this node did not apply the change in time"))(10.seconds)
        .unit
    }

/** A Raft client of the meta group: it finds the leader itself and retries on a new one. */
final class MetaClient(raft: RaftClient):
  def send(text: String): Task[Long] =
    ZIO.fromCompletionStage(raft.async().send(Message.valueOf(text))).flatMap { reply =>
      if reply.isSuccess then ZIO.succeed(reply.getLogIndex)
      else ZIO.fail(
        Option[Throwable](reply.getException).getOrElse(RuntimeException("not committed")))
    }

object MetaClient:
  def make(config: ClusterConfig): ZIO[Scope, Throwable, MetaClient] =
    ZIO.acquireRelease(ZIO.attemptBlocking {
      val props = RaftProperties()
      RaftClientConfigKeys.Rpc.setRequestTimeout(props, TimeDuration.valueOf(3, TimeUnit.SECONDS))
      val peers = config.peers.map(p =>
        RaftPeer.newBuilder().setId(p.id).setAddress(p.raftAddress).build())
      RaftClient.newBuilder()
        .setProperties(props)
        .setRaftGroup(RaftGroup.valueOf(ClusterServer.metaGroupId, peers.asJava))
        .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(40,
          TimeDuration.valueOf(250, TimeUnit.MILLISECONDS)))
        .build()
    })(c => ZIO.attemptBlocking(c.close()).ignore).map(MetaClient(_))

object ClusterSecurity:
  def store(server: ClusterServer): ZIO[Scope, Throwable, ClusterSecurityStore] =
    MetaClient.make(server.config).map(ClusterSecurityStore(server, _))

  /** The meta snapshot: the project list as always, with the security state beside it in a
    * field older builds ignore. Without any security state it is exactly the old document. */
  def snapshot(saved: Saved, security: SecurityState,
      seal: Option[String => String] = None): String =
    if security == SecurityState.empty then saved.toJson
    else
      // With encryption at rest the security part is one encrypted string ("enc1:...").
      val sec: Either[String, Json] = seal match
        case Some(f) => Right(Json.Str(f(security.toJson)))
        case None    => security.toJsonAST
      (saved.toJsonAST, sec) match
        case (Right(Json.Obj(fields)), Right(s)) => Json.Obj(fields :+ ("security" -> s)).toJson
        case _                                   => saved.toJson

  /** The security state in a meta snapshot (empty in snapshots of older builds). The audit
    * chain is checked; a break is kept as the state's problem. */
  def fromSnapshot(text: String, cipher: LineCipher = LineCipher.off,
      warn: String => Unit = _ => ()): SecurityState =
    text.fromJson[Json.Obj].toOption.flatMap(_.get("security"))
      .flatMap {
        case Json.Str(encrypted) =>
          cipher.open(encrypted) match
            case Right(plain) => plain.fromJson[SecurityState].toOption
            case Left(problem) =>
              warn(s"the access control part of the meta snapshot: ${problem.message}")
              None
        case other => other.as[SecurityState].toOption
      }
      .map(s => s.copy(problem = s.problem.orElse(s.verify.problem)))
      .getOrElse(SecurityState.empty)
