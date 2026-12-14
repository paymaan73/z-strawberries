// This node's Raft server: elects a leader, replicates the log, applies it to the state
// machine. Only the leader may add to the log, and `submit` only ever asks THIS node, so a
// node that is no longer the leader can never write: Raft answers "not leader" instead.
package zstrawberries.cluster

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.protocol.*
import org.apache.ratis.server.{RaftServer, RaftServerConfigKeys}
import org.apache.ratis.server.storage.RaftStorage
import java.util.concurrent.TimeUnit
import org.apache.ratis.util.{SizeInBytes, TimeDuration}
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zio.stream.ZStream
import zstrawberries.model.TimelineEvent
import zstrawberries.store.LogEntry

final class RaftNode(
    server: RaftServer,
    groupId: RaftGroupId,
    val config: ClusterConfig,
    val machine: JobStateMachine,
    events: Hub[TimelineEvent]
):
  /** Timeline events as this node applies them: the same stream on every node. */
  def liveEvents: ZStream[Any, Nothing, TimelineEvent] = ZStream.fromHub(events)

  private val selfId   = RaftPeerId.valueOf(config.self.id)
  private val clientId = ClientId.randomId()
  private val calls    = AtomicLong()

  private def info = server.getDivision(groupId).getInfo

  /** Leader, and its first entry of this term is committed: safe to read state and write. */
  def isLeaderReady: UIO[Boolean] = ZIO.attempt(info.isLeaderReady).orElseSucceed(false)

  def status: UIO[NodeStatus] =
    ZIO.attempt {
      val i = info
      NodeStatus(config.self.id, i.getCurrentRole.toString, Option(i.getLeaderId).map(_.toString),
        i.getCurrentTerm, i.getLastAppliedIndex, config.peers.map(_.id))
    }.orElseSucceed(NodeStatus(config.self.id, "STARTING", None, 0, 0, config.peers.map(_.id)))

  def leader: UIO[Option[Peer]] = status.map(_.leader.flatMap(config.peer))

  /**
   * Adds one batch to the replicated log; succeeds once a majority has it on disk.
   * The batch writer calls this for one batch at a time, so the log has the leader's order.
   */
  def submit(entries: Chunk[LogEntry]): Task[Unit] =
    val request = RaftClientRequest.newBuilder()
      .setClientId(clientId)
      .setServerId(selfId)
      .setGroupId(groupId)
      .setCallId(calls.incrementAndGet())
      .setMessage(Message.valueOf(entries.toList.toJson))
      .setType(RaftClientRequest.writeRequestType())
      .build()
    ZIO.fromCompletionStage(server.submitClientRequestAsync(request)).flatMap { reply =>
      if reply.isSuccess then ZIO.unit
      else ZIO.fail(Option[Throwable](reply.getException).getOrElse(RuntimeException("not committed")))
    }

final case class NodeStatus(
    node: String,
    role: String,
    leader: Option[String],
    term: Long,
    appliedIndex: Long,
    peers: List[String]
) derives JsonCodec

object RaftNode:
  // Every z-strawberries cluster uses the same group id; the peer list tells clusters apart.
  private val groupId = RaftGroupId.valueOf(UUID.nameUUIDFromBytes("z-strawberries".getBytes(UTF_8)))

  def make(config: ClusterConfig, dataDir: String, keepFinished: Int): ZIO[Scope, Throwable, RaftNode] =
    val peers = config.peers.map(p => RaftPeer.newBuilder().setId(p.id).setAddress(p.raftAddress).build())
    val group = RaftGroup.valueOf(groupId, peers.asJava)
    val props = RaftProperties()
    RaftServerConfigKeys.setStorageDir(props, List(File(dataDir, "raft")).asJava)
    GrpcConfigKeys.Server.setPort(props, config.self.raftPort)
    // Elect a new leader after 1-2 s without heartbeats. Ratis' default (150-300 ms) starts
    // needless elections when a busy machine pauses for GC or CPU.
    RaftServerConfigKeys.Rpc.setTimeoutMin(props, TimeDuration.valueOf(1, TimeUnit.SECONDS))
    RaftServerConfigKeys.Rpc.setTimeoutMax(props, TimeDuration.valueOf(2, TimeUnit.SECONDS))
    // Snapshot every 2000 log entries (batches) and drop the log before it.
    RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(props, true)
    RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(props, 2000L)
    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(props, true)
    RaftServerConfigKeys.Log.setSegmentSizeMax(props, SizeInBytes.valueOf("64MB"))
    val machine = JobStateMachine(keepFinished)
    for
      events  <- Hub.sliding[TimelineEvent](4096)
      runtime <- ZIO.runtime[Any]
      _        = machine.onEvents = list =>
                   Unsafe.unsafe(implicit u => runtime.unsafe.run(events.publishAll(list)).getOrThrow())
      server  <- ZIO.acquireRelease(ZIO.attemptBlocking(start(config, group, props, machine)))(
                   server => ZIO.attemptBlocking(server.close()).orDie)
    yield RaftNode(server, groupId, config, machine, events)

  private def start(config: ClusterConfig, group: RaftGroup, props: RaftProperties, machine: JobStateMachine) =
    val server = RaftServer.newBuilder()
      .setServerId(RaftPeerId.valueOf(config.self.id))
      .setGroup(group)
      .setProperties(props)
      .setStateMachine(machine)
      .setOption(RaftStorage.StartupOption.RECOVER) // creates the storage on the first start
      .build()
    server.start()
    server
