// This node's Raft server and its Raft groups (multi-Raft). One server, one port, many groups:
//   - the "default" group: the built-in project's jobs (the group every cluster always had)
//   - the "meta" group: the organization's list of projects (see RegistryMachine)
//   - one group per project: that project's jobs, with its own log, memory and leader
// Every group elects its own leader, so different projects are led by different nodes: the
// cluster is multi-master, one master per project. A RaftNode is this node's member of one
// group. Only a group's leader may add to its log; `submit` only ever asks THIS node, so a
// node that is no longer the leader can never write: Raft answers "not leader" instead.
package zstrawberries.cluster

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.protocol.*
import org.apache.ratis.server.{RaftServer, RaftServerConfigKeys}
import org.apache.ratis.server.storage.RaftStorage
import org.apache.ratis.statemachine.StateMachine
import java.util.concurrent.TimeUnit
import org.apache.ratis.util.{SizeInBytes, TimeDuration}
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zio.stream.ZStream
import zstrawberries.model.TimelineEvent
import zstrawberries.store.{LineCipher, LogEntry}

/** This node's member of one Raft group. */
final class RaftNode(
    server: RaftServer,
    val groupId: RaftGroupId,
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

  /** The current Raft term of this group, as this node knows it. */
  def term: UIO[Long] = ZIO.attempt(info.getCurrentTerm).orElseSucceed(0L)

  /** Asks Raft to make `to` the leader now (this node must lead). Succeeds once it is. */
  def transferTo(to: String, timeout: Duration): Task[Unit] =
    RaftNode.transfer(server, groupId, selfId, clientId, calls, to, timeout)

  /**
   * Adds one batch to the replicated log; succeeds once a majority has it on disk.
   * The batch writer calls this for one batch at a time, so the log has the leader's order.
   */
  def submit(entries: Chunk[LogEntry]): Task[Unit] =
    RaftNode.submit(server, groupId, selfId, clientId, calls, machine.encode(entries.toList))

final case class NodeStatus(
    node: String,
    role: String,
    leader: Option[String],
    term: Long,
    appliedIndex: Long,
    peers: List[String]
) derives JsonCodec

/** The Raft server of this node: one per process, hosting every group. */
final class ClusterServer(
    server: RaftServer,
    val config: ClusterConfig,
    keepFinished: Int,
    slots: ConcurrentHashMap[RaftGroupId, ClusterServer.Slot],
    runtime: Runtime[Any],
    cipher: LineCipher
):
  import ClusterServer.*

  private val selfId   = RaftPeerId.valueOf(config.self.id)
  private val clientId = ClientId.randomId()
  private val calls    = AtomicLong()

  /** The machine (and event hub) of a group, made the first time Ratis or we ask for it. */
  private[cluster] def slot(id: RaftGroupId): Slot =
    ClusterServer.slotOf(slots, keepFinished, runtime, cipher)(id)

  def registry: RegistryMachine = slot(metaGroupId).machine.asInstanceOf[RegistryMachine]

  /** This node's member of a job group (the default project's or a project's). */
  def node(id: RaftGroupId): RaftNode =
    val s = slot(id)
    RaftNode(server, id, config, s.machine.asInstanceOf[JobStateMachine], s.hub.get)

  def hasGroup(id: RaftGroupId): UIO[Boolean] =
    ZIO.attempt(server.getGroupIds.asScala.exists(_ == id)).orElseSucceed(false)

  /** Joins this node to a group (every node does it for itself); nothing if it is in it. */
  def join(id: RaftGroupId): Task[Unit] =
    ZIO.unlessZIO(hasGroup(id)) {
      val group   = RaftGroup.valueOf(id, peersOf(config).asJava)
      val request = GroupManagementRequest.newAdd(clientId, selfId, calls.incrementAndGet(), group, true)
      ZIO.attemptBlocking(server.groupManagement(request)).flatMap(reply =>
        ZIO.unless(reply.isSuccess)(ZIO.fail(Option[Throwable](reply.getException)
          .getOrElse(RuntimeException(s"could not join group $id")))))
    }.unit

  /** Leaves a group and deletes this node's copy of its log. */
  def leave(id: RaftGroupId): Task[Unit] =
    ZIO.whenZIO(hasGroup(id)) {
      val request = GroupManagementRequest.newRemove(clientId, selfId, calls.incrementAndGet(), id, true, false)
      ZIO.attemptBlocking(server.groupManagement(request)) *> ZIO.succeed(slots.remove(id))
    }.unit

  /** Submits one command to the meta group (this node must be its leader). */
  def submitMeta(change: RegistryMachine.Change): Task[Unit] =
    RaftNode.submit(server, metaGroupId, selfId, clientId, calls, change.toJson)

  def metaStatus: UIO[NodeStatus] =
    ZIO.attempt {
      val i = server.getDivision(metaGroupId).getInfo
      NodeStatus(config.self.id, i.getCurrentRole.toString, Option(i.getLeaderId).map(_.toString),
        i.getCurrentTerm, i.getLastAppliedIndex, config.peers.map(_.id))
    }.orElseSucceed(NodeStatus(config.self.id, "STARTING", None, 0, 0, config.peers.map(_.id)))

  def metaLeaderReady: UIO[Boolean] = leaderReady(metaGroupId)

  def leaderReady(id: RaftGroupId): UIO[Boolean] =
    ZIO.attempt(server.getDivision(id).getInfo.isLeaderReady).orElseSucceed(false)

  /** Every group this node is a member of (meta, default and the projects). */
  def groupIds: UIO[List[RaftGroupId]] =
    ZIO.attempt(server.getGroupIds.asScala.toList).orElseSucceed(Nil)

  /** True when this node has applied its group's log up to about what it knows is committed,
    * and knows a leader: it has caught up after a start or a long absence. */
  def caughtUp(id: RaftGroupId, slack: Long, needLeader: Boolean): UIO[Boolean] =
    ZIO.attempt {
      val division = server.getDivision(id)
      val info     = division.getInfo
      (!needLeader || info.getLeaderId != null) &&
        info.getLastAppliedIndex >= division.getRaftLog.getLastCommittedIndex - slack
    }.orElseSucceed(false)

  /** Moves a group's leadership to `to` (this node must lead it). */
  def transfer(id: RaftGroupId, to: String, timeout: Duration): Task[Unit] =
    RaftNode.transfer(server, id, selfId, clientId, calls, to, timeout)

  /** Stops (or allows again) this node from standing for election in a group: it still
    * votes and keeps its copy, but does not become the leader. Used while draining. */
  def pauseElections(id: RaftGroupId, pause: Boolean): Task[Unit] =
    val call    = calls.incrementAndGet()
    val request =
      if pause then LeaderElectionManagementRequest.newPause(clientId, selfId, id, call)
      else LeaderElectionManagementRequest.newResume(clientId, selfId, id, call)
    ZIO.attemptBlocking(server.leaderElectionManagement(request)).flatMap(reply =>
      ZIO.unless(reply.isSuccess)(ZIO.fail(Option[Throwable](reply.getException)
        .getOrElse(RuntimeException(s"could not change elections in group $id"))))).unit

  /**
   * Gives every peer of a group the same Raft priority (this node must lead it). Groups
   * made before 0.8.0 gave a project's preferred node a higher priority, and Ratis may then
   * hand the leadership back to that node at any moment, which stops the running jobs of
   * the current leader. With equal priorities only the rebalancer moves leaders, gently.
   * True when it changed something.
   */
  def equalizePriorities(id: RaftGroupId): Task[Boolean] =
    ZIO.attemptBlocking {
      val division = server.getDivision(id)
      val conf     = division.getRaftConf
      val peers    = conf.getCurrentPeers.asScala.toList
      val stable   = conf.getPreviousPeers.isEmpty
      if !division.getInfo.isLeaderReady || !stable || peers.map(_.getPriority).distinct.size <= 1 then false
      else
        val equal   = peers.map(p => RaftPeer.newBuilder(p).setPriority(0).build())
        val request = SetConfigurationRequest(clientId, selfId, id, calls.incrementAndGet(), equal.asJava)
        val reply   = server.setConfiguration(request)
        if !reply.isSuccess then
          throw Option[Throwable](reply.getException).getOrElse(RuntimeException(s"could not set priorities in $id"))
        true
    }

object ClusterServer:
  final case class Slot(machine: StateMachine, hub: Option[Hub[TimelineEvent]])

  // Every z-strawberries cluster uses the same group ids; the peer list tells clusters apart.
  // The default group keeps the id it always had, so an existing cluster keeps its jobs.
  val defaultGroupId: RaftGroupId = RaftGroupId.valueOf(UUID.nameUUIDFromBytes("z-strawberries".getBytes(UTF_8)))
  val metaGroupId: RaftGroupId    = RaftGroupId.valueOf(UUID.nameUUIDFromBytes("z-strawberries/meta".getBytes(UTF_8)))
  def projectGroupId(name: String): RaftGroupId =
    RaftGroupId.valueOf(UUID.nameUUIDFromBytes(s"z-strawberries/project/$name".getBytes(UTF_8)))

  /** The node that should lead a project: spread over the nodes by the project's name. The
    * rebalancer moves a project's leadership back here when this node is up and ready. */
  def preferredNode(config: ClusterConfig, name: String): String =
    val ids = config.peers.map(_.id).sorted
    ids(Math.floorMod(name.hashCode, ids.size))

  // All peers have the same Raft priority. Before 0.8.0 the preferred node had a higher one,
  // so Ratis could hand leadership back to it abruptly; now the rebalancer moves leaders to
  // their preferred node with a graceful handover (see Rebalancer and equalizePriorities).
  private def peersOf(config: ClusterConfig): List[RaftPeer] =
    config.peers.map(p => RaftPeer.newBuilder().setId(p.id).setAddress(p.raftAddress).setPriority(0).build())

  /** The state machine (and event hub) of a group on this node, made on first use. Ratis asks
    * for it while the server is being built, so it can not depend on the server. */
  private[cluster] def slotOf(slots: ConcurrentHashMap[RaftGroupId, Slot], keepFinished: Int,
      runtime: Runtime[Any], cipher: LineCipher)(id: RaftGroupId): Slot =
    // The cluster version, read from the meta group's machine when it is there.
    def version(): Int = Option(slots.get(metaGroupId)).map(_.machine).collect {
      case r: RegistryMachine => r.current.clusterVersion
    }.getOrElse(0)
    slots.computeIfAbsent(id, gid =>
      if gid == metaGroupId then Slot(RegistryMachine(cipher), None)
      else
        val machine = JobStateMachine(keepFinished, cipher, () => version())
        val hub     = Unsafe.unsafe(implicit u => runtime.unsafe.run(Hub.sliding[TimelineEvent](4096)).getOrThrow())
        machine.onEvents = list => Unsafe.unsafe(implicit u => runtime.unsafe.run(hub.publishAll(list)).getOrThrow())
        Slot(machine, Some(hub)))

  def make(config: ClusterConfig, dataDir: String, keepFinished: Int,
      cipher: LineCipher = LineCipher.off): ZIO[Scope, Throwable, ClusterServer] =
    val group = RaftGroup.valueOf(defaultGroupId, peersOf(config).asJava)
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
    for
      runtime <- ZIO.runtime[Any]
      slots    = ConcurrentHashMap[RaftGroupId, Slot]()
      server  <- ZIO.acquireRelease(ZIO.attemptBlocking {
                   val registry: StateMachine.Registry =
                     id => slotOf(slots, keepFinished, runtime, cipher)(id).machine
                   val s = RaftServer.newBuilder()
                     .setServerId(RaftPeerId.valueOf(config.self.id))
                     .setGroup(group)
                     .setProperties(props)
                     .setStateMachineRegistry(registry)
                     .setOption(RaftStorage.StartupOption.RECOVER) // creates the storage on the first start
                     .build()
                   s
                 })(server => ZIO.attemptBlocking(server.close()).orDie)
      cluster  = ClusterServer(server, config, keepFinished, slots, runtime, cipher)
      _       <- ZIO.attemptBlocking(server.start())
      _       <- cluster.join(metaGroupId)
    yield cluster

object RaftNode:
  private[cluster] def transfer(server: RaftServer, groupId: RaftGroupId, selfId: RaftPeerId, clientId: ClientId,
      calls: AtomicLong, to: String, timeout: Duration): Task[Unit] =
    val request = TransferLeadershipRequest(clientId, selfId, groupId, calls.incrementAndGet(),
      RaftPeerId.valueOf(to), timeout.toMillis)
    ZIO.attemptBlocking(server.transferLeadership(request)).flatMap { reply =>
      if reply.isSuccess then ZIO.unit
      else ZIO.fail(Option[Throwable](reply.getException).getOrElse(RuntimeException(s"leadership not moved to $to")))
    }

  private[cluster] def submit(server: RaftServer, groupId: RaftGroupId, selfId: RaftPeerId, clientId: ClientId,
      calls: AtomicLong, text: String): Task[Unit] =
    val request = RaftClientRequest.newBuilder()
      .setClientId(clientId)
      .setServerId(selfId)
      .setGroupId(groupId)
      .setCallId(calls.incrementAndGet())
      .setMessage(Message.valueOf(text))
      .setType(RaftClientRequest.writeRequestType())
      .build()
    ZIO.fromCompletionStage(server.submitClientRequestAsync(request)).flatMap { reply =>
      if reply.isSuccess then ZIO.unit
      else ZIO.fail(Option[Throwable](reply.getException).getOrElse(RuntimeException("not committed")))
    }
