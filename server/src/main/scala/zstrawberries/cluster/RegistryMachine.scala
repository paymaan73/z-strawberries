// The meta group's replicated state: the organization's projects and their queues. Every node
// applies the same changes in the same order, so every node knows every project, and starts
// (or stops) its member of each project's own Raft group from it (see ClusterProjects).
package zstrawberries.cluster

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import org.apache.ratis.protocol.{Message, RaftGroupId}
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.storage.{FileInfo, RaftStorage}
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.{BaseStateMachine, SimpleStateMachineStorage, SingleFileSnapshotInfo}
import org.apache.ratis.util.MD5FileUtil
import zio.json.*
import zstrawberries.engine.Projects.{Saved, SavedProject}
import zstrawberries.store.LineCipher

/** `cipher` encrypts the access control changes (keys, users, the audit log) and the
  * security part of snapshots once the cluster version has reached Protocol.encryption; the
  * project list, node versions and drains stay plain (docs/encryption.md). */
final class RegistryMachine(cipher: LineCipher = LineCipher.off) extends BaseStateMachine:
  import RegistryMachine.*
  private val storage = SimpleStateMachineStorage()
  private val state   = AtomicReference(Saved(Nil))
  private val log     = org.slf4j.LoggerFactory.getLogger(classOf[RegistryMachine])
  private val unreadable = AtomicLong(0)
  private val secured = AtomicReference(zstrawberries.security.SecurityState.empty)

  /** The projects (and the cluster version) after the last applied change. */
  def current: Saved = state.get

  /** Keys, users, settings and the audit log (protocol 6), after the last applied change. */
  def security: zstrawberries.security.SecurityState = secured.get

  /** The index of the last change applied on this node. */
  def appliedIndex: Long = Option(getLastAppliedTermIndex).fold(-1L)(_.getIndex)

  /** Changes skipped because this build could not read them (since this process started). */
  def unreadableEntries: Long = unreadable.get

  override def getStateMachineStorage: SimpleStateMachineStorage = storage

  // Encrypt what this node writes now: encryption on, and every node can read it.
  private def sealing: Boolean =
    cipher.writes && state.get.clusterVersion >= Protocol.encryption

  /** One change as it goes into the meta log: access control changes encrypted when on. */
  def encode(change: Change): String = change match
    case Change.Security(_) if sealing => cipher.seal(change.toJson)
    case _                             => change.toJson

  override def initialize(server: RaftServer, group: RaftGroupId, raft: RaftStorage): Unit =
    super.initialize(server, group, raft)
    storage.init(raft)
    load(storage.loadLatestSnapshot())

  override def reinitialize(): Unit = load(storage.loadLatestSnapshot())

  override def applyTransaction(trx: TransactionContext): CompletableFuture[Message] =
    val entry = trx.getLogEntry
    val raw   = entry.getStateMachineLogEntry.getLogData.toStringUtf8
    cipher.open(raw).left.map(_.message).flatMap(_.fromJson[Change]) match
      case Right(Change.Security(c)) =>
        secured.updateAndGet(s => zstrawberries.security.SecurityState.applyChange(s, c))
      case Right(change) => state.updateAndGet(s => applyTo(s, change))
      case Left(error)   =>
        // A change from a newer node (a newer protocol version). Writers only use new kinds
        // of changes once every node knows them, so this is loud: something is off.
        unreadable.incrementAndGet()
        Metrics.unreadable("meta", 1)
        log.warn(s"skipped project list change ${entry.getIndex} that this version can not read " +
          s"(written by a newer node?): $error")
    updateLastAppliedTermIndex(entry.getTerm, entry.getIndex)
    CompletableFuture.completedFuture(Message.EMPTY)

  override def takeSnapshot(): Long =
    val last = getLastAppliedTermIndex
    if last == null then -1L
    else
      val file = storage.getSnapshotFile(last.getTerm, last.getIndex)
      val seal = Option.when(sealing)((text: String) => cipher.seal(text))
      Files.writeString(file.toPath, ClusterSecurity.snapshot(state.get, secured.get, seal),
        UTF_8)
      val md5 = MD5FileUtil.computeAndSaveMd5ForFile(file)
      storage.updateLatestSnapshot(SingleFileSnapshotInfo(FileInfo(file.toPath, md5), last))
      last.getIndex

  private def load(snapshot: SingleFileSnapshotInfo): Unit =
    if snapshot != null then
      val text = Files.readString(snapshot.getFile.getPath, UTF_8)
      text.fromJson[Saved] match
        case Right(saved) =>
          state.set(saved)
          secured.set(ClusterSecurity.fromSnapshot(text, cipher, log.error(_)))
        case Left(error) =>
          unreadable.incrementAndGet()
          Metrics.unreadable("meta", 1)
          log.error(s"could not read the project list snapshot ${snapshot.getIndex}: $error")
      setLastAppliedTermIndex(snapshot.getTermIndex)

object RegistryMachine:
  /** One change to the list of projects. */
  enum Change derives JsonCodec:
    case Put(project: SavedProject) // created or changed
    case Remove(name: String)
    // Every node runs at least this protocol version (see Protocol). Never lowered.
    // New in protocol 1; written only after every node reported version 1 or higher.
    case SetClusterVersion(version: Int)
    // Access control and audit (see security/). New in protocol 6; written only after every
    // node reported version 6 or higher.
    case Security(change: zstrawberries.security.SecurityChange)

  def applyTo(saved: Saved, change: Change): Saved = change match
    case Change.Put(p) =>
      if saved.projects.exists(_.name == p.name) then saved.copy(projects = saved.projects.map(o => if o.name == p.name then p else o))
      else saved.copy(projects = saved.projects :+ p)
    case Change.Remove(name) => saved.copy(projects = saved.projects.filterNot(_.name == name))
    case Change.SetClusterVersion(v) => saved.copy(clusterVersion = saved.clusterVersion max v)
    case Change.Security(_)          => saved // kept beside the project list
