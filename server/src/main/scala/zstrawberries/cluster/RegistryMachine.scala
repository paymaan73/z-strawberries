// The meta group's replicated state: the organization's projects and their queues. Every node
// applies the same changes in the same order, so every node knows every project, and starts
// (or stops) its member of each project's own Raft group from it (see ClusterProjects).
package zstrawberries.cluster

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicReference
import org.apache.ratis.protocol.{Message, RaftGroupId}
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.storage.{FileInfo, RaftStorage}
import org.apache.ratis.statemachine.TransactionContext
import org.apache.ratis.statemachine.impl.{BaseStateMachine, SimpleStateMachineStorage, SingleFileSnapshotInfo}
import org.apache.ratis.util.MD5FileUtil
import zio.json.*
import zstrawberries.engine.Projects.{Saved, SavedProject}

final class RegistryMachine extends BaseStateMachine:
  import RegistryMachine.*
  private val storage = SimpleStateMachineStorage()
  private val state   = AtomicReference(Saved(Nil))
  private val log     = org.slf4j.LoggerFactory.getLogger(classOf[RegistryMachine])

  /** The projects after the last applied change. */
  def current: Saved = state.get

  override def getStateMachineStorage: SimpleStateMachineStorage = storage

  override def initialize(server: RaftServer, group: RaftGroupId, raft: RaftStorage): Unit =
    super.initialize(server, group, raft)
    storage.init(raft)
    load(storage.loadLatestSnapshot())

  override def reinitialize(): Unit = load(storage.loadLatestSnapshot())

  override def applyTransaction(trx: TransactionContext): CompletableFuture[Message] =
    val entry = trx.getLogEntry
    entry.getStateMachineLogEntry.getLogData.toStringUtf8.fromJson[Change] match
      case Right(change) => state.updateAndGet(s => applyTo(s, change))
      case Left(error)   => log.error(s"skipping unreadable registry entry ${entry.getIndex}: $error")
    updateLastAppliedTermIndex(entry.getTerm, entry.getIndex)
    CompletableFuture.completedFuture(Message.EMPTY)

  override def takeSnapshot(): Long =
    val last = getLastAppliedTermIndex
    if last == null then -1L
    else
      val file = storage.getSnapshotFile(last.getTerm, last.getIndex)
      Files.writeString(file.toPath, state.get.toJson, UTF_8)
      val md5 = MD5FileUtil.computeAndSaveMd5ForFile(file)
      storage.updateLatestSnapshot(SingleFileSnapshotInfo(FileInfo(file.toPath, md5), last))
      last.getIndex

  private def load(snapshot: SingleFileSnapshotInfo): Unit =
    if snapshot != null then
      Files.readString(snapshot.getFile.getPath, UTF_8).fromJson[Saved].foreach(state.set)
      setLastAppliedTermIndex(snapshot.getTermIndex)

object RegistryMachine:
  /** One change to the list of projects. */
  enum Change derives JsonCodec:
    case Put(project: SavedProject) // created or changed
    case Remove(name: String)

  def applyTo(saved: Saved, change: Change): Saved = change match
    case Change.Put(p) =>
      if saved.projects.exists(_.name == p.name) then saved.copy(projects = saved.projects.map(o => if o.name == p.name then p else o))
      else saved.copy(projects = saved.projects :+ p)
    case Change.Remove(name) => saved.copy(projects = saved.projects.filterNot(_.name == name))
