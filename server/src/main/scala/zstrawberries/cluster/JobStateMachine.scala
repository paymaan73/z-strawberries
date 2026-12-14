// The replicated state. Raft gives every node the same log of committed batches in the same
// order; this class applies each batch to a MemoryState. Every node runs one, so every node
// has a full, up-to-date copy of all jobs, ready to take over when the leader goes away.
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
import scala.jdk.CollectionConverters.*
import zio.json.*
import zstrawberries.model.TimelineEvent
import zstrawberries.store.{LogEntry, MemoryState}

final class JobStateMachine(keepFinished: Int) extends BaseStateMachine:
  private val storage = SimpleStateMachineStorage()
  private val state   = AtomicReference(MemoryState.empty(keepFinished))
  private val log     = org.slf4j.LoggerFactory.getLogger(classOf[JobStateMachine])

  /** Called with the timeline events of every applied batch (feeds /events on this node). */
  @volatile var onEvents: List[TimelineEvent] => Unit = _ => ()

  /** The state after the last applied batch. */
  def current: MemoryState = state.get

  override def getStateMachineStorage: SimpleStateMachineStorage = storage

  override def initialize(server: RaftServer, group: RaftGroupId, raft: RaftStorage): Unit =
    super.initialize(server, group, raft)
    storage.init(raft)
    load(storage.loadLatestSnapshot())

  // Called when the leader sent us a snapshot because we were too far behind.
  override def reinitialize(): Unit = load(storage.loadLatestSnapshot())

  // One committed log entry = one batch of changes, as a JSON array of LogEntry.
  // Raft calls this on every node, one entry at a time, in log order.
  override def applyTransaction(trx: TransactionContext): CompletableFuture[Message] =
    val entry = trx.getLogEntry
    entry.getStateMachineLogEntry.getLogData.toStringUtf8.fromJson[List[LogEntry]] match
      case Right(batch) =>
        state.updateAndGet(s => batch.foldLeft(s)(LogEntry.applyTo))
        val events = batch.collect { case LogEntry.EventAdded(event) => event }
        if events.nonEmpty then onEvents(events)
      case Left(error)  => log.error(s"skipping unreadable log entry ${entry.getIndex}: $error")
    updateLastAppliedTermIndex(entry.getTerm, entry.getIndex)
    CompletableFuture.completedFuture(Message.EMPTY)

  // Raft calls this now and then; afterwards it can delete the log up to this point.
  // The snapshot has the same format as the single-node snapshot: one LogEntry per line.
  override def takeSnapshot(): Long =
    val last = getLastAppliedTermIndex
    if last == null then -1L
    else
      val file  = storage.getSnapshotFile(last.getTerm, last.getIndex)
      val lines = LogEntry.fromState(state.get).map(_.toJson).toList.asJava
      Files.write(file.toPath, lines, UTF_8)
      val md5 = MD5FileUtil.computeAndSaveMd5ForFile(file)
      storage.updateLatestSnapshot(SingleFileSnapshotInfo(FileInfo(file.toPath, md5), last))
      last.getIndex

  private def load(snapshot: SingleFileSnapshotInfo): Unit =
    if snapshot != null then
      val lines = Files.readAllLines(snapshot.getFile.getPath, UTF_8).asScala
      val empty = MemoryState.empty(keepFinished)
      val next  = lines.iterator.flatMap(_.fromJson[LogEntry].toOption).foldLeft(empty)(LogEntry.applyTo)
      state.set(next)
      setLastAppliedTermIndex(snapshot.getTermIndex)
