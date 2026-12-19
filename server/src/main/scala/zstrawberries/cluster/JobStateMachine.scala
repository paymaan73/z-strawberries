// The replicated state. Raft gives every node the same log of committed batches in the same
// order; this class applies each batch to a MemoryState. Every node runs one, so every node
// has a full, up-to-date copy of all jobs, ready to take over when the leader goes away.
//
// A batch is decoded change by change: a change this build does not know (written by a
// newer node) is skipped alone, counted and logged, and the rest of the batch is applied.
// Before, one unknown change dropped its whole batch without a trace in the metrics.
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
import scala.jdk.CollectionConverters.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.TimelineEvent
import zstrawberries.store.{LineCipher, LogEntry, MemoryState}

/** `cipher` encrypts batches and snapshot lines once `clusterVersion` has reached
  * Protocol.encryption (older nodes could not read them); it always reads both kinds. */
final class JobStateMachine(keepFinished: Int, cipher: LineCipher = LineCipher.off,
    clusterVersion: () => Int = () => 0) extends BaseStateMachine:
  import JobStateMachine.*
  private val storage    = SimpleStateMachineStorage()
  private val state      = AtomicReference(MemoryState.empty(keepFinished))
  private val release    = AtomicReference(Option.empty[Release])
  private val unreadable = AtomicLong(0)
  private val log        = org.slf4j.LoggerFactory.getLogger(classOf[JobStateMachine])

  /** Called with the timeline events of every applied batch (feeds /events on this node). */
  @volatile var onEvents: List[TimelineEvent] => Unit = _ => ()

  /** The group's name in logs and metrics (the project); set when the node joins it. */
  @volatile var name: String = "?"

  /** The state after the last applied batch. */
  def current: MemoryState = state.get

  /** Changes skipped because this build could not read them (since this process started). */
  def unreadableEntries: Long = unreadable.get

  // Encrypt what this node writes now: encryption on, and every node can read it.
  private def sealing: Boolean = cipher.writes && clusterVersion() >= Protocol.encryption

  /** One batch as it goes into the Raft log: JSON, encrypted when that is on. */
  def encode(entries: List[LogEntry]): String =
    val text = entries.toJson
    if sealing then cipher.seal(text) else text

  // The plain text of a log entry or snapshot line, or None (counted, logged) if this node
  // lacks the key: every node needs the same keys (docs/encryption.md).
  private def opened(text: String, where: String): Option[String] =
    cipher.open(text) match
      case Right(plain) => Some(plain)
      case Left(problem) =>
        log.error(s"project $name: $where: ${problem.message}")
        None

  /** True when a leader in `term` may start its engine without waiting out a lease: the last
    * leader released its lease, and nothing from any other term was applied after that. */
  def releasedFor(term: Long): Boolean = release.get.exists(_.cleanFor(term))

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
    val entry          = trx.getLogEntry
    val raw            = entry.getStateMachineLogEntry.getLogData.toStringUtf8
    val (batch, bad)   = opened(raw, s"log entry ${entry.getIndex}").fold((Nil, 1))(decode)
    if bad > 0 then skipped(bad, s"log entry ${entry.getIndex}")
    state.updateAndGet(s => batch.foldLeft(s)(LogEntry.applyTo))
    release.updateAndGet(r => Release.next(r, entry.getTerm, entry.getIndex, batch))
    val events = batch.collect { case LogEntry.EventAdded(event) => event }
    if events.nonEmpty then onEvents(events)
    updateLastAppliedTermIndex(entry.getTerm, entry.getIndex)
    CompletableFuture.completedFuture(Message.EMPTY)

  private def skipped(count: Int, where: String): Unit =
    unreadable.addAndGet(count)
    log.warn(s"project $name: skipped $count change(s) in $where that this version can not read " +
      "(written by a newer node?); this node's copy may now differ: upgrade it")
    Metrics.unreadable(name, count)

  // Raft calls this now and then; afterwards it can delete the log up to this point.
  // The snapshot has the same format as the single-node snapshot: one LogEntry per line.
  override def takeSnapshot(): Long =
    val last = getLastAppliedTermIndex
    if last == null then -1L
    else
      val file  = storage.getSnapshotFile(last.getTerm, last.getIndex)
      val seal  = sealing
      val lines = LogEntry.fromState(state.get).map { e =>
        val json = e.toJson
        if seal then cipher.seal(json) else json
      }.toList.asJava
      Files.write(file.toPath, lines, UTF_8)
      val md5 = MD5FileUtil.computeAndSaveMd5ForFile(file)
      storage.updateLatestSnapshot(SingleFileSnapshotInfo(FileInfo(file.toPath, md5), last))
      last.getIndex

  private def load(snapshot: SingleFileSnapshotInfo): Unit =
    // A snapshot keeps no release marker: the next leader waits out the lease, as always.
    release.set(None)
    if snapshot != null then
      val lines = Files.readAllLines(snapshot.getFile.getPath, UTF_8).asScala
      val empty = MemoryState.empty(keepFinished)
      var bad   = 0
      val next  = lines.iterator.filter(_.nonEmpty).flatMap { line =>
        val read =
          opened(line, s"snapshot ${snapshot.getIndex}").flatMap(_.fromJson[LogEntry].toOption)
        if read.isEmpty then bad += 1
        read
      }.foldLeft(empty)(LogEntry.applyTo)
      if bad > 0 then skipped(bad, s"snapshot ${snapshot.getIndex}")
      state.set(next)
      setLastAppliedTermIndex(snapshot.getTermIndex)

object JobStateMachine:
  /** The readable changes of one batch, and how many could not be read. The usual case (all
    * readable) is decoded in one go; only a batch with a problem is decoded change by change. */
  def decode(text: String): (List[LogEntry], Int) =
    text.fromJson[List[LogEntry]] match
      case Right(all) => (all, 0)
      case Left(_) =>
        text.fromJson[List[Json]] match
          case Left(_) => (Nil, 1) // not even a JSON array: the whole entry is lost
          case Right(items) =>
            val read = items.map(_.as[LogEntry].toOption)
            (read.flatten, read.count(_.isEmpty))

  /**
   * The last lease release marker and what was applied after it.
   *
   * A leader runs jobs only after it has committed batches in its own term (LeaderEngine
   * commits one, waits, commits another). So if every batch after the marker belongs to
   * the term of the leader that is about to start, no other leader ran a job since the old
   * one released its lease, and the new one may start at once.
   */
  final case class Release(term: Long, index: Long, laterTerm: Option[Long], mixed: Boolean):
    def cleanFor(current: Long): Boolean = !mixed && laterTerm.forall(_ == current)

  object Release:
    def next(last: Option[Release], term: Long, index: Long, batch: List[LogEntry]): Option[Release] =
      batch.collect { case m: LogEntry.LeaseReleased => m }.lastOption match
        case Some(_) => Some(Release(term, index, None, mixed = false))
        case None => last.map { r =>
          r.laterTerm match
            case None                   => r.copy(laterTerm = Some(term))
            case Some(t) if t == term   => r
            case Some(_)                => r.copy(mixed = true)
        }

/** Counters for what a cluster node could not read. */
object Metrics:
  import zio.*
  import zio.metrics.*
  private val unreadableTotal = Metric.counter("zstrawberries_raft_unreadable_entries_total")

  // Called from Ratis' threads, outside any ZIO fiber.
  def unreadable(group: String, count: Int): Unit =
    Unsafe.unsafe(implicit u =>
      Runtime.default.unsafe.run(unreadableTotal.tagged("group", group).incrementBy(count.toLong)).getOrThrow())
