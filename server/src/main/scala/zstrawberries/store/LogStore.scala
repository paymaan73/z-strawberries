// A JobStore that keeps everything in memory AND appends every change to a log on disk.
package zstrawberries.store

import zio.*
import zstrawberries.model.*
import zstrawberries.store.LogEntry.*

final class LogStore(memory: InMemoryStore, writer: BatchWriter[LogEntry], lock: Semaphore)
    extends JobStore:

  // Change memory and put the log entry in line as one step, so the log has the
  // same order as memory. Returns the promise that completes after the fsync.
  private def change(inMemory: UIO[Unit], entry: LogEntry): UIO[Promise[Throwable, Unit]] =
    lock.withPermit(inMemory *> writer.offer(entry))

  def save(job: Job): Task[Unit] = change(memory.update(job), JobSaved(job)).flatMap(_.await)
  def update(job: Job): UIO[Unit] = change(memory.update(job), JobSaved(job)).unit
  def delete(id: String): Task[Unit] =
    change(memory.delete(id).orDie, JobDeleted(id)).flatMap(_.await)

  def addEvent(event: TimelineEvent): UIO[Unit] =
    change(memory.addEvent(event), EventAdded(event)).unit

  def saveSideEffect(effect: SideEffect): UIO[Unit] =
    change(memory.saveSideEffect(effect), EffectSaved(effect)).unit

  def recordCall(call: RecordedCall): UIO[Unit] =
    change(memory.recordCall(call), CallRecorded(call)).unit

  // Every read is served from memory.
  def get(id: String): UIO[Option[Job]] = memory.get(id)
  def byIdempotencyKey(key: String): UIO[Option[Job]] = memory.byIdempotencyKey(key)
  def byUniqueKey(key: String): UIO[List[Job]]        = memory.byUniqueKey(key)
  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]] =
    memory.list(queue, status, limit)
  def children(parentId: String): UIO[List[Job]]       = memory.children(parentId)
  def timeline(id: String): UIO[List[TimelineEvent]]   = memory.timeline(id)
  def sideEffects(id: String): UIO[List[SideEffect]]   = memory.sideEffects(id)
  def recordedCalls(id: String): UIO[List[RecordedCall]] = memory.recordedCalls(id)
  def unfinished: UIO[List[Job]]                       = memory.unfinished
  def topics: UIO[Option[List[TopicInfo]]]             = memory.topics

  def seedTopics(topics: List[TopicInfo]): Task[Unit] =
    Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS).flatMap { now =>
      change(memory.seedTopics(Nil).orDie, TopicsSeeded(now)).flatMap(_.await) *>
        ZIO.foreachDiscard(topics)(saveTopic)
    }
  def saveTopic(topic: TopicInfo): Task[Unit] =
    change(memory.saveTopic(topic).orDie, TopicSaved(topic)).flatMap(_.await)
  def deleteTopic(name: String): Task[Unit] =
    change(memory.deleteTopic(name).orDie, TopicDeleted(name)).flatMap(_.await)

  def scripts: UIO[List[ScriptWorker]] = memory.scripts
  override def writesFull: Boolean      = writer.full
  def saveScript(script: ScriptWorker): Task[Unit] =
    change(memory.saveScript(script).orDie, ScriptSaved(script)).flatMap(_.await)
  def deleteScript(name: String): Task[Unit] =
    change(memory.deleteScript(name).orDie, ScriptDeleted(name)).flatMap(_.await)

  def aiContext: UIO[Option[AssistantContext]] = memory.aiContext
  def saveAiContext(c: AssistantContext): Task[Unit] =
    change(memory.saveAiContext(c).orDie, AiContextSaved(c)).flatMap(_.await)

  def pausedQueues: UIO[Map[String, Long]] = memory.pausedQueues
  def savePaused(queue: String, paused: Boolean, at: Long): Task[Unit] =
    change(memory.savePaused(queue, paused, at).orDie, QueuePaused(queue, paused, at))
      .flatMap(_.await)
  def waitingSince: UIO[Map[String, (Int, Long)]] = memory.waitingSince

  def alerts: UIO[zstrawberries.alerts.AlertState] = memory.alerts
  def saveAlert(c: zstrawberries.alerts.AlertChange): Task[Unit] =
    change(memory.saveAlert(c).orDie, AlertChanged(c)).flatMap(_.await)

  def circuits: UIO[zstrawberries.engine.CircuitBook] = memory.circuits
  def saveCircuit(c: zstrawberries.engine.CircuitChange): Task[Unit] =
    change(memory.saveCircuit(c).orDie, CircuitChanged(c)).flatMap(_.await)

  def schemas: UIO[zstrawberries.schemas.SchemaState] = memory.schemas
  def saveSchema(c: zstrawberries.schemas.SchemaChange): Task[Unit] =
    change(memory.saveSchema(c).orDie, SchemaChanged(c)).flatMap(_.await)

  def recordFailure(f: AttemptFailure): UIO[Unit] =
    change(memory.recordFailure(f), AttemptFailed(f)).unit
  def failures(id: String): UIO[List[AttemptFailure]] = memory.failures(id)

  def errors: UIO[zstrawberries.engine.ErrorBook] = memory.errors
  def saveError(c: zstrawberries.engine.ErrorChange): Task[Unit] =
    change(memory.saveError(c).orDie, ErrorChanged(c)).flatMap(_.await)

  def webhooks: UIO[zstrawberries.engine.WebhookBook] = memory.webhooks
  def saveWebhook(c: zstrawberries.engine.WebhookChange): Task[Unit] =
    change(memory.saveWebhook(c).orDie, WebhookChanged(c)).flatMap(_.await)

object LogStore:
  /** Replays the files in the data dir, then starts the batch writer. */
  def make(config: LogStoreConfig): ZIO[Scope, Throwable, LogStore] =
    val files = SegmentFiles(config.dir)
    for
      replay  <- Replay.run(files, config.keepFinished, config.cipher)
      _       <- ZIO.logInfo(
                   s"log replayed: ${replay.goodLines} lines, ${replay.badLines} bad, " +
                     s"${replay.state.jobs.size} jobs in memory"
                 )
      memory  <- Ref.make(replay.state).map(InMemoryStore(_))
      first   <- files.open(replay.lastFile + 1)
      current <- Ref.make(first)
      _       <- ZIO.addFinalizer(current.get.map(_.close()))
      appender = SegmentAppender(files, config, memory, current)
      writer  <- BatchWriter.make(config.batchSize, config.batchWait)(appender.appendBatch)
      lock    <- Semaphore.make(1)
    yield LogStore(memory, writer, lock)

  def layer(config: LogStoreConfig): ZLayer[Any, Throwable, JobStore] =
    ZLayer.scoped(make(config))
