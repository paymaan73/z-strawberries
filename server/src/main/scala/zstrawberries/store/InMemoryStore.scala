// A JobStore that only lives in memory: fast, simple, lost on restart. Used by tests.
package zstrawberries.store

import zio.*
import zstrawberries.model.*

final class InMemoryStore(state: Ref[MemoryState]) extends JobStore:
  def save(job: Job): Task[Unit]                = state.update(_.saveJob(job))
  def update(job: Job): UIO[Unit]               = state.update(_.saveJob(job))
  def delete(id: String): Task[Unit]            = state.update(_.deleteJob(id))
  def addEvent(event: TimelineEvent): UIO[Unit] = state.update(_.addEvent(event))
  def saveSideEffect(s: SideEffect): UIO[Unit]  = state.update(_.saveEffect(s))
  def recordCall(c: RecordedCall): UIO[Unit]    = state.update(_.recordCall(c))

  def get(id: String): UIO[Option[Job]] = state.get.map(_.jobs.get(id))

  def byIdempotencyKey(key: String): UIO[Option[Job]] =
    state.get.map(_.jobs.values.find(_.idempotencyKey.contains(key)))

  def byUniqueKey(key: String): UIO[List[Job]] = state.get.map(_.byUniqueKey(key))

  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]] =
    state.get.map { s =>
      s.jobs.values
        .filter(job => queue.forall(_ == job.queue) && status.forall(_ == job.status))
        .toList
        .sortBy(job => (-job.createdAt, job.id)) // the id keeps jobs of the same millisecond in one order
        .take(limit)
    }

  def children(parentId: String): UIO[List[Job]] =
    state.get.map(_.jobs.values.filter(_.parentId.contains(parentId)).toList.sortBy(_.createdAt))

  def timeline(id: String): UIO[List[TimelineEvent]] =
    state.get.map(_.timelines.getOrElse(id, Vector.empty).toList)

  def sideEffects(id: String): UIO[List[SideEffect]] =
    state.get.map(_.effects.getOrElse(id, Vector.empty).toList)

  def recordedCalls(id: String): UIO[List[RecordedCall]] =
    state.get.map(_.calls.getOrElse(id, Vector.empty).toList)

  def unfinished: UIO[List[Job]] =
    state.get.map(_.jobs.values.filterNot(_.status.isFinished).toList.sortBy(_.createdAt))

  def topics: UIO[Option[List[TopicInfo]]] = state.get.map(_.topics.map(_.values.toList.sortBy(_.name)))
  def seedTopics(topics: List[TopicInfo]): Task[Unit] =
    state.update(s => topics.foldLeft(s.seedTopics)(_.saveTopic(_)))
  def saveTopic(topic: TopicInfo): Task[Unit] = state.update(_.saveTopic(topic))
  def deleteTopic(name: String): Task[Unit]   = state.update(_.deleteTopic(name))

  def scripts: UIO[List[ScriptWorker]]             = state.get.map(_.scripts.values.toList.sortBy(_.name))
  def saveScript(script: ScriptWorker): Task[Unit] = state.update(_.saveScript(script))
  def deleteScript(name: String): Task[Unit]       = state.update(_.deleteScript(name))

  def aiContext: UIO[Option[AssistantContext]] = state.get.map(_.aiContext)
  def saveAiContext(c: AssistantContext): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.AiContextSaved(c)))

  def pausedQueues: UIO[Map[String, Long]] = state.get.map(_.pausedQueues)
  def savePaused(queue: String, paused: Boolean, at: Long): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.QueuePaused(queue, paused, at)))

  def alerts: UIO[zstrawberries.alerts.AlertState] = state.get.map(_.alerts)
  def saveAlert(change: zstrawberries.alerts.AlertChange): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.AlertChanged(change)))

  def circuits: UIO[zstrawberries.engine.CircuitBook] = state.get.map(_.circuits)
  def saveCircuit(change: zstrawberries.engine.CircuitChange): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.CircuitChanged(change)))

  def schemas: UIO[zstrawberries.schemas.SchemaState] = state.get.map(_.schemas)
  def saveSchema(change: zstrawberries.schemas.SchemaChange): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.SchemaChanged(change)))

  def recordFailure(f: AttemptFailure): UIO[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.AttemptFailed(f)))
  def failures(id: String): UIO[List[AttemptFailure]] =
    state.get.map(_.failures.getOrElse(id, Vector.empty).toList)

  def errors: UIO[zstrawberries.engine.ErrorBook] = state.get.map(_.errors)
  def saveError(change: zstrawberries.engine.ErrorChange): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.ErrorChanged(change)))

  def webhooks: UIO[zstrawberries.engine.WebhookBook] = state.get.map(_.webhooks)
  def saveWebhook(change: zstrawberries.engine.WebhookChange): Task[Unit] =
    state.update(s => LogEntry.applyTo(s, LogEntry.WebhookChanged(change)))

  def waitingSince: UIO[Map[String, (Int, Long)]] =
    state.get.map { s =>
      val out = scala.collection.mutable.HashMap.empty[String, (Int, Long)]
      s.jobs.valuesIterator.foreach { j =>
        if j.status == JobStatus.Enqueued then
          out.updateWith(j.queue) {
            case Some((n, oldest)) => Some((n + 1, oldest.min(j.updatedAt)))
            case None              => Some((1, j.updatedAt))
          }
      }
      out.toMap
    }

  /** The whole state at once (used by the log store to write a snapshot). */
  def snapshot: UIO[MemoryState] = state.get

object InMemoryStore:
  def make(keepFinished: Int = 10000): UIO[InMemoryStore] =
    Ref.make(MemoryState.empty(keepFinished)).map(InMemoryStore(_))

  val layer: ULayer[JobStore] = ZLayer.fromZIO(make())
