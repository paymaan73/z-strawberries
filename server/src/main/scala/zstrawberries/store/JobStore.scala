// Where jobs, their timelines and their side effects are kept.
package zstrawberries.store

import zio.*
import zstrawberries.model.*

trait JobStore:
  /** Saves a job and WAITS until it is safely stored (used for new jobs). */
  def save(job: Job): Task[Unit]

  /** Saves a changed job in the background, in order (used for status changes). */
  def update(job: Job): UIO[Unit]

  /** Deletes a job and waits until the delete is stored. */
  def delete(id: String): Task[Unit]

  def addEvent(event: TimelineEvent): UIO[Unit]
  def saveSideEffect(effect: SideEffect): UIO[Unit]

  /** Keeps an outside call of a job for replays (in the background, like an event). */
  def recordCall(call: RecordedCall): UIO[Unit]

  def get(id: String): UIO[Option[Job]]
  /** The job enqueued with this idempotency key, if it still exists. */
  def byIdempotencyKey(key: String): UIO[Option[Job]]
  /** The remembered jobs with this unique key (finished ones too, until retention drops them). */
  def byUniqueKey(key: String): UIO[List[Job]]
  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]]
  def children(parentId: String): UIO[List[Job]]
  def timeline(id: String): UIO[List[TimelineEvent]]
  def sideEffects(id: String): UIO[List[SideEffect]]
  /** The recorded outside calls of a job, in the order it made them. */
  def recordedCalls(id: String): UIO[List[RecordedCall]]

  /** Jobs that still have work to do: used for crash recovery on start. */
  def unfinished: UIO[List[Job]]

  /** The hub topics, or None if they were never stored (a new data dir). */
  def topics: UIO[Option[List[TopicInfo]]]

  /** Stores the first set of topics: from now on topics come from the store. */
  def seedTopics(topics: List[TopicInfo]): Task[Unit]

  /** Saves a new or changed topic and waits until it is stored. */
  def saveTopic(topic: TopicInfo): Task[Unit]

  def deleteTopic(name: String): Task[Unit]

  /** The script workers, by name order. */
  def scripts: UIO[List[ScriptWorker]]

  /** Saves a new or changed script worker and waits until it is stored. */
  def saveScript(script: ScriptWorker): Task[Unit]

  def deleteScript(name: String): Task[Unit]

  /** The assistant's business context, if one was saved (docs/ai.md). */
  def aiContext: UIO[Option[AssistantContext]]

  /** Saves it and waits until it is stored; empty text removes it. */
  def saveAiContext(context: AssistantContext): Task[Unit]

  /** Paused queues of this project, with the time each was paused. */
  def pausedQueues: UIO[Map[String, Long]]

  /** Pauses or resumes a queue and waits until it is stored. */
  def savePaused(queue: String, paused: Boolean, at: Long): Task[Unit]

  /** The project's alert rules, channels and incidents (docs/alerts.md). */
  def alerts: UIO[zstrawberries.alerts.AlertState]

  /** Changes them and waits until the change is stored. */
  def saveAlert(change: zstrawberries.alerts.AlertChange): Task[Unit]

  /** The project's circuit breaker settings and forced states (docs/circuit-breaker.md). */
  def circuits: UIO[zstrawberries.engine.CircuitBook]

  /** Changes them and waits until the change is stored. */
  def saveCircuit(change: zstrawberries.engine.CircuitChange): Task[Unit]

  /** The project's payload schema settings, pins and versions (docs/schemas.md). */
  def schemas: UIO[zstrawberries.schemas.SchemaState]

  /** Changes them and waits until the change is stored. */
  def saveSchema(change: zstrawberries.schemas.SchemaChange): Task[Unit]

  /** Stores a failed attempt and counts it in its error group (docs/errors.md), in the
    * background like an event. */
  def recordFailure(failure: AttemptFailure): UIO[Unit]

  /** The newest failed attempts of a job, oldest first. */
  def failures(id: String): UIO[List[AttemptFailure]]

  /** The project's error groups (docs/errors.md). */
  def errors: UIO[zstrawberries.engine.ErrorBook]

  /** Changes a group's status and waits until the change is stored. */
  def saveError(change: zstrawberries.engine.ErrorChange): Task[Unit]

  /** The project's webhook signing secrets (docs/rails.md). */
  def webhooks: UIO[zstrawberries.engine.WebhookBook]

  /** Changes them and waits until the change is stored. */
  def saveWebhook(change: zstrawberries.engine.WebhookChange): Task[Unit]

  /** For every queue with Enqueued jobs: how many and since when the oldest waits (the time
    * it was last enqueued). One pass over the jobs; used by the saturation metrics. */
  def waitingSince: UIO[Map[String, (Int, Long)]]

  /** True when the write line is full and new jobs would wait in memory for the disk. Only
    * the log store has such a line; the others are never full. */
  def writesFull: Boolean = false
