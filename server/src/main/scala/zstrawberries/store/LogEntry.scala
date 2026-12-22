// One line of the on-disk log: one change to the state, written as JSON.
package zstrawberries.store

import zio.json.*
import zstrawberries.model.*

enum LogEntry derives JsonCodec:
  case JobSaved(job: Job)
  case JobDeleted(id: String)
  case EventAdded(event: TimelineEvent)
  case EffectSaved(effect: SideEffect)
  case TopicSaved(topic: TopicInfo)   // a topic created or changed (with its subscribers)
  case TopicDeleted(name: String)
  case TopicsSeeded(at: Long)         // topics are managed in the log from now on
  case ScriptSaved(script: ScriptWorker) // a script worker created or changed
  case ScriptDeleted(name: String)
  // Cluster mode only: the project's leader stopped its engine and gave up its lease in
  // `term`, so the next leader may start at once (see LeaderEngine). Changes no state.
  // Written only when every node knows it (cluster version 1, see cluster/Protocol).
  case LeaseReleased(node: String, term: Long)
  case AiContextSaved(context: AssistantContext) // the assistant's business context (docs/ai.md)
  // A queue paused (no job starts) or resumed, kept in the project's own log so a restart or
  // a new leader keeps it. Written only from cluster version 3 (see cluster/Protocol).
  case QueuePaused(queue: String, paused: Boolean, at: Long)
  // Alert rules, channels and incidents (docs/alerts.md). From cluster version 5.
  case AlertChanged(change: zstrawberries.alerts.AlertChange)
  // Circuit breaker settings and states set by hand (docs/circuit-breaker.md). From cluster
  // version 8.
  case CircuitChanged(change: zstrawberries.engine.CircuitChange)
  // An outside call a job made, with its answer, for replays (docs/replay.md). From cluster
  // version 9 (see cluster/Protocol).
  case CallRecorded(call: RecordedCall)
  // Payload schema settings, pins and versions (docs/schemas.md). From cluster version 10.
  case SchemaChanged(change: zstrawberries.schemas.SchemaChange)
  // A failed attempt: kept with its job and counted in its error group (docs/errors.md).
  // From cluster version 11, as are the three below.
  case AttemptFailed(failure: AttemptFailure)
  // A failed attempt kept with its job as a snapshot writes it: counted in no group (the
  // snapshot writes the groups whole).
  case FailureKept(failure: AttemptFailure)
  // An error group's status set by hand, or a whole group (snapshot).
  case ErrorChanged(change: zstrawberries.engine.ErrorChange)
  // The project's webhook signing secrets (docs/rails.md).
  case WebhookChanged(change: zstrawberries.engine.WebhookChange)

object LogEntry:
  /** Replaying the log = applying every entry, in order, to the state. */
  def applyTo(state: MemoryState, entry: LogEntry): MemoryState = entry match
    case JobSaved(job)       => state.saveJob(job)
    case JobDeleted(id)      => state.deleteJob(id)
    case EventAdded(event)   => state.addEvent(event)
    case EffectSaved(effect) => state.saveEffect(effect)
    case TopicSaved(topic)   => state.saveTopic(topic)
    case TopicDeleted(name)  => state.deleteTopic(name)
    case TopicsSeeded(_)     => state.seedTopics
    case ScriptSaved(script) => state.saveScript(script)
    case ScriptDeleted(name) => state.deleteScript(name)
    case LeaseReleased(_, _) => state
    case AiContextSaved(c)   => state.copy(aiContext = Option.when(c.text.nonEmpty)(c))
    case QueuePaused(q, on, at) =>
      val paused = if on then state.pausedQueues.updated(q, at) else state.pausedQueues - q
      state.copy(pausedQueues = paused)
    case AlertChanged(c) => state.copy(alerts = state.alerts.applied(c))
    case CircuitChanged(c) => state.copy(circuits = state.circuits.applied(c))
    case CallRecorded(c) => state.recordCall(c)
    case SchemaChanged(c) => state.copy(schemas = state.schemas.applied(c))
    case AttemptFailed(f) => state.attemptFailed(f)
    case FailureKept(f) => state.keepFailure(f)
    case ErrorChanged(c) => state.copy(errors = state.errors.applied(c))
    case WebhookChanged(c) => state.copy(webhooks = state.webhooks.applied(c))

  /** The whole state as entries: this is what a snapshot file contains. */
  def fromState(state: MemoryState): Iterator[LogEntry] =
    val jobs    = state.jobs.values.toVector.sortBy(_.updatedAt).iterator.map(JobSaved(_))
    val events  = state.timelines.valuesIterator.flatten.map(EventAdded(_))
    val effects = state.effects.valuesIterator.flatten.map(EffectSaved(_))
    val calls   = state.calls.valuesIterator.flatten.map(CallRecorded(_))
    val topics  = state.topics.iterator.flatMap(all => Iterator(TopicsSeeded(0L)) ++ all.values.map(TopicSaved(_)))
    val scripts = state.scripts.valuesIterator.map(ScriptSaved(_))
    val context = state.aiContext.iterator.map(AiContextSaved(_))
    val paused  = state.pausedQueues.iterator.map((q, at) => QueuePaused(q, paused = true, at))
    val alerts  = state.alerts.changes.map(AlertChanged(_))
    val circuits = state.circuits.changes.map(CircuitChanged(_))
    val schemas  = state.schemas.changes.map(SchemaChanged(_))
    val webhooks = state.webhooks.changes.map(WebhookChanged(_))
    // The failures kept with jobs after the jobs; the groups after those, whole.
    val failures = state.failures.valuesIterator.flatten.map(FailureKept(_))
    val errors   = state.errors.changes.map(ErrorChanged(_))
    topics ++ scripts ++ context ++ paused ++ alerts ++ circuits ++ schemas ++ webhooks ++ jobs ++
      events ++ effects ++ calls ++ failures ++ errors
