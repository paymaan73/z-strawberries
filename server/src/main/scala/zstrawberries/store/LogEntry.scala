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
  case AiContextSaved(context: AssistantContext) // the assistant's business context (docs/ai.md)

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
    case AiContextSaved(c)   => state.copy(aiContext = Option.when(c.text.nonEmpty)(c))

  /** The whole state as entries: this is what a snapshot file contains. */
  def fromState(state: MemoryState): Iterator[LogEntry] =
    val jobs    = state.jobs.values.toVector.sortBy(_.updatedAt).iterator.map(JobSaved(_))
    val events  = state.timelines.valuesIterator.flatten.map(EventAdded(_))
    val effects = state.effects.valuesIterator.flatten.map(EffectSaved(_))
    val topics  = state.topics.iterator.flatMap(all => Iterator(TopicsSeeded(0L)) ++ all.values.map(TopicSaved(_)))
    val scripts = state.scripts.valuesIterator.map(ScriptSaved(_))
    val context = state.aiContext.iterator.map(AiContextSaved(_))
    topics ++ scripts ++ context ++ jobs ++ events ++ effects
