// One line of the on-disk log: one change to the state, written as JSON.
package zstrawberries.store

import zio.json.*
import zstrawberries.model.*

enum LogEntry derives JsonCodec:
  case JobSaved(job: Job)
  case JobDeleted(id: String)
  case EventAdded(event: TimelineEvent)
  case EffectSaved(effect: SideEffect)

object LogEntry:
  /** Replaying the log = applying every entry, in order, to the state. */
  def applyTo(state: MemoryState, entry: LogEntry): MemoryState = entry match
    case JobSaved(job)       => state.saveJob(job)
    case JobDeleted(id)      => state.deleteJob(id)
    case EventAdded(event)   => state.addEvent(event)
    case EffectSaved(effect) => state.saveEffect(effect)

  /** The whole state as entries: this is what a snapshot file contains. */
  def fromState(state: MemoryState): Iterator[LogEntry] =
    val jobs    = state.jobs.values.toVector.sortBy(_.updatedAt).iterator.map(JobSaved(_))
    val events  = state.timelines.valuesIterator.flatten.map(EventAdded(_))
    val effects = state.effects.valuesIterator.flatten.map(EffectSaved(_))
    jobs ++ events ++ effects
