// One line in the life story of a job: what happened and when.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

@simpleEnum
enum EventKind derives JsonCodec, Schema:
  case Enqueued, Scheduled, Started, Log, Progress
  case SideEffectStarted, SideEffectFinished
  case Retrying, Succeeded, Failed, TimedOut
  case Stopped, Reverted, Interrupted, Cancelled, Dropped, Deleted
  case ChildAdded, Recovered, Rescheduled, Checkpoint, FollowUp

final case class TimelineEvent(
    jobId: String,
    at: Long,          // epoch millis
    kind: EventKind,
    message: String
) derives JsonCodec, Schema
