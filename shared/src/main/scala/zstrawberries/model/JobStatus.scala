// The life states of a job, from Scheduled/Enqueued to one of the final states.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

@simpleEnum // JSON: "Running" instead of {"Running":{}}
enum JobStatus derives JsonCodec, Schema:
  case Scheduled   // waits for its time (delay, runAt, every, cron)
  case Waiting     // a flow parent waiting for its children
  case Enqueued    // sits in a queue lane, waiting for a worker
  case Running     // a worker runs it right now
  case Succeeded
  case Failed
  case Stopped     // stopped by a user, side effects reverted
  case Interrupted // interrupted by a user, side effects kept
  case Cancelled   // lost a race (or a sibling failed), side effects reverted
  case Dropped     // a full bounded queue threw it away

  def isFinished: Boolean = this match
    case Succeeded | Failed | Stopped | Interrupted | Cancelled | Dropped => true
    case _                                                               => false
