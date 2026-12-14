// One recorded side effect of a job (an HTTP call or an SQL query) and its undo state.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

@simpleEnum
enum UndoStatus derives JsonCodec, Schema:
  case NotNeeded  // the call itself failed, so there is nothing to undo
  case Pending    // the call worked; its undo runs if the job is stopped
  case Undone     // the undo ran and worked
  case UndoFailed // the undo ran and failed

final case class SideEffect(
    jobId: String,
    seq: Int,           // 1, 2, 3... in the order the job did them
    kind: String,       // "http" or "sql"
    name: String,
    startedAt: Long,    // epoch millis
    durationMs: Long,
    ok: Boolean,
    error: Option[String],
    undo: UndoStatus
) derives JsonCodec, Schema
