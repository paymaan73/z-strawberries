// Replaying a job for debugging (docs/replay.md). In the code this is a "rehearsal", so it is
// not mixed up with the log replay on start (store/Replay). A finished job is run again in a
// sandbox: its HTTP calls and SQL queries are answered from what the job recorded when it
// ran (RecordedCall), the result is compared with the original run step by step.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

/** One outside call a job made through ctx.tools (an HTTP call or an SQL statement), with
  * its answer. `attempt` counts over every run of the job (a retry by hand goes on
  * counting), so the calls of the last attempt are those with the highest number. `effect`
  * is the side effect (ctx.http or ctx.sql) the call ran in, if any; `undo` marks calls made
  * by an undo. Texts longer than the recording limits are cut and `truncated` is set.
  * `status`: the HTTP status of a call that failed with a non-2xx answer, so a replay fails
  * it the same way (and the error code compares with the original run). */
final case class RecordedCall(
    jobId: String,
    n: Int,             // 1, 2, 3... in the order the job made them, over all its runs
    attempt: Int,
    kind: String,       // "http" or "sql"
    method: String,     // http: POST; sql: execute (a change) or query (a SELECT)
    target: String,     // http: the URL; sql: the statement, white space collapsed
    body: String,       // http: the request body; sql: the parameters as a JSON array
    response: Option[String], // http: the response body; sql: rows changed, or rows as JSON
    ok: Boolean,
    error: Option[String],
    startedAt: Long,    // epoch millis
    durationMs: Long,
    effect: Option[Int] = None,
    undo: Boolean = false,
    truncated: Boolean = false,
    status: Option[Int] = None
) derives JsonCodec, Schema:
  /** What a replayed call must equal to get this call's answer. */
  def key: String = RecordedCall.key(kind, method, target, body)

object RecordedCall:
  def key(kind: String, method: String, target: String, body: String): String =
    s"$kind $method $target\n$body"

/** How a call made by a replay was answered. */
@simpleEnum
enum CallMatch derives JsonCodec, Schema:
  case InOrder        // the next recorded call of the last attempt
  case OutOfOrder     // a recorded call of the last attempt, but not the next one
  case EarlierAttempt // a recorded call of an earlier attempt
  case Blocked        // no recorded call matched: the call failed with replay_blocked
  case Live           // no recorded call matched and live calls were allowed: it really ran

/** One call the replay made, and what answered it. */
final case class RehearsalStep(
    n: Int,
    kind: String,
    method: String,
    target: String,
    body: String,
    outcome: CallMatch,
    recorded: Option[RecordedCall], // the recorded call that answered it
    response: Option[String],
    ok: Boolean,
    error: Option[String],
    startedAt: Long,
    durationMs: Long,
    effect: Option[Int] = None,
    note: Option[String] = None,
    nearest: Option[RecordedCall] = None // for a call nothing answered: the recorded call
                                         // it most likely stands for, to compare with
) derives JsonCodec, Schema

/** What to replay. Without a payload the job's own is used; `handler` runs another handler
  * (a new version) on it; `fresh` ignores the steps the job saved (ctx.step), so every
  * step runs again; `allowLive` lets calls that match no recording really run. */
final case class RehearsalRequest(
    payload: Option[Map[String, String]] = None,
    handler: Option[String] = None,
    allowLive: Boolean = false,
    fresh: Boolean = false
) derives JsonCodec, Schema

object RehearsalRequest:
  /** A payload written as a JSON object (a file, the dashboard's editor). Values that are
    * not text are kept as their JSON ({"amount": 5} gives amount -> "5"). */
  def payloadFrom(text: String): Either[String, Map[String, String]] =
    text.fromJson[zio.json.ast.Json.Obj].left.map(e => s"not a JSON object: $e").map(
      _.fields.toList.map {
        case (k, zio.json.ast.Json.Str(v)) => k -> v
        case (k, other)                    => k -> other.toJson
      }.toMap)

@simpleEnum
enum RehearsalStatus derives JsonCodec, Schema:
  case Succeeded, Failed, TimedOut

/** The original run, for the comparison. */
final case class RehearsalOriginal(
    status: JobStatus,
    error: Option[String],
    errorCode: Option[String],
    attempts: Int,
    runtimeMs: Option[Long],
    lastAttempt: Option[Int], // the attempt number (as in RecordedCall) the replay follows
    calls: Int                // calls recorded in that attempt
) derives JsonCodec, Schema

/** One replay and its result. Kept in memory on the node that ran it, until `expiresAt`. */
final case class Rehearsal(
    id: String,
    jobId: String,
    handler: String,
    payload: Map[String, String],
    editedKeys: List[String],  // payload keys added, changed or removed against the job's
    handlerChanged: Boolean,
    allowLive: Boolean,
    fresh: Boolean,
    by: String,
    startedAt: Long,
    durationMs: Long,
    status: RehearsalStatus,
    error: Option[String],
    errorCode: Option[String],
    steps: List[RehearsalStep],
    missing: List[RecordedCall], // calls of the last attempt the replay did not make
    original: RehearsalOriginal,
    timeline: List[TimelineEvent],
    expiresAt: Long,
    promotedAt: Option[Long] = None
) derives JsonCodec, Schema:
  def edited: Boolean = editedKeys.nonEmpty || handlerChanged
  def blocked: Int    = steps.count(_.outcome == CallMatch.Blocked)
  def live: Int       = steps.count(_.outcome == CallMatch.Live)

/** A replay in a list. */
final case class RehearsalSummary(
    id: String,
    jobId: String,
    handler: String,
    status: RehearsalStatus,
    edited: Boolean,
    allowLive: Boolean,
    startedAt: Long,
    durationMs: Long,
    steps: Int,
    blocked: Int,
    live: Int,
    by: String,
    promotedAt: Option[Long] = None
) derives JsonCodec, Schema

object RehearsalSummary:
  def of(r: Rehearsal): RehearsalSummary =
    RehearsalSummary(r.id, r.jobId, r.handler, r.status, r.edited, r.allowLive, r.startedAt,
      r.durationMs, r.steps.size, r.blocked, r.live, r.by, r.promotedAt)
