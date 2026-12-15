// A job: which handler to run, with which payload, in which queue, and how it is going.
package zstrawberries.model

import zio.json.*
import zio.schema.*

final case class Job(
    id: String,
    queue: String,
    handler: String,
    payload: Map[String, String],
    key: Option[String],          // partition key: same key = same lane = in order
    status: JobStatus,
    attempts: Int,
    progress: Int,                // 0..100, set by the handler with ctx.progress
    parentId: Option[String],     // set for the children of a flow
    runAt: Option[Long],          // epoch millis, for scheduled jobs
    everySeconds: Option[Long],   // recurring: run again every N seconds
    cron: Option[String],         // recurring: a unix cron expression
    error: Option[String],
    createdAt: Long,              // epoch millis
    updatedAt: Long,
    timeZone: Option[String] = None, // IANA zone of runAtLocal and cron; None = UTC
    errorCode: Option[String] = None, // the code of the last error, e.g. "user_not_found"
    checkpoints: Map[String, String] = Map.empty, // saved progress; a retry resumes from it
    retry: List[RetryRule] = Nil,     // this job's own retry rules (before its queue's)
    idempotencyKey: Option[String] = None, // a second enqueue with this key returns this job
    batch: Option[JobBatch] = None        // the batch it was enqueued in (with many others)
) derives JsonCodec, Schema:
  def isRecurring: Boolean = everySeconds.isDefined || cron.isDefined

/** The jobs of one bulk enqueue (a file import, a migration) form a batch: its progress is
  * followed as a whole, and `onComplete` is enqueued once when every job has ended. */
final case class JobBatch(id: String, name: String = "", onComplete: Option[BatchCallback] = None)
    derives JsonCodec, Schema

/** The job enqueued when a batch is done. Its payload also gets batch_id, batch_total,
  * batch_succeeded and batch_failed. */
final case class BatchCallback(queue: String, handler: String, payload: Map[String, String] = Map.empty)
    derives JsonCodec, Schema
