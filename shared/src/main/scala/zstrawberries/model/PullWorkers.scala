// Pull workers (docs/workers.md): programs outside the server that lease the jobs of
// external queues over HTTP, report a heartbeat while they run one, and complete or fail it.
// These are the shapes of that protocol and of GET /workers.
package zstrawberries.model

import zio.json.*
import zio.json.ast.Json

/** POST /workers/lease: up to `max` jobs of these queues (checked in the order given),
  * waiting up to `waitSeconds` for the first one. */
final case class LeaseRequest(
    worker: String,
    queues: List[String],
    max: Option[Int] = None,
    leaseSeconds: Option[Long] = None,
    waitSeconds: Option[Long] = None
) derives JsonCodec

/** One leased job: the worker runs it and reports with `leaseToken` before `leaseExpiresAt`
  * (epoch millis), or extends the lease with a heartbeat. */
final case class LeasedJob(
    id: String,
    queue: String,
    handler: String,
    payload: Map[String, String],
    attempt: Int,
    maxAttempts: Int,
    leaseToken: String,
    leaseExpiresAt: Long,
    timeoutSeconds: Long
) derives JsonCodec

final case class LeaseResponse(jobs: List[LeasedJob]) derives JsonCodec

/** POST /jobs/{id}/heartbeat. `leaseSeconds` defaults to the lease's own length. */
final case class HeartbeatRequest(
    leaseToken: String,
    leaseSeconds: Option[Long] = None,
    progress: Option[Int] = None
) derives JsonCodec

/** `stop`: a stop or interrupt ended the job; the worker should abort it and report fail. */
final case class HeartbeatResponse(ok: Boolean, stop: Boolean, leaseExpiresAt: Long)
    derives JsonCodec

/** POST /jobs/{id}/complete. `result`: any JSON; kept on the job as the checkpoint `result`. */
final case class CompleteRequest(leaseToken: String, result: Option[Json] = None)
    derives JsonCodec

/** POST /jobs/{id}/release: the worker hands the job back without finishing it (it shuts
  * down); the attempt does not count and the job goes back to its queue. */
final case class ReleaseRequest(leaseToken: String) derives JsonCodec

/** POST /jobs/{id}/fail: the same fields as a webhook's failure body. `retry` false fails the
  * job now, without further attempts; `service` names the upstream that failed. */
final case class FailRequest(
    leaseToken: String,
    error_class: Option[String] = None,
    error: Option[String] = None,
    backtrace: List[String] = Nil,
    retry: Option[Boolean] = None,
    service: Option[String] = None
) derives JsonCodec

/** What complete and fail answer. `stopped`: the job had already been stopped; the report
  * was noted on its timeline and changed nothing. */
final case class WorkerAck(ok: Boolean, stopped: Boolean = false) derives JsonCodec

/** The 409 of heartbeat, complete and fail when the lease is no longer the caller's. */
final case class LeaseLost(error: String, message: String) derives JsonCodec

object LeaseLost:
  val code = "lease_lost"
  def apply(message: String): LeaseLost = LeaseLost(code, message)

/** A job a pull worker holds now. */
final case class HeldJob(
    id: String,
    queue: String,
    handler: String,
    attempt: Int,
    leasedAt: Long,
    leaseExpiresAt: Long
) derives JsonCodec

/** GET /workers: one pull worker of the project, as the project's engine knows it. A worker
  * is listed while it holds a job or for `ExternalWorker.listedFor` after its last call;
  * `polling` is true while it waits in a lease call. */
final case class ExternalWorker(
    name: String,
    queues: List[String],
    firstSeenAt: Long,
    lastSeenAt: Long,
    polling: Boolean,
    jobs: List[HeldJob]
) derives JsonCodec

object ExternalWorker:
  /** How long a worker stays listed after its last call when it holds no job (millis). */
  val listedFor: Long = 5 * 60 * 1000L

  /** A worker seen within this long (millis) counts as connected (the metric, the page). */
  val connectedFor: Long = 90 * 1000L
