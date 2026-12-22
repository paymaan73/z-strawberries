// Error groups (docs/errors.md): every failed attempt is assigned to a group by project, job
// kind, error class and normalized message, so a thousand failures of one bug are one line
// to look at, resolve or ignore. And the per-project secrets that sign webhook calls
// (docs/rails.md, "Webhook v2").
package zstrawberries.model

import zio.json.*
import zio.schema.*

/** One failed attempt of a job, as stored with the job (the newest few per job) and shown on
  * its page. Texts are redacted (no secrets from URLs) and cut to their limits. */
final case class AttemptFailure(
    jobId: String,
    attempt: Int,
    at: Long,                         // epoch millis
    project: String,
    queue: String,
    handler: String,
    jobKind: String,                  // payload job_class, else the handler
    errorClass: String,               // the app's error_class, else the error code
    message: String,                  // the error message, without the class
    normalized: String,               // the message with ids, numbers and strings replaced
    group: String,                    // the error group's id
    backtrace: List[String] = Nil,    // at most 50 lines, newest frame first
    service: Option[String] = None,   // the upstream the app named (circuits by service)
    retry: Boolean = true             // false: the app said not to retry (retry: false)
) derives JsonCodec, Schema

object ErrorStatus:
  val open     = "open"
  val resolved = "resolved"
  val ignored  = "ignored"
  val all: List[String] = List(open, resolved, ignored)

/** One error group as the API shows it. `status` is open, resolved or ignored; a resolved
  * group that fails again is open again and `regressedAt` says when. `hourly` is the count
  * of failed attempts in each of the last 24 hours, oldest first, the current hour last. */
final case class ErrorGroup(
    id: String,
    project: String,
    jobKind: String,
    errorClass: String,
    message: String,                  // the latest message (a sample), redacted
    normalized: String,
    count: Long,                      // failed attempts
    jobs: Long,                       // distinct jobs
    firstSeen: Long,
    lastSeen: Long,
    lastJobId: String,
    recentJobs: List[String],         // newest first, at most 20
    status: String,
    hourly: List[Int],
    queue: String = "",               // of the latest failure
    handler: String = "",
    service: Option[String] = None,
    statusAt: Option[Long] = None,    // when the status was last set by hand
    statusBy: Option[String] = None,
    regressedAt: Option[Long] = None,
    regressions: Int = 0
) derives JsonCodec, Schema

/** GET /errors/{id}: the group, its recent jobs that are still remembered, and the newest
  * failure with its backtrace. */
final case class ErrorGroupDetails(
    group: ErrorGroup,
    jobs: List[Job],
    latest: Option[AttemptFailure],
    backtrace: List[String]
) derives JsonCodec, Schema

/** Who changed a group's status (shown on the group), optional. */
final case class ErrorStatusRequest(by: Option[String] = None) derives JsonCodec, Schema

/** One webhook signing secret as answers show it: never in full. */
final case class WebhookSecretInfo(
    id: String,
    last4: String,
    createdAt: Long,
    primary: Boolean                  // the newest: the one an app should move to
) derives JsonCodec, Schema

/** GET /webhooks/secrets. `fromEnvironment`: no project secret is set and the server's
  * ZSTRAWBERRIES_WEBHOOK_SECRET signs instead. */
final case class WebhookSecrets(
    secrets: List[WebhookSecretInfo],
    fromEnvironment: Boolean,
    max: Int
) derives JsonCodec, Schema

/** POST /webhooks/secrets: a new secret (at least 16 characters), or none to have the
  * server make a random one. */
final case class NewWebhookSecret(secret: Option[String] = None) derives JsonCodec, Schema

/** The answer to POST /webhooks/secrets: the only time the secret is shown in full. */
final case class CreatedWebhookSecret(info: WebhookSecretInfo, secret: String)
    derives JsonCodec, Schema
