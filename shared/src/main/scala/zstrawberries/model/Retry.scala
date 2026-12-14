// Retry policies: what to do when a job fails, by the kind of error it failed with.
//
// A handler fails with an error code (ctx.fail("user_not_found", "...")); other errors get
// the class name of the exception ("RuntimeException"), and timeouts get "timeout". The
// first rule whose `error` matches decides: the job's own rules first, then its queue's,
// then the queue's plain maxAttempts / backoffMillis.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

@simpleEnum
enum OnError derives JsonCodec, Schema:
  case Retry        // try again after a backoff, up to maxAttempts attempts in total
  case Fail         // give up at once: retrying would not help (a declined card)
  case FixThenRetry // run the followUp job first (create the missing user), then try again

@simpleEnum
enum Backoff derives JsonCodec, Schema:
  case Exponential // backoffMillis, then twice that, then four times...
  case Fixed       // always backoffMillis

/** A job to enqueue from a rule. It gets the failed job's payload plus its own, and
  * failed_job_id, error_code and error. */
final case class FollowUp(queue: String, handler: String, payload: Map[String, String] = Map.empty)
    derives JsonCodec, Schema

final case class RetryRule(
    error: String,                          // the error code to match; "*" matches every error
    action: OnError = OnError.Retry,
    maxAttempts: Option[Int] = None,        // attempts in total, the first one included
    backoffMillis: Option[Long] = None,     // default: the queue's
    backoff: Backoff = Backoff.Exponential,
    followUp: Option[FollowUp] = None,      // FixThenRetry: run before the next attempt;
                                            // Retry and Fail: enqueued when the job gives up
    messageContains: Option[String] = None  // also require this text in the error message
) derives JsonCodec, Schema

object RetryRule:
  /** "user_not_found: run create_customer in default, then retry, 3 attempts". */
  def describe(r: RetryRule): String =
    val matches = r.error + r.messageContains.fold("")(t => s" with \"$t\"")
    val tries   = r.maxAttempts.fold("")(n => s", $n attempts")
    val later   = r.followUp.fold("")(f => s"; then ${f.handler} in ${f.queue}")
    r.action match
      case OnError.Retry        => s"$matches: retry$tries$later"
      case OnError.Fail         => s"$matches: fail at once$later"
      case OnError.FixThenRetry =>
        s"$matches: run ${r.followUp.fold("?")(f => s"${f.handler} in ${f.queue}")}, then retry$tries"
