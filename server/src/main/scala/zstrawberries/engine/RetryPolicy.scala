// Decides what happens after a failed attempt, from the error's code and the retry rules
// of the job and its queue (see model/Retry.scala).
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

/** A failure with a code that retry rules can match: ctx.fail("user_not_found", "...").
  * AppError (what an app said about its failure) is one too. `retry` false: no further
  * attempt (ctx.failPermanently), like an app's retry: false. */
class JobError(val code: String, message: String, val retry: Boolean = true) extends Exception(message)

object RetryPolicy:
  enum Decision:
    case RetryAfter(delay: Duration)
    case Fix(followUp: FollowUp, delay: Duration)
    case GiveUp(followUp: Option[FollowUp])

  /** The code retry rules match: a JobError's code, "timeout", or the exception's class name. */
  def codeOf(error: Throwable): String =
    error match
      case e: JobError        => e.code
      case _: JobTimedOut     => "timeout"
      case other              => other.getClass.getSimpleName

  /** The app said the failure is permanent (retry: false): no further attempt, whatever
    * the rules say (docs/rails.md). */
  def permanent(error: Throwable): Boolean =
    error match
      case a: AppError => !a.failure.retry
      case j: JobError => !j.retry
      case _           => false

  /** The first matching rule: the job's own rules, then the queue's. */
  def ruleFor(job: Job, config: QueueConfig, error: Throwable): Option[RetryRule] =
    val code    = codeOf(error)
    val message = Option(error.getMessage).getOrElse("")
    (job.retry ++ config.retry).find(r =>
      (r.error == "*" || r.error == code) && r.messageContains.forall(message.contains))

  /** How many attempts the job may make for this rule (or without one). */
  def maxAttempts(rule: Option[RetryRule], config: QueueConfig): Int =
    rule.flatMap(_.maxAttempts).getOrElse(rule match
      case Some(r) if r.action == OnError.FixThenRetry => config.maxAttempts.max(2)
      case _                                           => config.maxAttempts)

  /** What to do after attempt number `attempt` (1, 2, ...) failed with this rule. */
  def decide(rule: Option[RetryRule], config: QueueConfig, attempt: Int): Decision =
    val max  = maxAttempts(rule, config)
    val more = attempt < max
    rule match
      case None                                 => if more then Decision.RetryAfter(delay(rule, config, attempt)) else Decision.GiveUp(None)
      case Some(r) if r.action == OnError.Fail  => Decision.GiveUp(r.followUp)
      case Some(r) if r.action == OnError.Retry => if more then Decision.RetryAfter(delay(rule, config, attempt)) else Decision.GiveUp(r.followUp)
      case Some(r) =>
        (r.followUp, more) match
          case (Some(f), true) => Decision.Fix(f, delay(rule, config, attempt))
          case (None, true)    => Decision.RetryAfter(delay(rule, config, attempt))
          case _               => Decision.GiveUp(None)

  private val longest = 1.hour

  private def delay(rule: Option[RetryRule], config: QueueConfig, attempt: Int): Duration =
    val base = rule.flatMap(_.backoffMillis).getOrElse(config.backoffMillis).max(0L)
    val ms = rule.map(_.backoff) match
      case Some(Backoff.Fixed) => base
      case _                   => base * math.pow(2, (attempt - 1).min(30)).toLong
    Duration.fromMillis(ms).min(longest)

  /** Checks rules before they are used. A FixThenRetry follow-up must use another queue:
    * the failed job keeps its lane while it waits, so the same queue could wait forever.
    * `external`: the queues whose jobs pull workers run (their handlers are not checked). */
  def check(rules: List[RetryRule], queue: String, queueExists: String => Boolean,
      handlerExists: String => Boolean, external: String => Boolean = _ => false)
      : Either[String, Unit] =
    rules.foldLeft[Either[String, Unit]](Right(())) { (ok, r) =>
      ok.flatMap { _ =>
        val followUp = r.followUp.map { f =>
          if !queueExists(f.queue) then Left(s"retry rule '${r.error}': no queue named '${f.queue}'")
          // A pull worker runs a job of an external queue: any handler name is its own.
          else if !handlerExists(f.handler) && !external(f.queue) then
            Left(s"retry rule '${r.error}': no handler named '${f.handler}'")
          else if r.action == OnError.FixThenRetry && f.queue == queue then
            Left(s"retry rule '${r.error}': the fix job must use another queue than '$queue'")
          else Right(())
        }.getOrElse(Right(()))
        if r.error.trim.isEmpty then Left("a retry rule needs an error code, or \"*\"")
        else if r.maxAttempts.exists(_ < 1) then Left(s"retry rule '${r.error}': maxAttempts must be at least 1")
        else if r.action == OnError.FixThenRetry && r.followUp.isEmpty then
          Left(s"retry rule '${r.error}': FixThenRetry needs a followUp job")
        else followUp
      }
    }

  def describe(r: RetryRule): String = RetryRule.describe(r)
