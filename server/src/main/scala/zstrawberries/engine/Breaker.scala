// One host's circuit breaker as a value, and the rules that move it (pure; Circuits keeps
// one per host and acts on the changes):
//   Closed   -> Open      when the failures pass a limit (a failed share of the calls in a
//                         sliding window, with a minimum of calls; or failures in a row);
//   Open     -> HalfOpen  when its open time is over (doubled on every open in a row, up
//                         to a maximum);
//   HalfOpen -> Closed    after `trialCalls` successes;
//   HalfOpen -> Open      on a failure.
// Half-open lets at most `trialCalls` jobs through at once (their claims).
package zstrawberries.engine

import zstrawberries.model.*
import zstrawberries.model.CircuitState.*

final case class Breaker(
    host: String,
    state: CircuitState = Closed,
    since: Long = 0,
    openSince: Option[Long] = None,   // left Closed at (open and half-open together)
    window: Vector[Breaker.Call] = Vector.empty, // the calls of the window, oldest first
    consecutive: Int = 0,             // failures in a row
    streak: Int = 0,                  // opens in a row without closing: the backoff
    retryAt: Option[Long] = None,     // open: when it goes half-open
    claims: Set[String] = Set.empty,  // half-open: the trial jobs let through
    trialOk: Int = 0,                 // half-open: successes so far
    trips: Long = 0,
    lastError: Option[String] = None,
    lastCallAt: Option[Long] = None,
    reason: String = ""               // why it opened last
):
  def failures: Int = window.count(_.failed)

  /** A call's result: `failure` is the error of a failed call that counts as a failure. */
  def record(now: Long, failure: Option[String], s: CircuitSettings)
      : (Breaker, Option[Breaker.Move]) =
    val kept   = window.filter(_.at > now - s.windowSeconds * 1000L) :+
                   Breaker.Call(now, failure.isDefined)
    val seen   = copy(window = kept, consecutive = if failure.isDefined then consecutive + 1 else 0,
                   lastError = failure.orElse(lastError), lastCallAt = Some(now))
    state match
      case Closed if s.enabled && seen.tripped(s) => seen.open(now, s, seen.why(s))
      case HalfOpen if failure.isDefined =>
        seen.open(now, s, s"a trial call failed: ${failure.get.take(200)}")
      case HalfOpen if seen.trialOk + 1 >= s.trialCalls.max(1) => seen.close(now)
      case HalfOpen => (seen.copy(trialOk = seen.trialOk + 1), None)
      case _        => (seen, None)

  private def tripped(s: CircuitSettings): Boolean =
    (s.consecutiveFailures > 0 && consecutive >= s.consecutiveFailures) ||
      (s.failureRatePercent > 0 && window.size >= s.minCalls.max(1) &&
        failures * 100.0 / window.size >= s.failureRatePercent)

  private def why(s: CircuitSettings): String =
    if s.consecutiveFailures > 0 && consecutive >= s.consecutiveFailures then
      s"$consecutive failures in a row"
    else f"$failures of ${window.size} calls in ${s.windowSeconds} s failed " +
      f"(${failures * 100.0 / window.size.max(1)}%.0f%%)"

  /** Opens it now; the open time doubles with every open in a row. */
  def open(now: Long, s: CircuitSettings, because: String): (Breaker, Option[Breaker.Move]) =
    val n     = streak + 1
    val first = s.openSeconds.max(1)
    val secs  = (first * math.pow(2, (n - 1).min(30))).min(s.maxOpenSeconds.max(first).toDouble)
    val next  = copy(state = Open, since = now, openSince = openSince.orElse(Some(now)),
      streak = n, retryAt = Some(now + (secs * 1000).toLong), claims = Set.empty, trialOk = 0,
      trips = trips + 1, reason = because)
    (next, Some(Breaker.Move(state, Open, because)))

  def close(now: Long): (Breaker, Option[Breaker.Move]) =
    val next = copy(state = Closed, since = now, openSince = None, window = Vector.empty,
      consecutive = 0, streak = 0, retryAt = None, claims = Set.empty, trialOk = 0)
    (next, Option.when(state != Closed)(Breaker.Move(state, Closed, "the trial calls worked")))

  /** Open and its time is over: half-open. */
  def tick(now: Long): (Breaker, Option[Breaker.Move]) =
    if state == Open && retryAt.exists(_ <= now) then
      (copy(state = HalfOpen, since = now, retryAt = None, claims = Set.empty, trialOk = 0),
        Some(Breaker.Move(Open, HalfOpen, "its open time is over: trial jobs go through")))
    else (this, None)

  /** May this job go through now? Half-open: as one of at most `trialCalls` trials. */
  def admit(jobId: String, s: CircuitSettings): Option[Breaker] =
    state match
      case Closed => Some(this)
      case Open   => None
      case HalfOpen =>
        if claims.contains(jobId) then Some(this)
        else Option.when(claims.size < s.trialCalls.max(1))(copy(claims = claims + jobId))

  def release(jobId: String): Breaker =
    if claims.contains(jobId) then copy(claims = claims - jobId) else this

object Breaker:
  final case class Call(at: Long, failed: Boolean)

  /** A change of state, for the log, the metrics and the held jobs. */
  final case class Move(from: CircuitState, to: CircuitState, why: String)

  def fresh(host: String, now: Long): Breaker = Breaker(host, since = now)
