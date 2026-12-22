// Circuit breakers per downstream host (docs/circuit-breaker.md): when a host the jobs call
// keeps failing, the jobs that call it are held instead of burning their retries; after a
// cool-down a few trial jobs go through, and on success everything resumes.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

/** Closed: calls go through. Open: jobs that call the host are held. HalfOpen: a few trial
  * jobs go through; their result closes or opens the circuit again. */
@simpleEnum
enum CircuitState derives JsonCodec, Schema:
  case Closed, Open, HalfOpen

/** A state set by hand, kept until a reset. */
@simpleEnum
enum CircuitForce derives JsonCodec, Schema:
  case Open, Closed

/** How a call to a host failed. Which kinds count as failures is a setting (`failOn`). */
@simpleEnum
enum FailureKind derives JsonCodec, Schema:
  case ServerError     // HTTP 5xx
  case TooManyRequests // HTTP 429
  case ClientError     // another HTTP 4xx
  case Timeout         // the call (or the attempt, during the call) timed out
  case Connection      // no connection: refused, reset, unknown host, TLS
  case Other           // any other error the call failed with

/** When a host's circuit opens and how it comes back. Per project, and per host. */
final case class CircuitSettings(
    enabled: Boolean = true,          // false: never opens by itself (a force still works)
    failureRatePercent: Double = 50,  // open at this failed share of the window (0: off)
    minCalls: Int = 10,               // ... with at least this many calls in the window
    windowSeconds: Long = 60,         // the sliding window of calls
    consecutiveFailures: Int = 5,     // open after this many failures in a row (0: off)
    openSeconds: Long = 30,           // how long it stays open the first time
    maxOpenSeconds: Long = 600,       // doubled on every open in a row, up to this
    trialCalls: Int = 1,              // half-open: this many successes close it
    failOn: List[FailureKind] = CircuitSettings.defaultFailOn
) derives JsonCodec, Schema

object CircuitSettings:
  val defaultFailOn: List[FailureKind] =
    List(FailureKind.ServerError, FailureKind.TooManyRequests, FailureKind.Timeout,
      FailureKind.Connection)

/** One host's circuit as the API shows it. */
final case class CircuitInfo(
    host: String,
    state: CircuitState,
    since: Long,                      // in this state since (epoch millis)
    openSince: Option[Long] = None,   // not closed since (open and half-open together)
    forced: Option[CircuitForce] = None,
    forcedAt: Option[Long] = None,
    retryAt: Option[Long] = None,     // open: when it goes half-open
    calls: Int = 0,                   // calls in the window
    failures: Int = 0,                // failed calls in the window
    consecutiveFailures: Int = 0,
    trips: Long = 0,                  // times it opened since this engine started
    held: Int = 0,                    // jobs held because of it
    trials: Int = 0,                  // half-open: trial jobs running now
    lastError: Option[String] = None,
    lastCallAt: Option[Long] = None,
    settings: CircuitSettings = CircuitSettings(),
    custom: Boolean = false           // the host has its own settings
) derives JsonCodec, Schema

/** GET /circuits: every known host, and the project's default settings. */
final case class CircuitOverview(
    circuits: List[CircuitInfo],
    defaults: CircuitSettings,
    held: Int = 0                     // jobs held by any circuit
) derives JsonCodec, Schema
