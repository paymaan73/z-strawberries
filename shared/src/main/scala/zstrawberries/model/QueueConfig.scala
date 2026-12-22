// How a queue behaves: bounded or not, what to do when full, lanes, retries, timeout.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

// What a bounded queue does when it is full (the three kinds of ZIO Queue).
@simpleEnum
enum FullStrategy derives JsonCodec, Schema:
  case BackPressure // the caller waits until there is room
  case Dropping     // the NEW job is dropped
  case Sliding      // the OLDEST waiting job is dropped to make room

final case class QueueConfig(
    name: String,
    // The defaults are the command line's (`queue add`, `--queues`), so a request may give
    // only a queue's name and what differs: {"name":"emails","partitions":4}.
    capacity: Option[Int] = None,   // None = unbounded, Some(n) = at most n waiting jobs
    strategy: FullStrategy = FullStrategy.BackPressure,
    partitions: Int = 1,            // number of lanes; each lane has one worker fiber
    maxAttempts: Int = 3,           // 1 = no retry
    backoffMillis: Long = 1000,     // first retry delay, doubled each time
    timeoutSeconds: Long = 300,     // one attempt may run at most this long
    keyField: Option[String] = None, // e.g. Some("app_id"): the payload field used as key
    retry: List[RetryRule] = Nil,   // by error code; without a match: maxAttempts and backoffMillis
    rateLimit: Option[RateLimit] = None, // at most so many jobs start in so many seconds
    maxPayloadKb: Option[Int] = None,    // a job with a bigger payload is refused
    memoryMb: Option[Int] = None,        // the payloads of the waiting jobs use at most this much
    maxRuntimeSeconds: Option[Long] = None, // a job may run this long over all its attempts
    stuckAfterSeconds: Option[Long] = None, // a running job without activity this long is stuck
    killAfterSeconds: Long = 30,         // a stop waits this long, then the job is force killed
    agingSeconds: Long = 60,             // a job gains one priority level per this much waiting
    hosts: List[String] = Nil,           // hosts its jobs call: held while a circuit is open
    external: Boolean = false            // its jobs are leased by pull workers (docs/workers.md)
) derives JsonCodec, Schema

/** At most `jobs` jobs of the queue start in any `perSeconds` seconds, over all its lanes
  * (for example 100 in 60 for an email provider's limit). Jobs wait in the queue meanwhile. */
final case class RateLimit(jobs: Int, perSeconds: Long) derives JsonCodec, Schema:
  def describe: String =
    if perSeconds == 1 then s"$jobs a second"
    else if perSeconds == 60 then s"$jobs a minute"
    else if perSeconds == 3600 then s"$jobs an hour"
    else s"$jobs per $perSeconds s"

/** How much memory a payload takes in a queue: the size of its JSON in bytes. */
object PayloadSize:
  def of(payload: Map[String, String]): Long =
    payload.toJson.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong

  def describe(bytes: Long): String =
    if bytes < 1024 then s"$bytes bytes"
    else if bytes < 1024 * 1024 then f"${bytes / 1024.0}%.1f KB"
    else f"${bytes / 1024.0 / 1024.0}%.1f MB"

object QueueConfig:
  def simple(name: String, partitions: Int = 1): QueueConfig =
    QueueConfig(name, None, FullStrategy.BackPressure, partitions, 1, 100, 300)
