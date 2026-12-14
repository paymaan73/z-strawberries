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
    capacity: Option[Int],   // None = unbounded, Some(n) = at most n waiting jobs
    strategy: FullStrategy,
    partitions: Int,         // number of lanes; each lane has one worker fiber
    maxAttempts: Int,        // 1 = no retry
    backoffMillis: Long,     // first retry delay, doubled each time
    timeoutSeconds: Long,    // one attempt may run at most this long
    keyField: Option[String] = None, // e.g. Some("app_id"): the payload field used as key
    retry: List[RetryRule] = Nil    // by error code; without a match: maxAttempts and backoffMillis
) derives JsonCodec, Schema

object QueueConfig:
  def simple(name: String, partitions: Int = 1): QueueConfig =
    QueueConfig(name, None, FullStrategy.BackPressure, partitions, 1, 100, 300)
