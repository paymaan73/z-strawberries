// Request and response shapes of the HTTP API (shared with the dashboard and clients).
package zstrawberries.model

import zio.json.*
import zio.schema.*

final case class EnqueueRequest(
    queue: String,
    handler: String,
    payload: Map[String, String] = Map.empty,
    key: Option[String] = None,
    delaySeconds: Option[Long] = None,
    runAt: Option[Long] = None,         // epoch millis
    everySeconds: Option[Long] = None,
    cron: Option[String] = None
) derives JsonCodec, Schema

final case class JobDetails(
    job: Job,
    timeline: List[TimelineEvent],
    sideEffects: List[SideEffect],
    children: List[Job]
) derives JsonCodec, Schema

final case class QueueInfo(
    config: QueueConfig,
    waiting: Int,
    running: Int,
    lanes: List[Int] = Nil,             // waiting jobs per lane (partition)
    counts: Map[String, Int] = Map.empty // remembered jobs of this queue by status
) derives JsonCodec, Schema

/** A subscriber turns every event of its topic into a job in its own queue. `extra` is
  * added to the event's payload (for example the URL a webhook handler calls). */
final case class SubscriberInfo(
    name: String,
    queue: String,
    handler: String,
    extra: Map[String, String] = Map.empty
) derives JsonCodec, Schema

/** A hub topic: one published event becomes one job per subscriber (fan-out). */
final case class TopicInfo(
    name: String,
    subscribers: List[SubscriberInfo],
    description: String = ""
) derives JsonCodec, Schema

/** Creates a topic, with or without subscribers. */
final case class TopicRequest(
    name: String,
    description: String = "",
    subscribers: List[SubscriberInfo] = Nil
) derives JsonCodec, Schema

/** Changes a topic's description. */
final case class TopicUpdate(description: String) derives JsonCodec, Schema

/** A topic and the newest jobs its events created (newest first). */
final case class TopicDetails(topic: TopicInfo, jobs: List[Job]) derives JsonCodec, Schema

final case class PublishRequest(payload: Map[String, String]) derives JsonCodec, Schema

final case class PublishResponse(topic: String, subscribers: List[String])
    derives JsonCodec, Schema

final case class RaceRequest(a: EnqueueRequest, b: EnqueueRequest) derives JsonCodec, Schema

final case class RaceResponse(a: Job, b: Job) derives JsonCodec, Schema

final case class FlowRequest(parent: EnqueueRequest, children: List[EnqueueRequest])
    derives JsonCodec, Schema

final case class FlowResponse(parent: Job, children: List[Job]) derives JsonCodec, Schema

final case class Ack(message: String) derives JsonCodec, Schema
