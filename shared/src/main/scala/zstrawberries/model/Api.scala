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

final case class SubscriberInfo(name: String, queue: String, handler: String)
    derives JsonCodec, Schema

final case class TopicInfo(name: String, subscribers: List[SubscriberInfo])
    derives JsonCodec, Schema

final case class PublishRequest(payload: Map[String, String]) derives JsonCodec, Schema

final case class PublishResponse(topic: String, subscribers: List[String])
    derives JsonCodec, Schema

final case class RaceRequest(a: EnqueueRequest, b: EnqueueRequest) derives JsonCodec, Schema

final case class RaceResponse(a: Job, b: Job) derives JsonCodec, Schema

final case class FlowRequest(parent: EnqueueRequest, children: List[EnqueueRequest])
    derives JsonCodec, Schema

final case class FlowResponse(parent: Job, children: List[Job]) derives JsonCodec, Schema

final case class Ack(message: String) derives JsonCodec, Schema
