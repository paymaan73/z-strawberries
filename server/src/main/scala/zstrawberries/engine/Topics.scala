// Hub topics: one published event, many subscribers, each enqueues its own job (fan-out).
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

/** A subscriber turns every event of its topic into a job in its own queue.
  * `extra` is added to the event payload (e.g. the URL of a webhook). */
final case class Subscriber(
    name: String,
    queue: String,
    handler: String,
    extra: Map[String, String] = Map.empty
)
final case class Topic(name: String, subscribers: List[Subscriber])

final class Topics(hubs: Map[String, Hub[Map[String, String]]], topics: List[Topic]):
  def publish(topic: String, payload: Map[String, String]): IO[ApiError, PublishResponse] =
    hubs.get(topic) match
      case None      => ZIO.fail(ApiError.NotFound(s"no topic named '$topic'"))
      case Some(hub) =>
        val names = topics.find(_.name == topic).toList.flatMap(_.subscribers.map(_.name))
        hub.publish(payload).as(PublishResponse(topic, names))

  def infos: List[TopicInfo] =
    topics.map { t =>
      TopicInfo(t.name, t.subscribers.map(s => SubscriberInfo(s.name, s.queue, s.handler)))
    }

object Topics:
  def make(topics: List[Topic], jobs: Jobs): URIO[Scope, Topics] =
    for
      hubs <- ZIO.foreach(topics) { topic =>
                for
                  hub <- Hub.bounded[Map[String, String]](1024)
                  _   <- ZIO.foreachDiscard(topic.subscribers)(s => listen(topic, s, hub, jobs))
                yield topic.name -> hub
              }
    yield Topics(hubs.toMap, topics)

  // Subscribe now (inside the scope), then forever: take an event, enqueue a job.
  private def listen(topic: Topic, sub: Subscriber, hub: Hub[Map[String, String]], jobs: Jobs) =
    for
      inbox <- hub.subscribe
      _     <- inbox.take.flatMap { payload =>
                 val more = sub.extra ++ Map("topic" -> topic.name, "subscriber" -> sub.name)
                 jobs.enqueue(EnqueueRequest(sub.queue, sub.handler, payload ++ more))
                   .tapError(e => ZIO.logWarning(s"${sub.name}: ${e.message}"))
                   .ignore
               }.forever.forkScoped
    yield ()
