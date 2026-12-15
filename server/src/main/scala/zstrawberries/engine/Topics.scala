// Hub topics: one published event, many subscribers, each enqueues its own job (fan-out).
// Topics and subscribers can be created, changed and removed while the server runs; every
// change is stored (in the log, or replicated in a cluster), so it survives a restart.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

// The demo setup and the tests describe topics with these names.
type Topic = TopicInfo
val Topic = TopicInfo
type Subscriber = SubscriberInfo
val Subscriber = SubscriberInfo

final class Topics private (
    store: JobStore,
    jobs: Jobs,
    queues: QueueManager,
    handlerNames: () => Set[String],
    live: Ref.Synchronized[Map[String, Topics.Live]],
    scope: Scope
):
  import Topics.*

  def infos: UIO[List[TopicInfo]] = live.get.map(_.values.map(_.info).toList.sortBy(_.name))

  def info(name: String): IO[ApiError, TopicInfo] = find(name).map(_.info)

  /** The topic and the newest jobs its events created (their payload names the topic). */
  def details(name: String, limit: Int = 50): IO[ApiError, TopicDetails] =
    for
      topic <- info(name)
      all   <- store.list(None, None, 100000)
    yield TopicDetails(topic, all.filter(_.payload.get("topic").contains(name)).take(limit))

  def publish(topic: String, payload: Map[String, String]): IO[ApiError, PublishResponse] =
    find(topic).flatMap { t =>
      t.hub.publish(payload).as(PublishResponse(topic, t.info.subscribers.map(_.name)))
    }

  def create(req: TopicRequest): IO[ApiError, TopicInfo] =
    live.modifyZIO { all =>
      val topic = TopicInfo(req.name.trim, Nil, req.description.trim)
      for
        _     <- validName("topic", topic.name)
        _     <- ZIO.when(all.contains(topic.name))(ZIO.fail(ApiError.Conflict(s"topic '${topic.name}' already exists")))
        _     <- ZIO.foreachDiscard(req.subscribers)(validSubscriber)
        _     <- unique(req.subscribers)
        full   = topic.copy(subscribers = req.subscribers.map(trimmed))
        _     <- saved(full)
        hub   <- Hub.bounded[Map[String, String]](1024)
        fibers <- ZIO.foreach(full.subscribers)(s => listen(full.name, s, hub).map(s.name -> _))
      yield full -> all.updated(full.name, Live(full, hub, fibers.toMap))
    }

  def describe(name: String, update: TopicUpdate): IO[ApiError, TopicInfo] =
    change(name)(t => ZIO.succeed(t.copy(info = t.info.copy(description = update.description.trim))))

  def delete(name: String): IO[ApiError, Ack] =
    live.modifyZIO { all =>
      all.get(name) match
        case None => ZIO.fail(notFound(name))
        case Some(t) =>
          for
            _ <- ZIO.foreachDiscard(t.listeners.values)(_.interrupt)
            _ <- t.hub.shutdown
            _ <- store.deleteTopic(name).mapError(storeFailed)
          yield Ack(s"topic $name deleted") -> (all - name)
    }

  def subscribe(name: String, sub: SubscriberInfo): IO[ApiError, TopicInfo] =
    val s = trimmed(sub)
    change(name) { t =>
      for
        _     <- validSubscriber(s)
        _     <- ZIO.when(t.info.subscribers.exists(_.name == s.name))(
                   ZIO.fail(ApiError.Conflict(s"topic '$name' already has a subscriber '${s.name}'")))
        fiber <- listen(name, s, t.hub)
      yield Live(t.info.copy(subscribers = t.info.subscribers :+ s), t.hub, t.listeners.updated(s.name, fiber))
    }

  /** Changes a subscriber (queue, handler, extra values); events after this use the new one. */
  def resubscribe(name: String, subscriber: String, sub: SubscriberInfo): IO[ApiError, TopicInfo] =
    val s = trimmed(sub).copy(name = subscriber)
    change(name) { t =>
      for
        _     <- ZIO.unless(t.info.subscribers.exists(_.name == subscriber))(ZIO.fail(noSubscriber(name, subscriber)))
        _     <- validSubscriber(s)
        _     <- ZIO.foreachDiscard(t.listeners.get(subscriber))(_.interrupt)
        fiber <- listen(name, s, t.hub)
        list   = t.info.subscribers.map(old => if old.name == subscriber then s else old)
      yield Live(t.info.copy(subscribers = list), t.hub, t.listeners.updated(subscriber, fiber))
    }

  def unsubscribe(name: String, subscriber: String): IO[ApiError, TopicInfo] =
    change(name) { t =>
      for
        _ <- ZIO.unless(t.info.subscribers.exists(_.name == subscriber))(ZIO.fail(noSubscriber(name, subscriber)))
        _ <- ZIO.foreachDiscard(t.listeners.get(subscriber))(_.interrupt)
      yield Live(t.info.copy(subscribers = t.info.subscribers.filterNot(_.name == subscriber)), t.hub, t.listeners - subscriber)
    }

  /** Replaces every topic with these (a restore): the old ones stop, the new ones start. */
  def replaceAll(list: List[TopicInfo]): IO[ApiError, Int] =
    for
      old <- infos
      _   <- ZIO.foreachDiscard(old)(t => delete(t.name))
      _   <- ZIO.foreachDiscard(list)(t => create(TopicRequest(t.name, t.description, t.subscribers)))
    yield list.size

  // One change at a time: the new topic is stored before it is used.
  private def change(name: String)(f: Live => IO[ApiError, Live]): IO[ApiError, TopicInfo] =
    live.modifyZIO { all =>
      all.get(name) match
        case None => ZIO.fail(notFound(name))
        case Some(t) =>
          for
            next <- f(t)
            _    <- saved(next.info)
          yield next.info -> all.updated(name, next)
    }

  private def saved(topic: TopicInfo): IO[ApiError, Unit] = store.saveTopic(topic).mapError(storeFailed)

  private def find(name: String): IO[ApiError, Live] =
    live.get.flatMap(all => ZIO.fromOption(all.get(name)).orElseFail(notFound(name)))

  private def validSubscriber(s: SubscriberInfo): IO[ApiError, Unit] =
    for
      _ <- validName("subscriber", s.name)
      _ <- ZIO.when(queues.config(s.queue).isEmpty)(ZIO.fail(ApiError.NotFound(s"no queue named '${s.queue}'")))
      // The same answers as POST /jobs: 404 for an unknown queue, 400 for an unknown handler.
      _ <- ZIO.unless(handlerNames()(s.handler))(ZIO.fail(ApiError.BadRequest(s"no handler named '${s.handler}'")))
    yield ()

  private def unique(subs: List[SubscriberInfo]): IO[ApiError, Unit] =
    val twice = subs.groupBy(_.name.trim).collect { case (n, l) if l.size > 1 => n }
    ZIO.when(twice.nonEmpty)(ZIO.fail(ApiError.BadRequest(s"subscriber names must be unique: ${twice.mkString(", ")}"))).unit

  // Subscribe now (so no event published after this call is missed), then forever: take
  // an event, enqueue a job. The fiber lives until the subscriber or topic is removed.
  private def listen(topic: String, sub: SubscriberInfo, hub: Hub[Map[String, String]]): UIO[Fiber[Nothing, Unit]] =
    for
      ready <- Promise.make[Nothing, Unit]
      fiber <- ZIO.scoped {
                 hub.subscribe.tap(_ => ready.succeed(())).flatMap { inbox =>
                   inbox.take.flatMap { payload =>
                     val more = sub.extra ++ Map("topic" -> topic, "subscriber" -> sub.name)
                     jobs.enqueue(EnqueueRequest(sub.queue, sub.handler, payload ++ more))
                       .tapError(e => ZIO.logWarning(s"$topic/${sub.name}: ${e.message}"))
                       .ignore
                   }.forever
                 }
               }.forkIn(scope)
      _     <- ready.await
    yield fiber

object Topics:
  private final case class Live(info: TopicInfo, hub: Hub[Map[String, String]], listeners: Map[String, Fiber[Nothing, Unit]])

  private val namePattern = "[A-Za-z0-9][A-Za-z0-9_.-]{0,63}".r

  private def validName(what: String, name: String): IO[ApiError, Unit] =
    ZIO.unless(namePattern.matches(name))(
      ZIO.fail(ApiError.BadRequest(s"$what name '$name' should be 1 to 64 letters, digits, '_', '.' or '-'"))
    ).unit

  private def trimmed(s: SubscriberInfo) =
    SubscriberInfo(s.name.trim, s.queue.trim, s.handler.trim, s.extra.map((k, v) => k.trim -> v).filter(_._1.nonEmpty))

  private def notFound(name: String)        = ApiError.NotFound(s"no topic named '$name'")
  private def noSubscriber(t: String, s: String) = ApiError.NotFound(s"topic '$t' has no subscriber '$s'")
  private def storeFailed(e: Throwable)      = ApiError.BadRequest(s"could not store the change: ${e.getMessage}")

  /** Starts the topics: the stored ones, or (first start) those of the setup, which are
    * then stored. */
  def make(setup: List[TopicInfo], store: JobStore, jobs: Jobs, queues: QueueManager, handlerNames: () => Set[String])
      : URIO[Scope, Topics] =
    for
      scope  <- ZIO.scope
      stored <- store.topics
      start  <- stored match
                  case Some(list) => ZIO.succeed(list)
                  case None       => store.seedTopics(setup).orDie.as(setup)
      live   <- Ref.Synchronized.make(Map.empty[String, Live])
      topics  = Topics(store, jobs, queues, handlerNames, live, scope)
      _      <- ZIO.foreachDiscard(start) { t =>
                  for
                    hub    <- Hub.bounded[Map[String, String]](1024)
                    fibers <- ZIO.foreach(t.subscribers)(s => topics.listen(t.name, s, hub).map(s.name -> _))
                    _      <- live.update(_.updated(t.name, Live(t, hub, fibers.toMap)))
                  yield ()
                }
    yield topics
