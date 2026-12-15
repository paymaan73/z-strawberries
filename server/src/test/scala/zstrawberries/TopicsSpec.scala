// Topics managed at run time: create, subscribe, change, unsubscribe, delete; validation;
// and the changes survive a restart (they are in the log).
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object TopicsSpec extends ZIOSpecDefault:
  val done  = JobHandler("done", _ => ZIO.unit)
  val seed  = Topic("signed_up", List(Subscriber("welcome", "a", "done")))
  val setup = Setup(List(queue("a"), queue("b")), List(done), List(seed))

  def jobsOf(engine: Engine, topic: String, n: Int) =
    engine.store.list(None, Some(JobStatus.Succeeded), 100)
      .map(_.filter(_.payload.get("topic").contains(topic)))
      .repeatUntil(_.size >= n)
      .timeoutFail(RuntimeException(s"expected $n jobs of $topic"))(10.seconds)

  def failure[A](io: IO[ApiError, A]): UIO[ApiError] = io.flip.orElseSucceed(ApiError.BadRequest("no error"))

  def spec = suite("topics")(
    test("create, subscribe, publish, change, unsubscribe and delete while running") {
      for
        engine  <- TestKit.engine(setup)
        topics   = engine.topics
        _       <- topics.create(TopicRequest("order_paid", "an order was paid", List(Subscriber("receipt", "a", "done"))))
        _       <- topics.subscribe("order_paid", Subscriber("erp", "b", "done", Map("url" -> "http://erp")))
        first   <- topics.publish("order_paid", Map("order" -> "1"))
        two     <- jobsOf(engine, "order_paid", 2)
        _       <- topics.resubscribe("order_paid", "erp", Subscriber("ignored", "a", "done"))
        _       <- topics.unsubscribe("order_paid", "receipt")
        _       <- topics.publish("order_paid", Map("order" -> "2"))
        three   <- jobsOf(engine, "order_paid", 3)
        details <- topics.details("order_paid")
        _       <- topics.delete("order_paid")
        gone    <- failure(topics.info("order_paid"))
      yield assertTrue(
        first.subscribers == List("receipt", "erp"),
        two.map(_.queue).sorted == List("a", "b"),
        two.find(_.queue == "b").exists(_.payload.get("url").contains("http://erp")),
        three.filter(_.payload.get("order").contains("2")).map(j => j.queue -> j.payload("subscriber")) == List("a" -> "erp"),
        details.topic.subscribers.map(_.name) == List("erp"),
        details.topic.description == "an order was paid",
        details.jobs.size == 3,
        gone.isInstanceOf[ApiError.NotFound]
      )
    },
    test("bad names, unknown queues and handlers, and duplicates are refused") {
      for
        engine  <- TestKit.engine(setup)
        t        = engine.topics
        badName <- failure(t.create(TopicRequest("no spaces")))
        taken   <- failure(t.create(TopicRequest("signed_up")))
        noQueue <- failure(t.subscribe("signed_up", Subscriber("x", "nope", "done")))
        noJob   <- failure(t.subscribe("signed_up", Subscriber("x", "a", "nope")))
        twice   <- failure(t.subscribe("signed_up", Subscriber("welcome", "a", "done")))
        missing <- failure(t.unsubscribe("signed_up", "nobody"))
      yield assertTrue(
        badName.isInstanceOf[ApiError.BadRequest],
        taken.isInstanceOf[ApiError.Conflict],
        noQueue.isInstanceOf[ApiError.NotFound],
        noJob == ApiError.BadRequest("no handler named 'nope'"), // as POST /jobs answers
        twice.isInstanceOf[ApiError.Conflict],
        missing.isInstanceOf[ApiError.NotFound]
      )
    },
    test("changes survive a restart, and a deleted setup topic stays deleted") {
      def config(dir: Path) = LogStoreConfig.default(dir.toString)
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zstrawberries-topics"))
        _      <- ZIO.scoped(LogStore.make(config(dir)).flatMap { store =>
                    TestKit.engine(setup, store).flatMap { engine =>
                      engine.topics.create(TopicRequest("order_paid", "paid", List(Subscriber("receipt", "a", "done")))) *>
                        engine.topics.delete("signed_up")
                    }
                  })
        after  <- ZIO.scoped(LogStore.make(config(dir)).flatMap { store =>
                    TestKit.engine(setup, store).flatMap(_.topics.infos)
                  })
      yield assertTrue(after == List(TopicInfo("order_paid", List(Subscriber("receipt", "a", "done")), "paid")))
    }
  ) @@ TestKit.aspects
