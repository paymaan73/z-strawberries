// Hub fan-out (one event, many subscribers) and race (first success wins, loser reverted).
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object HubRaceSpec extends ZIOSpecDefault:
  val done = JobHandler("done", _ => ZIO.unit)

  // Waits `ms`, with one tracked side effect whose undo writes to `undone`.
  def sleeper(undone: Ref[Vector[String]]) = JobHandler("sleeper", ctx =>
    val name = ctx.paramOr("name", "?")
    ctx.http(s"reserve $name")(ZIO.unit)(_ => undone.update(_ :+ name)) *>
      ZIO.sleep(Duration.fromMillis(ctx.paramOr("ms", "0").toLong))
  )

  def spec = suite("hub and race")(
    test("one published event becomes one job per subscriber") {
      val topic = Topic("user_signed_up", List(
        Subscriber("welcome", "a", "done"),
        Subscriber("crm", "b", "done"),
        Subscriber("stats", "c", "done")
      ))
      val setup = Setup(List(queue("a"), queue("b"), queue("c")), List(done), List(topic))
      for
        engine <- TestKit.engine(setup)
        answer <- engine.topics.publish("user_signed_up", Map("email" -> "x@y.z"))
        jobs   <- engine.store.list(None, Some(JobStatus.Succeeded), 10).repeatUntil(_.size == 3)
      yield assertTrue(
        answer.subscribers == List("welcome", "crm", "stats"),
        jobs.map(_.queue).sorted == List("a", "b", "c"),
        jobs.forall(_.payload.get("email").contains("x@y.z"))
      )
    },
    test("race: the faster job wins, the slower one is cancelled and reverted") {
      for
        undone <- Ref.make(Vector.empty[String])
        engine <- TestKit.engine(Setup(List(queue("q")), List(sleeper(undone)), Nil))
        fast    = request("q", "sleeper", "name" -> "fast", "ms" -> "50")
        slow    = request("q", "sleeper", "name" -> "slow", "ms" -> "5000")
        race   <- engine.races.start(RaceRequest(slow, fast))
        winner <- waitForStatus(engine, race.b.id, JobStatus.Succeeded)
        loser  <- waitForStatus(engine, race.a.id, JobStatus.Cancelled)
        undos  <- undone.get
      yield assertTrue(winner.payload("name") == "fast", undos == Vector("slow"))
    }
  ) @@ TestKit.aspects
