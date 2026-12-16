// Job priority in a running engine: a higher priority starts first, one priority in arrival
// order, and the list of jobs filters by priority.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object PrioritySpec extends ZIOSpecDefault:
  def spec = suite("priority")(
    test("waiting jobs start by priority, then in arrival order") {
      for
        gate    <- Promise.make[Nothing, Unit]
        started <- Ref.make(Vector.empty[String])
        record   = JobHandler("record", ctx => started.update(_ :+ ctx.paramOr("name", "?")))
        hold     = JobHandler("hold", _ => gate.await)
        e       <- engine(Setup(List(queue("q")), List(record, hold), Nil))
        first   <- enqueue(e, request("q", "hold"))
        _       <- waitForStatus(e, first.id, JobStatus.Running)
        jobs    <- ZIO.foreach(List("low" -> 0, "normal" -> 5, "critical" -> 9, "high" -> 7,
                     "normal2" -> 5)) { (name, p) =>
                     enqueue(e, request("q", "record", "name" -> name).copy(priority = Some(p)))
                   }
        _       <- gate.succeed(())
        _       <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
        order   <- started.get
        nines   <- e.jobs.list(JobFilter(priority = Some(9)), 100, 0)
        plain   <- enqueue(e, request("q", "record", "name" -> "x"))
      yield assertTrue(
        order == Vector("critical", "high", "normal", "normal2", "low"),
        nines.map(_.id) == List(jobs(2).id),
        plain.priority == Priority.normal
      )
    },
    test("the names low, normal, high and critical stand for 0, 5, 7 and 9") {
      assertTrue(
        Priority.parse("critical") == Right(9), Priority.parse("low") == Right(0),
        Priority.parse("7") == Right(7), Priority.parse("10").isLeft,
        Priority.parse("urgent").isLeft)
    }
  ) @@ TestKit.aspects
