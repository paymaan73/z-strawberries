// Flows: the parent waits for all children; a failing child fails the parent and
// stops (reverts) the siblings that are still running.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object FlowSpec extends ZIOSpecDefault:
  // Waits `ms`, fails if fail=true. One tracked side effect whose undo is remembered.
  def work(undone: Ref[Vector[String]]) = JobHandler("work", ctx =>
    val name = ctx.paramOr("name", "?")
    for
      _ <- ctx.sql(s"insert $name")(ZIO.unit)(_ => undone.update(_ :+ name))
      _ <- ZIO.sleep(Duration.fromMillis(ctx.paramOr("ms", "0").toLong))
      _ <- ZIO.when(ctx.paramOr("fail", "") == "true")(ZIO.fail(RuntimeException(s"$name broke")))
    yield ()
  )

  def child(name: String, ms: Int, fail: Boolean = false) =
    request("kids", "work", "name" -> name, "ms" -> ms.toString, "fail" -> fail.toString)

  val parentReq = request("main", "work", "name" -> "parent")

  def setupWith(undone: Ref[Vector[String]]) =
    Setup(List(queue("main"), queue("kids", partitions = 4)), List(work(undone)), Nil)

  def spec = suite("flows")(
    test("the parent runs after all children succeeded") {
      for
        undone <- Ref.make(Vector.empty[String])
        engine <- TestKit.engine(setupWith(undone))
        flow   <- engine.flows.start(FlowRequest(parentReq, List(child("a", 100), child("b", 200))))
        early  <- engine.store.get(flow.parent.id)
        parent <- waitForStatus(engine, flow.parent.id, JobStatus.Succeeded)
        kids   <- engine.store.children(flow.parent.id)
        events <- engine.store.timeline(flow.parent.id)
        start   = events.find(_.kind == EventKind.Started).map(_.at).getOrElse(0L)
      yield assertTrue(
        early.map(_.status).contains(JobStatus.Waiting),
        kids.forall(_.status == JobStatus.Succeeded),
        kids.forall(_.updatedAt <= start) // the parent started after every child ended
      )
    },
    test("a failing child fails the parent and stops the running sibling") {
      for
        undone  <- Ref.make(Vector.empty[String])
        engine  <- TestKit.engine(setupWith(undone))
        kids     = List(child("quick-fail", 100, fail = true), child("long", 10000))
        flow    <- engine.flows.start(FlowRequest(parentReq, kids))
        parent  <- waitForStatus(engine, flow.parent.id, JobStatus.Failed)
        sibling <- waitForStatus(engine, flow.children(1).id, JobStatus.Stopped)
        undos   <- undone.get
      yield assertTrue(
        parent.error.exists(_.contains("child failed")),
        undos == Vector("long") // the stopped sibling was reverted; the parent never ran
      )
    }
  ) @@ TestKit.aspects
