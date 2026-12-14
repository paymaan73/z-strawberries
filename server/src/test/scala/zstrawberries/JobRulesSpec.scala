// Delete-protect, stop (with revert), interrupt (without revert), retries and timeouts.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object JobRulesSpec extends ZIOSpecDefault:
  // Three tracked side effects, then waits forever (until stopped or interrupted).
  def threeSteps(undone: Ref[Vector[Int]]) = JobHandler("three_steps", ctx =>
    ZIO.foreachDiscard(1 to 3) { n =>
      ctx.sql(s"step $n")(ZIO.succeed(n))(_ => undone.update(_ :+ n))
    } *> ZIO.never
  )

  def setupWith(handlers: JobHandler*) = Setup(List(queue("work")), handlers.toList, Nil)

  final case class Started(engine: Engine, job: Job)

  def startThreeSteps(undone: Ref[Vector[Int]]) =
    for
      engine <- TestKit.engine(setupWith(threeSteps(undone)))
      job    <- enqueue(engine, request("work", "three_steps"))
      _      <- waitFor(engine, job.id)(_.status == JobStatus.Running)
      _      <- engine.store.sideEffects(job.id).map(_.size).repeatUntil(_ == 3)
    yield Started(engine, job)

  def spec = suite("job rules")(
    test("a running job can not be deleted, a finished one can") {
      for
        undone        <- Ref.make(Vector.empty[Int])
        started       <- startThreeSteps(undone)
        engine         = started.engine
        job            = started.job
        refused       <- engine.jobs.delete(job.id).either
        _             <- engine.jobs.interrupt(job.id)
        allowed       <- engine.jobs.delete(job.id).either
        gone          <- engine.store.get(job.id)
      yield assertTrue(
        refused == Left(ApiError.Conflict(s"job ${job.id} is running; stop or interrupt it first")),
        allowed.isRight,
        gone.isEmpty
      )
    },
    test("stop reverts the side effects in reverse order") {
      for
        undone        <- Ref.make(Vector.empty[Int])
        started       <- startThreeSteps(undone)
        engine         = started.engine
        job            = started.job
        stopped       <- engine.jobs.stop(job.id)
        order         <- undone.get
        effects       <- engine.store.sideEffects(job.id)
      yield assertTrue(
        stopped.status == JobStatus.Stopped,
        order == Vector(3, 2, 1),
        effects.forall(_.undo == UndoStatus.Undone)
      )
    },
    test("interrupt does not revert") {
      for
        undone        <- Ref.make(Vector.empty[Int])
        started       <- startThreeSteps(undone)
        engine         = started.engine
        job            = started.job
        result        <- engine.jobs.interrupt(job.id)
        order         <- undone.get
        effects       <- engine.store.sideEffects(job.id)
      yield assertTrue(
        result.status == JobStatus.Interrupted,
        order.isEmpty,
        effects.forall(_.undo == UndoStatus.Pending)
      )
    },
    test("a failing job is retried with backoff, then succeeds") {
      for
        tries  <- Ref.make(0)
        flaky   = JobHandler("flaky", _ =>
                    tries.updateAndGet(_ + 1).flatMap(n =>
                      ZIO.when(n < 3)(ZIO.fail(RuntimeException(s"boom $n")))
                    ).unit
                  )
        config  = queue("work").copy(maxAttempts = 3)
        engine <- TestKit.engine(Setup(List(config), List(flaky), Nil))
        job    <- enqueue(engine, request("work", "flaky"))
        done   <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        events <- engine.store.timeline(job.id)
      yield assertTrue(done.attempts == 3, events.count(_.kind == EventKind.Retrying) == 2)
    },
    test("an attempt that takes too long times out and the job fails") {
      for
        slow   <- ZIO.succeed(JobHandler("slow", _ => ZIO.sleep(10.seconds)))
        config  = queue("work").copy(timeoutSeconds = 1)
        engine <- TestKit.engine(Setup(List(config), List(slow), Nil))
        job    <- enqueue(engine, request("work", "slow"))
        failed <- waitForStatus(engine, job.id, JobStatus.Failed)
        events <- engine.store.timeline(job.id)
      yield assertTrue(
        failed.error.contains("timed out after 1 s"),
        events.exists(_.kind == EventKind.TimedOut)
      )
    }
  ) @@ TestKit.aspects
