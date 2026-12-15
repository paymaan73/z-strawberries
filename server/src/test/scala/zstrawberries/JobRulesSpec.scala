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

  // Writes rows 1 to 3, one step each, into `table` (the undo deletes the row again). The
  // first run waits forever after row 2, so it can be stopped or interrupted there.
  def threeRows(table: Ref[Set[Int]], runs: Ref[Int]) = JobHandler("three_rows", ctx =>
    runs.updateAndGet(_ + 1).flatMap { run =>
      ZIO.foreachDiscard(1 to 3) { i =>
        ctx.step(s"row $i")(ctx.sql(s"insert $i")(table.update(_ + i))(_ => table.update(_ - i)).as(i)) *>
          ZIO.when(run == 1 && i == 2)(ZIO.never)
      }
    })

  def startThreeRows(table: Ref[Set[Int]], runs: Ref[Int]) =
    for
      engine <- TestKit.engine(setupWith(threeRows(table, runs)))
      job    <- enqueue(engine, request("work", "three_rows"))
      _      <- waitFor(engine, job.id)(_.checkpoints.size == 2)
    yield Started(engine, job)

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
    test("a stopped job run again writes every row once: the steps whose effects were undone run again") {
      for
        table   <- Ref.make(Set.empty[Int])
        runs    <- Ref.make(0)
        started <- startThreeRows(table, runs)
        engine   = started.engine
        id       = started.job.id
        stopped <- engine.jobs.stop(id)
        after   <- table.get
        _       <- engine.jobs.retry(id).mapError(e => RuntimeException(e.message))
        done    <- waitForStatus(engine, id, JobStatus.Succeeded)
        rows    <- table.get
        events  <- engine.store.timeline(id)
      yield assertTrue(
        stopped.status == JobStatus.Stopped,
        stopped.checkpoints.isEmpty,
        after.isEmpty,
        rows == Set(1, 2, 3),
        done.checkpoints.keySet == Set("step:row 1", "step:row 2", "step:row 3"),
        events.exists(e => e.kind == EventKind.Checkpoint && e.message.startsWith("saved progress of this run cleared")),
        !events.exists(_.message.contains("done before, skipped"))
      )
    },
    test("an interrupted job run again skips the steps it kept") {
      for
        table   <- Ref.make(Set.empty[Int])
        runs    <- Ref.make(0)
        started <- startThreeRows(table, runs)
        engine   = started.engine
        id       = started.job.id
        _       <- engine.jobs.interrupt(id)
        _       <- engine.jobs.retry(id).mapError(e => RuntimeException(e.message))
        _       <- waitForStatus(engine, id, JobStatus.Succeeded)
        rows    <- table.get
        effects <- engine.store.sideEffects(id)
        events  <- engine.store.timeline(id)
      yield assertTrue(
        rows == Set(1, 2, 3),
        effects.map(_.name) == List("insert 1", "insert 2", "insert 3"),
        events.count(_.message.contains("done before, skipped")) == 2
      )
    },
    test("side effects of a run again go on after the earlier ones: the first run's records stay") {
      for
        table   <- Ref.make(Set.empty[Int])
        runs    <- Ref.make(0)
        started <- startThreeRows(table, runs)
        engine   = started.engine
        id       = started.job.id
        _       <- engine.jobs.stop(id)
        _       <- engine.jobs.retry(id).mapError(e => RuntimeException(e.message))
        _       <- waitForStatus(engine, id, JobStatus.Succeeded)
        effects <- engine.store.sideEffects(id)
      yield assertTrue(
        effects.map(_.seq) == List(1, 2, 3, 4, 5),
        effects.map(_.name) == List("insert 1", "insert 2", "insert 1", "insert 2", "insert 3"),
        effects.take(2).forall(_.undo == UndoStatus.Undone),
        effects.drop(2).forall(_.undo == UndoStatus.Pending)
      )
    },
    test("every attempt starts with a Started event; the final Failed names the error code") {
      for
        h      <- ZIO.succeed(JobHandler("bad", ctx => ctx.fail("bad_email", "no valid email")))
        engine <- TestKit.engine(Setup(List(queue("work").copy(maxAttempts = 2)), List(h), Nil))
        job    <- enqueue(engine, request("work", "bad"))
        _      <- waitForStatus(engine, job.id, JobStatus.Failed)
        events <- engine.store.timeline(job.id)
        starts  = events.filter(_.kind == EventKind.Started).map(_.message)
      yield assertTrue(
        starts == List("bad in work", "bad in work, attempt 2"),
        events.last.kind == EventKind.Failed,
        events.last.message == "bad_email: no valid email"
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
