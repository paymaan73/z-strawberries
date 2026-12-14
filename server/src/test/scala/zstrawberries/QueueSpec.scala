// Partitions (same key in order, different keys in parallel) and bounded queue strategies.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object QueueSpec extends ZIOSpecDefault:
  // Records "start key n" and "end key n", waits 30 ms in between.
  def recorder(log: Ref[Vector[String]], busy: Ref[Int], maxBusy: Ref[Int]) =
    JobHandler("record", ctx =>
      val what = s"${ctx.job.key.getOrElse("-")} ${ctx.paramOr("n", "?")}"
      for
        now <- busy.updateAndGet(_ + 1)
        _   <- maxBusy.update(_.max(now))
        _   <- log.update(_ :+ s"start $what")
        _   <- ZIO.sleep(30.millis)
        _   <- log.update(_ :+ s"end $what")
        _   <- busy.update(_ - 1)
      yield ()
    )

  // Blocks until the gate opens: keeps the only worker busy.
  def gated(gate: Promise[Nothing, Unit]) = JobHandler("gated", _ => gate.await)

  def bounded(strategy: FullStrategy) =
    QueueConfig("small", Some(2), strategy, 1, 1, 10, 30)

  def gatedSetup(strategy: FullStrategy, gate: Promise[Nothing, Unit]) =
    Setup(List(bounded(strategy)), List(gated(gate)), Nil)

  // One job runs (blocked by the gate), two wait in the lane: the queue is full.
  def fillUp(engine: Engine) =
    for
      first <- enqueue(engine, request("small", "gated"))
      _     <- waitForStatus(engine, first.id, JobStatus.Running)
      two   <- ZIO.foreach(List(1, 2))(_ => enqueue(engine, request("small", "gated")))
    yield first :: two

  def spec = suite("queues")(
    test("same key runs in order, different keys run in parallel") {
      for
        log     <- Ref.make(Vector.empty[String])
        busy    <- Ref.make(0)
        maxBusy <- Ref.make(0)
        handler  = recorder(log, busy, maxBusy)
        engine  <- TestKit.engine(Setup(List(queue("mail", partitions = 4)), List(handler), Nil))
        jobs    <- ZIO.foreach(1 to 5) { n =>
                     ZIO.foreach(List("app1", "app2")) { key =>
                       val req = request("mail", "record", "n" -> n.toString)
                       enqueue(engine, req.copy(key = Some(key)))
                     }
                   }
        _       <- ZIO.foreachDiscard(jobs.flatten)(j =>
                     waitForStatus(engine, j.id, JobStatus.Succeeded)
                   )
        lines   <- log.get
        app1     = lines.filter(_.contains("app1"))
        most    <- maxBusy.get
      yield assertTrue(
        app1 == (1 to 5).flatMap(n => List(s"start app1 $n", s"end app1 $n")).toVector,
        most >= 2 // app1 and app2 ran at the same time
      )
    },
    test("Dropping: a full queue drops the NEW job (429 for the caller)") {
      for
        gate   <- Promise.make[Nothing, Unit]
        engine <- TestKit.engine(gatedSetup(FullStrategy.Dropping, gate))
        _      <- fillUp(engine)
        extra  <- engine.jobs.enqueue(request("small", "gated")).either
        _      <- gate.succeed(())
      yield assertTrue(extra.left.exists(_.isInstanceOf[ApiError.Rejected]))
    },
    test("Sliding: a full queue drops the OLDEST waiting job") {
      for
        gate    <- Promise.make[Nothing, Unit]
        engine  <- TestKit.engine(gatedSetup(FullStrategy.Sliding, gate))
        jobs    <- fillUp(engine)
        newest  <- enqueue(engine, request("small", "gated"))
        oldest  <- engine.store.get(jobs(1).id)
        _       <- gate.succeed(())
        done    <- waitForStatus(engine, newest.id, JobStatus.Succeeded)
      yield assertTrue(
        oldest.map(_.status).contains(JobStatus.Dropped),
        done.status == JobStatus.Succeeded
      )
    },
    test("BackPressure: a full queue makes the caller wait until there is room") {
      for
        gate    <- Promise.make[Nothing, Unit]
        engine  <- TestKit.engine(gatedSetup(FullStrategy.BackPressure, gate))
        _       <- fillUp(engine)
        waiting <- enqueue(engine, request("small", "gated")).fork
        early   <- waiting.poll.delay(200.millis)
        _       <- gate.succeed(())
        later   <- waiting.join
      yield assertTrue(early.isEmpty, later.status == JobStatus.Enqueued)
    }
  ) @@ TestKit.aspects
