// Backup and restore: the whole server or one queue comes back exactly as it was.
package zstrawberries

import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object BackupSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  def setup(more: JobHandler*) =
    Setup(List(queue("a"), queue("b")), noop :: more.toList,
      List(Topic("orders", List(Subscriber("log", "b", "noop")), "orders paid")))

  /** What must be equal after a restore: the jobs, their events and side effects. */
  def state(engine: Engine, queue: Option[String]) =
    for
      jobs    <- engine.store.list(queue, None, Int.MaxValue).map(_.sortBy(_.id))
      events  <- ZIO.foreach(jobs)(j => engine.store.timeline(j.id))
      effects <- ZIO.foreach(jobs)(j => engine.store.sideEffects(j.id))
    yield (jobs, events, effects)

  def spec = suite("backup and restore")(
    test("a whole-server restore brings back every job, event, side effect and topic") {
      for
        engine <- TestKit.engine(setup())
        jobs   <- ZIO.foreach(1 to 5)(i => enqueue(engine, request(if i % 2 == 0 then "a" else "b", "noop", "n" -> i.toString)))
        _      <- ZIO.foreachDiscard(jobs)(j => waitForStatus(engine, j.id, JobStatus.Succeeded))
        later  <- enqueue(engine, request("a", "noop").copy(delaySeconds = Some(3600), idempotencyKey = Some("k")))
        before <- state(engine, None)
        backup <- engine.backups.backup(None, "test")
        // change everything: delete, add, change topics
        _      <- engine.jobs.delete(jobs.head.id)
        extra  <- enqueue(engine, request("b", "noop"))
        _      <- engine.topics.delete("orders")
        _      <- engine.topics.create(TopicRequest("other"))
        result <- engine.backups.restore(backup.toJson.fromJson[Backup].toOption.get, None)
        after  <- state(engine, None)
        topics <- engine.topics.infos
        gone   <- engine.store.get(extra.id)
        again  <- engine.jobs.enqueue(request("a", "noop").copy(idempotencyKey = Some("k")))
      yield assertTrue(
        after._1 == before._1,
        after._2.map(_.filterNot(_.kind == EventKind.Scheduled)) == before._2.map(_.filterNot(_.kind == EventKind.Scheduled)),
        after._3 == before._3,
        topics.map(_.name) == List("orders"),
        gone.isEmpty,
        result.jobs == 6, result.scheduled == 1,
        again.id == later.id // the idempotency key is back too
      )
    },
    test("a queue restore changes only that queue") {
      for
        engine <- TestKit.engine(setup())
        a1     <- enqueue(engine, request("a", "noop"))
        _      <- waitForStatus(engine, a1.id, JobStatus.Succeeded)
        backup <- engine.backups.backup(Some("a"), "test")
        a2     <- enqueue(engine, request("a", "noop"))
        b1     <- enqueue(engine, request("b", "noop"))
        _      <- waitForStatus(engine, b1.id, JobStatus.Succeeded)
        _      <- engine.backups.restore(backup, None)
        inA    <- engine.store.list(Some("a"), None, 100)
        inB    <- engine.store.list(Some("b"), None, 100)
        topics <- engine.topics.infos
      yield assertTrue(backup.topics.isEmpty, inA.map(_.id) == List(a1.id), inB.map(_.id) == List(b1.id),
        topics.map(_.name) == List("orders"))
    },
    test("restored unfinished jobs go on: a running job continues after its saved steps") {
      for
        firstRuns <- Ref.make(0)
        gate      <- Promise.make[Nothing, Unit]
        twoSteps   = JobHandler("two_steps", ctx =>
                       ctx.step("first")(firstRuns.update(_ + 1).as(1)) *> ctx.step("second")(gate.await.as(2)).unit)
        source    <- TestKit.engine(setup(twoSteps))
        job       <- enqueue(source, request("a", "two_steps"))
        _         <- waitFor(source, job.id)(_.checkpoints.contains("step:first"))
        timed     <- enqueue(source, request("b", "noop").copy(delaySeconds = Some(1)))
        backup    <- source.backups.backup(None, "test") // job is Running here
        _         <- gate.succeed(())
        // a second server gets the backup
        target    <- TestKit.engine(setup(twoSteps))
        result    <- target.backups.restore(backup, None)
        done      <- waitForStatus(target, job.id, JobStatus.Succeeded)
        fired     <- waitForStatus(target, timed.id, JobStatus.Succeeded)
        runs      <- firstRuns.get
        events    <- target.store.timeline(job.id)
      yield assertTrue(
        backup.jobs.find(_.id == job.id).exists(_.status == JobStatus.Running),
        result.enqueued == 1, result.scheduled == 1,
        runs == 1, // the first step was not done again
        done.checkpoints == Map("step:first" -> "1", "step:second" -> "2"),
        events.exists(_.kind == EventKind.Recovered),
        fired.status == JobStatus.Succeeded
      )
    },
    test("running jobs are interrupted and waiting ones leave their lanes") {
      for
        started <- Promise.make[Nothing, Unit]
        hang     = JobHandler("hang", _ => started.succeed(()) *> ZIO.never)
        engine  <- TestKit.engine(setup(hang))
        backup  <- engine.backups.backup(Some("a"), "test") // queue a is empty
        busy    <- enqueue(engine, request("a", "hang"))
        _       <- started.await
        waiting <- enqueue(engine, request("a", "hang")) // one lane: it waits behind busy
        result  <- engine.backups.restore(backup, None)
        _       <- ZIO.sleep(300.millis)
        left    <- engine.store.list(Some("a"), None, 10)
        stopped <- engine.running.isRunning(busy.id)
      yield assertTrue(result.removed >= 2, left.isEmpty, !stopped, waiting.status == JobStatus.Enqueued)
    } @@ TestAspect.withLiveClock,
    test("a backup with unknown queues or handlers is refused and nothing changes") {
      for
        engine <- TestKit.engine(setup())
        job    <- enqueue(engine, request("a", "noop"))
        _      <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        good   <- engine.backups.backup(None, "test")
        stray   = good.jobs.head.copy(id = "x1", queue = "nowhere")
        noHand  = good.jobs.head.copy(id = "x2", handler = "gone", status = JobStatus.Enqueued)
        r1     <- engine.backups.restore(good.copy(jobs = stray :: good.jobs), None).either
        r2     <- engine.backups.restore(good.copy(jobs = noHand :: good.jobs), None).either
        r3     <- engine.backups.restore(good.copy(format = 9), None).either
        r4     <- engine.backups.restore(good, Some("missing")).either
        still  <- engine.store.get(job.id)
      yield assertTrue(
        r1.left.exists(_.message.contains("nowhere")),
        r2.left.exists(_.message.contains("gone")),
        r3.isLeft, r4.isLeft, still.isDefined
      )
    }
  ) @@ TestKit.aspects
