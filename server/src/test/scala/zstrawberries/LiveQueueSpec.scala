// Live queue changes: a project's queues are added, changed and removed in its running
// engine, without a restart and without interrupting running jobs; a removed queue's pause
// does not come back with a new queue of the same name.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.{InMemoryStore, LogStoreConfig}

object LiveQueueSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  def gated(gate: Promise[Nothing, Unit]) = JobHandler("gated", _ => gate.await)

  def tempDir: Task[Path] = ZIO.attempt(Files.createTempDirectory("zs-live-queues"))

  def projects(dir: Path, handlers: List[JobHandler]): ZIO[Scope, Throwable, Projects[Unit]] =
    for
      calls   <- Ref.make(Vector.empty[String])
      name    <- Random.nextUUID
      db      <- AppDb.make(s"test-$name")
      tools    = Tools(FakeHttp(calls), db, "http://fake")
      builtIn <- TestKit.engine(Setup(List(queue("main")), handlers, Nil))
      config   = LogStoreConfig.default(dir.toString)
      ps      <- Projects.make("acme", "Acme", config, handlers, builtIn, (_, _) => ())
                   .provideSome[Scope](ZLayer.succeed(tools))
    yield ps

  def engineOf(ps: Projects[Unit], name: String): Task[Engine] =
    ps.running(name).someOrFail(RuntimeException(s"no $name")).map(_.engine)

  def running(e: Engine, queue: String): Task[Int] = e.running.count(queue)

  def atLeast(e: Engine, queue: String, n: Int): Task[Unit] =
    running(e, queue).filterOrFail(_ >= n)(RuntimeException(s"fewer than $n running"))
      .retry(Schedule.spaced(20.millis) && Schedule.recurs(250)).unit

  def spec = suite("live queue changes")(
    test("a project's queues change in its running engine: running jobs go on, new ones use it") {
      ZIO.scoped {
        for
          dir    <- tempDir
          gate   <- Promise.make[Nothing, Unit]
          ps     <- projects(dir, List(noop, gated(gate)))
          _      <- ps.add(NewProject("shop", None, List(queue("q"))))
          before <- engineOf(ps, "shop")
          first  <- enqueue(before, request("q", "gated"))
          _      <- waitForStatus(before, first.id, JobStatus.Running)
          more   <- ZIO.foreach(1 to 2)(_ => enqueue(before, request("q", "gated")))
          _      <- ZIO.sleep(200.millis)
          one    <- running(before, "q")
          wider   = queue("q", 3).copy(timeoutSeconds = 60, rateLimit = Some(RateLimit(100, 1)))
          info   <- ps.change("shop", ProjectChange(None, Some(List(wider, queue("extra")))))
          after  <- engineOf(ps, "shop")
          _      <- atLeast(after, "q", 3)
          extra  <- enqueue(after, request("extra", "noop"))
          _      <- waitForStatus(after, extra.id, JobStatus.Succeeded)
          _      <- gate.succeed(())
          _      <- ZIO.foreachDiscard(first :: more.toList)(j =>
                      waitForStatus(after, j.id, JobStatus.Succeeded))
          events <- after.store.timeline(first.id).map(_.map(_.kind))
        yield assertTrue(
          after eq before, // the same engine: no restart
          one == 1,
          info.queues.map(_.name) == List("q", "extra"),
          after.queues.config("q").exists(c => c.partitions == 3 && c.timeoutSeconds == 60),
          events.count(_ == EventKind.Started) == 1,
          !events.contains(EventKind.Recovered), !events.contains(EventKind.Interrupted)
        )
      }
    },
    test("fewer workers: running jobs finish, waiting jobs are kept, then one runs at a time") {
      for
        gate  <- Promise.make[Nothing, Unit]
        busy  <- Ref.make(0)
        most  <- Ref.make(0)
        count  = JobHandler("count", _ =>
                   busy.updateAndGet(_ + 1).flatMap(n => most.update(_.max(n))) *>
                     ZIO.sleep(50.millis) *> busy.update(_ - 1))
        e     <- engine(Setup(List(queue("q", 3)), List(gated(gate), count), Nil))
        held  <- ZIO.foreach(1 to 3)(_ => enqueue(e, request("q", "gated")))
        _     <- atLeast(e, "q", 3)
        waits <- ZIO.foreach(1 to 6)(_ => enqueue(e, request("q", "count")))
        _     <- e.queues.reconfigure(List(queue("q", 1)))
        _     <- ZIO.sleep(200.millis)
        still <- running(e, "q")
        _     <- gate.succeed(())
        _     <- ZIO.foreachDiscard(held ++ waits)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
        top   <- most.get
      yield assertTrue(still == 3, top == 1)
    },
    test("jobs of one key keep their order while the number of workers changes") {
      for
        log  <- Ref.make(Vector.empty[Int])
        rec   = JobHandler("rec", ctx =>
                  ZIO.sleep(30.millis) *> log.update(_ :+ ctx.paramOr("n", "0").toInt))
        e    <- engine(Setup(List(queue("q", 1)), List(rec), Nil))
        jobs <- ZIO.foreach(1 to 20) { n =>
                  enqueue(e, request("q", "rec", "n" -> n.toString).copy(key = Some("k"))) <*
                    ZIO.when(n == 5)(e.queues.reconfigure(List(queue("q", 4)))) <*
                    ZIO.when(n == 12)(e.queues.reconfigure(List(queue("q", 2))))
                }
        _    <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
        seen <- log.get
      yield assertTrue(seen == (1 to 20).toVector)
    },
    test("a new rate limit applies to the next start: lifting it lets a held job start") {
      val limited = queue("q").copy(rateLimit = Some(RateLimit(1, 600)))
      for
        e      <- engine(Setup(List(limited), List(noop), Nil))
        first  <- enqueue(e, request("q", "noop"))
        second <- enqueue(e, request("q", "noop"))
        _      <- waitForStatus(e, first.id, JobStatus.Succeeded)
        _      <- ZIO.sleep(300.millis)
        held   <- e.store.get(second.id).map(_.map(_.status))
        _      <- e.queues.reconfigure(List(queue("q")))
        done   <- waitForStatus(e, second.id, JobStatus.Succeeded)
      yield assertTrue(held.contains(JobStatus.Enqueued), done.status == JobStatus.Succeeded)
    },
    test("an empty queue is removed at once; its name is then unknown") {
      for
        e    <- engine(Setup(List(queue("q"), queue("old")), List(noop), Nil))
        _    <- e.queues.reconfigure(List(queue("q")))
        err  <- e.jobs.enqueue(request("old", "noop")).flip
        ok   <- enqueue(e, request("q", "noop"))
        _    <- waitForStatus(e, ok.id, JobStatus.Succeeded)
        info <- e.queues.infos
      yield assertTrue(err.isInstanceOf[ApiError.BadRequest] || err.isInstanceOf[ApiError.NotFound],
        info.map(_.config.name) == List("q"))
    },
    test("a queue removed while paused and added again with the same name is not paused") {
      for
        e      <- engine(Setup(List(queue("q"), queue("extra")), List(noop), Nil))
        _      <- e.queues.pause("extra", on = true)
        paused <- e.queues.paused
        _      <- e.queues.reconfigure(List(queue("q")))
        _      <- e.queues.reconfigure(List(queue("q"), queue("extra")))
        after  <- e.queues.paused
        job    <- enqueue(e, request("extra", "noop"))
        done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
        saved  <- e.store.pausedQueues
      yield assertTrue(paused.map(_._1) == List("extra"), after.isEmpty, saved.isEmpty,
        done.status == JobStatus.Succeeded)
    },
    test("an engine that starts without a paused queue forgets that queue's pause") {
      for
        store <- InMemoryStore.make()
        _     <- store.savePaused("gone", paused = true, 1L)
        _     <- store.savePaused("q", paused = true, 1L)
        e     <- engine(Setup(List(queue("q")), List(noop), Nil), store)
        left  <- store.pausedQueues
      yield assertTrue(left.keySet == Set("q"))
    },
    test("a queue with unfinished jobs is not removed (409); its settings still change") {
      ZIO.scoped {
        for
          dir   <- tempDir
          ps    <- projects(dir, List(noop))
          _     <- ps.add(NewProject("shop", None, List(queue("q"), queue("later"))))
          shop  <- engineOf(ps, "shop")
          _     <- enqueue(shop, request("later", "noop").copy(delaySeconds = Some(3600)))
          no    <- ps.change("shop", ProjectChange(None, Some(List(queue("q"))))).flip
          yes   <- ps.change("shop", ProjectChange(None, Some(List(queue("q"), queue("later", 2)))))
          bad   <- ps.change("shop", ProjectChange(None,
                     Some(List(queue("q").copy(killAfterSeconds = 0), queue("later"))))).flip
          worse <- ps.change("shop", ProjectChange(None,
                     Some(List(queue("q").copy(agingSeconds = 0), queue("later"))))).flip
        yield assertTrue(
          no.isInstanceOf[ApiError.Conflict], no.message.contains("later"),
          yes.queues.find(_.name == "later").exists(_.partitions == 2),
          bad.isInstanceOf[ApiError.BadRequest], worse.isInstanceOf[ApiError.BadRequest])
      }
    },
    test("QueueManager.differences says what changed, in words") {
      val a = queue("q")
      val b = a.copy(partitions = 4, rateLimit = Some(RateLimit(10, 60)))
      val text = QueueManager.differences(a, b)
      assertTrue(text.contains("partitions"), text.contains("rateLimit"), !text.contains("name"))
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
