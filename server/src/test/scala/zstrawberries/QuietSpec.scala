// Quiet mode and a gentle stop: while the server is quiet no new job and no new attempt
// starts, running jobs go on to their end, and a stop waits for them (up to a limit).
package zstrawberries

import zio.*
import zio.http.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.LiveRoutes
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object QuietSpec extends ZIOSpecDefault:
  def gated(gate: Promise[Nothing, Unit]) = JobHandler("gated", _ => gate.await)
  val noop = JobHandler("noop", _ => ZIO.unit)

  def quietEngine(handlers: List[JobHandler], q: QueueConfig = queue("q", partitions = 2)) =
    for
      work  <- ZIO.succeed(WorkSwitch())
      store <- InMemoryStore.make()
      e     <- engine(Setup(List(q), handlers, Nil), store, work = work)
    yield (e, work)

  def stillAfter(e: Engine, id: String, ms: Long) =
    ZIO.sleep(Duration.fromMillis(ms)) *> e.store.get(id).map(_.map(_.status))

  def spec = suite("quiet and gentle stop")(
    test("a running job ends; a new job waits while quiet and starts after resume") {
      for
        gate     <- Promise.make[Nothing, Unit]
        started  <- quietEngine(List(gated(gate), noop))
        (e, work) = started
        a        <- enqueue(e, request("q", "gated"))
        _        <- waitForStatus(e, a.id, JobStatus.Running)
        _        <- work.quiet
        b        <- enqueue(e, request("q", "noop")) // a free lane, but the server is quiet
        held     <- stillAfter(e, b.id, 400)
        waiting  <- e.queues.infos.map(_.head.waiting)
        busy     <- work.running
        _        <- gate.succeed(())
        doneA    <- waitForStatus(e, a.id, JobStatus.Succeeded)
        stillB   <- stillAfter(e, b.id, 300)
        _        <- work.resume
        doneB    <- waitForStatus(e, b.id, JobStatus.Succeeded)
      yield assertTrue(
        held.contains(JobStatus.Enqueued),
        waiting == 1, // the held job still counts as waiting
        busy == 1,
        doneA.status == JobStatus.Succeeded,
        stillB.contains(JobStatus.Enqueued),
        doneB.status == JobStatus.Succeeded
      )
    },
    test("while quiet, a failed job does not start its next attempt") {
      for
        gate     <- Promise.make[Nothing, Unit]
        calls    <- Ref.make(0)
        h         = JobHandler("once", ctx =>
                      calls.updateAndGet(_ + 1).flatMap(n =>
                        ZIO.when(n == 1)(gate.await *> ctx.fail("busy", "try later")).unit))
        started  <- quietEngine(List(h), queue("q").copy(maxAttempts = 3, backoffMillis = 10))
        (e, work) = started
        job      <- enqueue(e, request("q", "once"))
        _        <- waitForStatus(e, job.id, JobStatus.Running)
        _        <- work.quiet
        _        <- gate.succeed(())
        _        <- ZIO.sleep(500.millis)
        tries    <- calls.get
        _        <- work.resume
        done     <- waitForStatus(e, job.id, JobStatus.Succeeded)
        after    <- calls.get
      yield assertTrue(tries == 1, after == 2, done.status == JobStatus.Succeeded)
    },
    test("a gentle stop waits for running jobs, and gives up after its timeout") {
      for
        gate     <- Promise.make[Nothing, Unit]
        never    <- Promise.make[Nothing, Unit]
        started  <- quietEngine(List(gated(gate), JobHandler("stuck", _ => never.await)))
        (e, work) = started
        a        <- enqueue(e, request("q", "gated"))
        _        <- waitForStatus(e, a.id, JobStatus.Running)
        drain    <- work.drain(10.seconds).fork
        early    <- ZIO.sleep(300.millis) *> drain.poll
        _        <- gate.succeed(())
        left     <- drain.join
        quiet    <- work.isQuiet
        _        <- work.resume
        b        <- enqueue(e, request("q", "stuck"))
        _        <- waitForStatus(e, b.id, JobStatus.Running)
        t0       <- Clock.nanoTime
        stuck    <- work.drain(300.millis)
        took     <- Clock.nanoTime.map(t => (t - t0) / 1000000)
      yield assertTrue(early.isEmpty, left == 0, quiet, stuck == 1, took < 2000)
    },
    test("GET /quiet, POST /quiet and POST /resume") {
      val work   = WorkSwitch()
      val routes = LiveRoutes.quiet(work)
      def call(method: Method, path: String) =
        routes.runZIO(Request(method = method, url = URL(Path.decode(path)))).flatMap(_.body.asString)
      for
        before <- call(Method.GET, "/quiet")
        quiet  <- call(Method.POST, "/quiet")
        flag   <- work.isQuiet
        resume <- call(Method.POST, "/resume")
      yield assertTrue(
        before.contains("\"quiet\":false"),
        quiet.contains("\"quiet\":true"),
        flag,
        resume.contains("\"quiet\":false")
      )
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
