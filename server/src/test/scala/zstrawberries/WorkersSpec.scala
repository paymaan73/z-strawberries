// Worker management on one server: pausing one queue (kept in the log, gated in a cluster
// that is being upgraded), the Busy list with its fan-out to other nodes, the saturation
// gauges with their labels, and the scaling hints.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.http.*
import zio.json.*
import zio.metrics.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.BusyRoutes
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object WorkersSpec extends ZIOSpecDefault:
  def gated(gate: Promise[Nothing, Unit]) =
    JobHandler("gated", ctx => ctx.log("waiting for the gate") *> gate.await)
  val noop = JobHandler("noop", _ => ZIO.unit)
  def setup(handlers: List[JobHandler]) =
    Setup(List(queue("q", partitions = 2), queue("other")), handlers, Nil)

  /** An engine with its own tools: project, node and the cluster version it sees. */
  def named(handlers: List[JobHandler], project: String = "default", node: String = "single",
      version: Int = Int.MaxValue, store: Option[JobStore] = None): ZIO[Scope, Throwable, Engine] =
    for
      calls <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"test-$name")
      tools  = Tools(FakeHttp(calls), db, "http://fake", project = project, node = node,
                 clusterVersion = () => version)
      st    <- store.fold(InMemoryStore.make().map(s => s: JobStore))(ZIO.succeed(_))
      e     <- Engine.make(setup(handlers))
                 .provideSome[Scope](ZLayer.succeed(st), ZLayer.succeed(tools))
    yield e

  def statusAfter(e: Engine, id: String, ms: Long) =
    ZIO.sleep(Duration.fromMillis(ms)) *> e.store.get(id).map(_.map(_.status))

  def gauge(name: String, project: String, queue: String, node: String): UIO[Double] =
    Metric.gauge(name).tagged("project", project).tagged("queue", queue).tagged("node", node)
      .value.map(_.value)

  def leader(project: String, node: String): UIO[Double] =
    Metric.gauge("zstrawberries_project_leader").tagged("project", project).tagged("node", node)
      .value.map(_.value)

  def pause(e: Engine, queue: String, on: Boolean) =
    e.queues.pause(queue, on).mapError(err => RuntimeException(err.message))

  def track(samples: Seq[Saturation.Sample]) = samples.foldLeft(Saturation.Track())(_.next(_))
  def hintAfter(samples: IndexedSeq[Saturation.Sample]) =
    Saturation.hint(samples.last, track(samples))

  def freePort: Task[Int] =
    ZIO.attempt {
      val socket = java.net.ServerSocket(0)
      try socket.getLocalPort finally socket.close()
    }

  def spec = suite("worker management")(
    test("a paused queue accepts jobs but starts none; its running job ends; resume starts them") {
      for
        gate   <- Promise.make[Nothing, Unit]
        e      <- named(List(gated(gate), noop))
        a      <- enqueue(e, request("q", "gated"))
        _      <- waitForStatus(e, a.id, JobStatus.Running)
        paused <- pause(e, "q", on = true)
        b      <- enqueue(e, request("q", "noop")) // a free lane, but the queue is paused
        other  <- enqueue(e, request("other", "noop"))
        held   <- statusAfter(e, b.id, 400)
        _      <- waitForStatus(e, other.id, JobStatus.Succeeded) // other queues go on
        _      <- gate.succeed(())
        doneA  <- waitForStatus(e, a.id, JobStatus.Succeeded)
        still  <- statusAfter(e, b.id, 300)
        info   <- e.queues.infos.map(_.find(_.config.name == "q").get)
        _      <- pause(e, "q", on = false)
        doneB  <- waitForStatus(e, b.id, JobStatus.Succeeded)
      yield assertTrue(
        paused.paused, paused.pausedSince.isDefined,
        held.contains(JobStatus.Enqueued),
        doneA.status == JobStatus.Succeeded,
        still.contains(JobStatus.Enqueued),
        info.paused, info.waiting == 1,
        doneB.status == JobStatus.Succeeded
      )
    },
    test("a pause is kept in the log: after a restart the queue is still paused") {
      for
        dir    <- ZIO.attempt(Files.createTempDirectory("zs-pause"))
        config  = LogStoreConfig.default(dir.toString)
        first  <- ZIO.scoped {
                    for
                      store <- LogStore.make(config)
                      e     <- named(List(noop), store = Some(store))
                      _     <- pause(e, "q", on = true)
                      job   <- enqueue(e, request("q", "noop"))
                    yield job
                  }
        again  <- ZIO.scoped {
                    for
                      store  <- LogStore.make(config)
                      e      <- named(List(noop), store = Some(store))
                      held   <- statusAfter(e, first.id, 400)
                      info   <- e.queues.infos.map(_.find(_.config.name == "q").get)
                      _      <- pause(e, "q", on = false)
                      done   <- waitForStatus(e, first.id, JobStatus.Succeeded)
                    yield (held, info.paused, done.status)
                  }
        resumed <- ZIO.scoped(LogStore.make(config).flatMap(_.pausedQueues))
      yield assertTrue(
        again._1.contains(JobStatus.Enqueued), again._2, again._3 == JobStatus.Succeeded,
        resumed.isEmpty)
    },
    test("a snapshot keeps paused queues, and an old log without them replays unchanged") {
      val state  = MemoryState.empty(10).copy(pausedQueues = Map("q" -> 5L))
      val lines  = LogEntry.fromState(state).map(_.toJson).toList
      val back   = lines.flatMap(_.fromJson[LogEntry].toOption)
                     .foldLeft(MemoryState.empty(10))(LogEntry.applyTo)
      val old    = """{"ScriptDeleted":{"name":"x"}}""".fromJson[LogEntry]
      val resume = LogEntry.applyTo(back, LogEntry.QueuePaused("q", paused = false, 9L))
      assertTrue(back.pausedQueues == Map("q" -> 5L), old.isRight, resume.pausedQueues.isEmpty)
    },
    test("while the cluster is below protocol version 3, pausing answers 409 and writes nothing") {
      for
        store <- InMemoryStore.make()
        e     <- named(List(noop), version = 2, store = Some(store))
        err   <- e.queues.pause("q", on = true).flip
        saved <- store.pausedQueues
        gone  <- e.queues.pause("nope", on = true).flip
      yield assertTrue(
        err.isInstanceOf[ApiError.Conflict], err.message.contains("0.10.0"), saved.isEmpty,
        gone.isInstanceOf[ApiError.NotFound])
    },
    test("busy lists running jobs: project, node, attempt, newest line, a growing run time") {
      for
        gate  <- Promise.make[Nothing, Unit]
        e     <- named(List(gated(gate)), project = "shop", node = "n7")
        job   <- enqueue(e, request("q", "gated"))
        _     <- waitForStatus(e, job.id, JobStatus.Running)
        _     <- ZIO.sleep(200.millis)
        one   <- Busy.rows(e)
        _     <- ZIO.sleep(300.millis)
        two   <- Busy.rows(e)
        _     <- gate.succeed(())
        _     <- waitForStatus(e, job.id, JobStatus.Succeeded)
        after <- Busy.rows(e)
      yield assertTrue(
        one.map(_.id) == List(job.id),
        one.head.project == "shop", one.head.node == "n7", one.head.queue == "q",
        one.head.attempt == 1, one.head.activity.exists(_.contains("waiting for the gate")),
        two.head.runningMillis > one.head.runningMillis,
        after.isEmpty
      )
    },
    test("busy asks the other nodes; one that does not answer is listed, the report partial") {
      for
        gate     <- Promise.make[Nothing, Unit]
        here     <- named(List(gated(gate)), project = "shop", node = "n1")
        there    <- named(List(gated(gate)), project = "mobile", node = "n2")
        a        <- enqueue(here, request("q", "gated"))
        b        <- enqueue(there, request("q", "gated"))
        _        <- waitForStatus(here, a.id, JobStatus.Running)
        _        <- waitForStatus(there, b.id, JobStatus.Running)
        live     <- freePort
        dead     <- freePort
        paused    = ZIO.succeed(List(PausedQueue("mobile", "q", 1L)))
        n2Routes  =
          BusyRoutes.routes(BusyRoutes.Local("n2", ZIO.succeed(List("mobile" -> there)), paused))
        _        <- Server.serve(n2Routes).provide(Server.defaultWithPort(live)).forkScoped
        client   <- ZIO.service[Client]
        peers     = List("n2" -> s"http://127.0.0.1:$live", "n3" -> s"http://127.0.0.1:$dead")
        n1        = BusyRoutes.Local("n1", ZIO.succeed(List("shop" -> here)), paused)
        routes    = BusyRoutes.routes(n1,
                      Some(BusyRoutes.Peers(peers, client, None, 1.second)))
        get       = (q: String) => routes.runZIO(Request.get(URL.decode(s"/busy$q").toOption.get))
                      .flatMap(_.body.asString).map(_.fromJson[BusyReport].toOption.get)
        report   <- get("").repeatUntil(_.jobs.size == 2).timeout(10.seconds)
                      .someOrFail(RuntimeException("no n2"))
        onlyShop <- get("?project=shop")
        _        <- gate.succeed(())
        n3        = report.nodes.find(_.node == "n3")
      yield assertTrue(
        report.partial,
        report.jobs.map(_.node).toSet == Set("n1", "n2"),
        report.nodes.find(_.node == "n2").exists(_.answered),
        n3.exists(n => !n.answered && n.message.nonEmpty),
        report.pausedQueues.map(_.queue) == List("q"),
        onlyShop.jobs.map(_.project) == List("shop"),
        onlyShop.pausedQueues.isEmpty
      )
    }.provideSome[Scope](Client.default),
    test("saturation gauges carry project, queue and node; they go to 0 when the engine stops") {
      for
        gate    <- Promise.make[Nothing, Unit]
        scope   <- Scope.make
        e       <- scope.extend[Any](named(List(gated(gate)), project = "gauges", node = "n5"))
        a       <- enqueue(e, request("q", "gated"))
        b       <- enqueue(e, request("q", "gated"))
        c       <- enqueue(e, request("q", "gated"))
        _       <- waitForStatus(e, a.id, JobStatus.Running)
        _       <- waitForStatus(e, b.id, JobStatus.Running)
        _       <- pause(e, "other", on = true)
        _       <- e.queues.sample
        workers <- gauge("zstrawberries_queue_workers", "gauges", "q", "n5")
        busy    <- gauge("zstrawberries_queue_busy_workers", "gauges", "q", "n5")
        waiting <- gauge("zstrawberries_queue_waiting", "gauges", "q", "n5")
        paused  <- gauge("zstrawberries_queue_paused", "gauges", "other", "n5")
        leads   <- leader("gauges", "n5")
        started <- Metric.counter("zstrawberries_jobs_enqueued_total").tagged("project", "gauges")
                     .tagged("queue", "q").tagged("node", "n5").value.map(_.count)
        info    <- e.queues.infos.map(_.find(_.config.name == "q").get)
        _       <- gate.succeed(())
        _       <- waitForStatus(e, c.id, JobStatus.Succeeded)
        _       <- scope.close(Exit.unit)
        after   <- gauge("zstrawberries_queue_paused", "gauges", "other", "n5")
        gone    <- leader("gauges", "n5")
      yield assertTrue(
        workers == 2.0, busy == 2.0, waiting == 1.0, paused == 1.0, leads == 1.0, started == 3.0,
        info.saturation.exists(s => s.busy == 2 && s.workers == 2 && s.waiting == 1),
        after == 0.0, gone == 0.0)
    },
    suite("scaling hints")(
      test("all lanes busy with jobs waiting for 5 minutes: add lanes") {
        val start = 1000000L
        val samples = (0 to 61).map(i =>
          Saturation.Sample(start + i * 5000L, 4, 4, 30, 0, 60000L + i * 5000L, false, None))
        val hint  = hintAfter(samples)
        val early = hintAfter(samples.take(11))
        assertTrue(hint.exists(_.contains("all 4 lane(s) busy for 5 min")),
          hint.exists(_.contains("add lanes")), early.forall(!_.contains("add lanes")))
      },
      test("held back by the rate limit: more lanes will not help") {
        val samples = (0 to 61).map(i =>
          Saturation.Sample(i * 5000L, 4, 1, 50, 3, 1000L, paused = false, Some("10 a minute")))
        val hint = hintAfter(samples)
        assertTrue(hint.exists(_.contains("rate limit")),
          hint.exists(_.contains("more lanes will not help")))
      },
      test("latency rising without full lanes; nothing while paused or idle") {
        val rising = (0 to 61).map(i =>
          Saturation.Sample(i * 5000L, 4, 2, 10, 0, 60000L + i * 3000L, paused = false, None))
        val idle   = (0 to 61).map(i =>
          Saturation.Sample(i * 5000L, 4, 0, 0, 0, 0, paused = false, None))
        val paused = (0 to 61).map(i =>
          Saturation.Sample(i * 5000L, 4, 4, 30, 0, 600000L + i * 5000L, paused = true, None))
        assertTrue(hintAfter(rising).exists(_.contains("longer and longer")),
          hintAfter(idle).isEmpty, hintAfter(paused).isEmpty)
      }
    )
  ) @@ TestKit.aspects @@ TestAspect.sequential
