// Helpers for the tests: an engine on the in-memory store, fake HTTP, and waiting helpers.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

/** HTTP calls that only remember what was called. */
final class FakeHttp(val calls: Ref[Vector[String]]) extends HttpCalls:
  def post(url: String, body: String): Task[String] = calls.update(_ :+ s"$url $body").as("ok")

object TestKit:
  def queue(name: String, partitions: Int = 1): QueueConfig =
    QueueConfig(name, None, FullStrategy.BackPressure, partitions, 1, 10, 30)

  def request(queue: String, handler: String, payload: (String, String)*): EnqueueRequest =
    EnqueueRequest(queue, handler, payload.toMap)

  /** A fresh engine on a fresh in-memory store (and its own H2 "app database"). */
  def engine(setup: Setup, store: JobStore, scripts: ScriptConfig = ScriptConfig.off,
      work: WorkSwitch = WorkSwitch()): ZIO[Scope, Throwable, Engine] =
    for
      calls <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"test-$name")
      tools  = Tools(FakeHttp(calls), db, "http://fake", scripts, work)
      eng   <- Engine.make(setup).provideSome[Scope](ZLayer.succeed(store), ZLayer.succeed(tools))
    yield eng

  def engine(setup: Setup): ZIO[Scope, Throwable, Engine] =
    InMemoryStore.make().flatMap(store => engine(setup, store))

  /** An engine that sees the cluster at this protocol version (a single server sees all). */
  def engineAt(setup: Setup, version: Int, store: Option[JobStore] = None)
      : ZIO[Scope, Throwable, Engine] =
    for
      calls <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"test-$name")
      tools  = Tools(FakeHttp(calls), db, "http://fake", clusterVersion = () => version)
      st    <- store.fold(InMemoryStore.make().map(s => s: JobStore))(ZIO.succeed(_))
      eng   <- Engine.make(setup).provideSome[Scope](ZLayer.succeed(st), ZLayer.succeed(tools))
    yield eng

  /** Waits (real time, max 10 s) until the job matches. Works with TestClock too. */
  def waitFor(engine: Engine, id: String)(ok: Job => Boolean): Task[Job] =
    engine.store.get(id).flatMap {
      case Some(job) if ok(job) => ZIO.succeed(job)
      case _                    => ZIO.fail(RuntimeException(s"job $id not ready"))
    }.retry(Schedule.spaced(10.millis) && Schedule.recurs(1000)).withClock(Clock.ClockLive)

  def waitForStatus(engine: Engine, id: String, status: JobStatus): Task[Job] =
    waitFor(engine, id)(_.status == status)

  def enqueue(engine: Engine, req: EnqueueRequest): Task[Job] =
    engine.jobs.enqueue(req).mapError(e => RuntimeException(e.message))

  /** Real clock and random ids, no log noise, and a safety timeout. */
  val aspects =
    TestAspect.withLiveClock @@ TestAspect.withLiveRandom @@ TestAspect.silentLogging @@
      TestAspect.timeout(60.seconds)
