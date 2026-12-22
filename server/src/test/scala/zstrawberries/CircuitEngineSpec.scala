// Circuit breakers in a running engine: a failing host opens its circuit, the jobs that call
// it are held (Enqueued, no attempt counted) and go on when it closes; a retry is held the
// same way; states forced by hand; what counts as a failure; the cluster version gate; the
// HTTP API; and the CircuitOpen alert that opens and resolves with the circuit.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.AlertTestKit.{fakeHttp, incidents}
import zstrawberries.TestKit.*
import zstrawberries.alerts.{AlertChange, Rules, Snapshot}
import zstrawberries.api.ApiRoutes
import zstrawberries.cluster.Protocol
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object CircuitEngineSpec extends ZIOSpecDefault:
  val host = "api.down.test"

  /** The host answers with `status` (200: fine) to every call of `call_api`. */
  def handlers(status: Ref[Int]) = List(
    JobHandler("call_api", ctx =>
      ctx.http(s"POST https://${ctx.paramOr("host", host)}/v1/charges")(
        status.get.flatMap(code =>
          if code == 200 then ZIO.unit else ZIO.fail(HttpStatusError(code, s"answered $code")))
      )(_ => ZIO.unit)),
    JobHandler("hang", ctx => ctx.http(s"POST https://$host/slow")(ZIO.never)(_ => ZIO.unit)),
    zstrawberries.examples.Webhook.handler)

  val settings = CircuitSettings(failureRatePercent = 0, consecutiveFailures = 2, openSeconds = 1,
    maxOpenSeconds = 1, trialCalls = 1)

  def setup(status: Ref[Int], queues: QueueConfig*) = Setup(queues.toList, handlers(status), Nil)

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  def state(e: Engine, h: String = host): Task[CircuitInfo] = ok(e.circuits.view(h))

  def waitState(e: Engine, want: CircuitState, h: String = host): Task[CircuitInfo] =
    state(e, h).filterOrFail(_.state == want)(RuntimeException(s"not $want yet"))
      .retry(Schedule.spaced(20.millis) && Schedule.recurs(500))

  def spec = suite("circuits in the engine")(
    test("a failing host opens its circuit; its jobs are held, then all run once it closes") {
      for
        status <- Ref.make(503)
        e      <- engine(setup(status, QueueConfig("pay", maxAttempts = 1, hosts = List(host))))
        _      <- ok(e.circuits.saveDefaults(settings))
        a      <- enqueue(e, request("pay", "call_api"))
        _      <- waitForStatus(e, a.id, JobStatus.Failed)
        b      <- enqueue(e, request("pay", "call_api"))
        _      <- waitForStatus(e, b.id, JobStatus.Failed)
        open   <- waitState(e, CircuitState.Open)
        held   <- ZIO.foreach(1 to 3)(_ => enqueue(e, request("pay", "call_api")))
        _      <- state(e).filterOrFail(_.held == 3)(RuntimeException("not held yet"))
                    .retry(Schedule.spaced(20.millis) && Schedule.recurs(200))
        info   <- e.queues.infos.map(_.find(_.config.name == "pay").get)
        waiting <- ZIO.foreach(held)(j => e.store.get(j.id).map(_.get))
        lines  <- e.store.timeline(held.head.id)
        _      <- status.set(200)
        done   <- ZIO.foreach(held)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
        after  <- waitState(e, CircuitState.Closed)
      yield assertTrue(
        open.consecutiveFailures == 2, open.trips == 1, open.lastError.exists(_.contains("503")),
        info.heldByCircuit == 3, info.waiting >= 3,
        waiting.forall(j => j.status == JobStatus.Enqueued && j.attempts == 0),
        lines.exists(_.message.startsWith(s"held: the circuit for $host is open")),
        done.forall(_.attempts == 1), after.held == 0, after.trips == 1)
    },
    test("a retry is held while the host's circuit is open, without counting an attempt") {
      for
        status <- Ref.make(503)
        e      <- engine(setup(status, QueueConfig("retry", maxAttempts = 5, backoffMillis = 10)))
        _      <- ok(e.circuits.saveDefaults(settings.copy(openSeconds = 3, maxOpenSeconds = 3)))
        job    <- enqueue(e, request("retry", "call_api"))
        held   <- waitFor(e, job.id)(j => j.status == JobStatus.Enqueued && j.attempts == 2)
        open   <- state(e)
        _      <- status.set(200)
        done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
      yield assertTrue(open.state == CircuitState.Open, open.held == 1, held.attempts == 2,
        done.attempts == 3)
    },
    test("forced open holds a webhook job by its url; forced closed lets it go; reset is auto") {
      for
        status <- Ref.make(200)
        e      <- engine(setup(status, QueueConfig("hooks", maxAttempts = 1)))
        forced <- ok(e.circuits.force("Hooks.Test", CircuitForce.Open))
        job    <- enqueue(e, request("hooks", "webhook", "url" -> "https://hooks.test/in"))
        _      <- state(e, "hooks.test").filterOrFail(_.held == 1)(RuntimeException("not held"))
                    .retry(Schedule.spaced(20.millis) && Schedule.recurs(200))
        still  <- e.store.get(job.id).map(_.get)
        closed <- ok(e.circuits.force("hooks.test", CircuitForce.Closed))
        done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
        book   <- e.store.circuits
        reset  <- ok(e.circuits.reset("hooks.test"))
        after  <- e.store.circuits
      yield assertTrue(forced.state == CircuitState.Open, forced.forced.contains(CircuitForce.Open),
        still.status == JobStatus.Enqueued, closed.state == CircuitState.Closed,
        done.attempts == 1, book.forced("hooks.test").force == CircuitForce.Closed,
        reset.forced.isEmpty, reset.state == CircuitState.Closed, after.forced.isEmpty)
    },
    test("4xx answers do not open it by default; 429 and timeouts do") {
      for
        status <- Ref.make(404)
        e      <- engine(setup(status, QueueConfig("q", maxAttempts = 1, timeoutSeconds = 1)))
        _      <- ok(e.circuits.saveDefaults(settings))
        jobs   <- ZIO.foreach(1 to 4)(_ => enqueue(e, request("q", "call_api", "host" -> "a.test")))
        _      <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Failed))
        four   <- state(e, "a.test")
        _      <- status.set(429)
        more   <- ZIO.foreach(1 to 2)(_ => enqueue(e, request("q", "call_api", "host" -> "b.test")))
        _      <- ZIO.foreachDiscard(more)(j => waitForStatus(e, j.id, JobStatus.Failed))
        limits <- waitState(e, CircuitState.Open, "b.test")
        slow   <- ZIO.foreach(1 to 2)(_ => enqueue(e, request("q", "hang")))
        _      <- ZIO.foreachDiscard(slow)(j => waitForStatus(e, j.id, JobStatus.Failed))
        timed  <- waitState(e, CircuitState.Open)
      yield assertTrue(four.state == CircuitState.Closed, four.calls == 4, four.failures == 0,
        limits.failures == 2, timed.lastError.exists(_.contains("timed out")))
    },
    test("before cluster version 8 nothing is written: forcing and settings answer 409") {
      for
        status <- Ref.make(200)
        e      <- engineAt(setup(status, QueueConfig("q")), Protocol.circuits - 1)
        force  <- e.circuits.force("a.test", CircuitForce.Open).either
        save   <- e.circuits.saveDefaults(CircuitSettings()).either
        reset  <- e.circuits.reset("a.test").either
        book   <- e.store.circuits
      yield assertTrue(force.left.exists(_.isInstanceOf[ApiError.Conflict]),
        save.left.exists(_.isInstanceOf[ApiError.Conflict]), reset.isRight, book.isEmpty)
    },
    test("the HTTP API lists, forces, resets and checks host names and settings") {
      for
        status <- Ref.make(200)
        e      <- engine(setup(status, QueueConfig("q")))
        routes  = ApiRoutes.routes(e)
        opened <- call(routes, Request.post("/circuits/api.stripe.com/open", Body.empty))
        list   <- call(routes, Request.get("/circuits"))
        bad    <- call(routes, Request.post("/circuits/not%20a%20host/open", Body.empty))
        none   <- call(routes, Request.get("/circuits/nobody.test"))
        wrong  <- call(routes, Request.put("/circuits/settings",
                    Body.fromString(CircuitSettings(trialCalls = 0).toJson)))
        own    <- call(routes, Request.put("/circuits/api.stripe.com/settings",
                    Body.fromString(CircuitSettings(trialCalls = 2).toJson)))
        drop   <- call(routes, Request.delete("/circuits/api.stripe.com/settings"))
        again  <- call(routes, Request.delete("/circuits/api.stripe.com/settings"))
        reset  <- call(routes, Request.post("/circuits/api.stripe.com/reset", Body.empty))
      yield assertTrue(
        opened._1 == 200, opened._2.fromJson[CircuitInfo].exists(_.state == CircuitState.Open),
        list._2.fromJson[CircuitOverview].exists(_.circuits.map(_.host) == List("api.stripe.com")),
        bad._1 == 400, none._1 == 404, wrong._1 == 400,
        own._2.fromJson[CircuitInfo].exists(c => c.custom && c.settings.trialCalls == 2),
        drop._2.fromJson[CircuitInfo].exists(!_.custom), again._1 == 404,
        reset._2.fromJson[CircuitInfo]
          .exists(c => c.state == CircuitState.Closed && c.forced.isEmpty))
    },
    test("the CircuitOpen rule fires per host while open and not once it is closed") {
      val rule = AlertRule("c", "Circuits", AlertKind.CircuitOpen)
      val open = CircuitInfo("a.test", CircuitState.Open, since = 1000, openSince = Some(1000),
        calls = 10, failures = 6, held = 4, lastError = Some("503"))
      val snap = Snapshot("shop", 5000, circuits = List(open,
        open.copy(host = "b.test", state = CircuitState.Closed, openSince = None)))
      val fired = Rules.evaluate(rule, snap)
      val waits = Rules.evaluate(rule.copy(seconds = Some(60)), snap)
      val other = Rules.evaluate(rule.copy(hosts = List("c.test")), snap)
      assertTrue(fired.map(_.group) == List("host=a.test"),
        fired.head.title == "Circuit open for a.test", fired.head.detail.contains("4 job(s) held"),
        fired.head.labels.get("host").contains("a.test"), waits.isEmpty, other.isEmpty)
    },
    test("a CircuitOpen rule sends a message when a circuit opens and one when it closes") {
      for
        fake   <- fakeHttp
        status <- Ref.make(503)
        store  <- InMemoryStore.make()
        _      <- AlertTestKit.save(store, AlertChange.ChannelSaved(AlertTestKit.webhook(fake)),
                    AlertChange.RuleSaved(AlertRule("c", "Circuits", AlertKind.CircuitOpen,
                      resolveAfterMinutes = 0)))
        pair   <- AlertTestKit.engine(store, s = setup(status, QueueConfig("pay", maxAttempts = 1)))
        (e, _)  = pair
        _      <- ok(e.circuits.saveDefaults(settings.copy(openSeconds = 30, maxOpenSeconds = 30)))
        jobs   <- ZIO.foreach(1 to 2)(_ => enqueue(e, request("pay", "call_api")))
        _      <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Failed))
        opened <- fake.waitFor(1)
        _      <- ok(e.circuits.reset(host))
        both   <- fake.waitFor(2)
        list   <- incidents(store)(_.forall(!_.open))
      yield assertTrue(opened.head.body.contains(s"Circuit open for $host"),
        both(1).body.contains("incident.resolved"), list.size == 1,
        list.head.labels.get("host").contains(host))
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential

  def call(routes: Routes[Any, Response], request: Request): RIO[Scope, (Int, String)] =
    for
      response <- routes.runZIO(request)
      body     <- response.body.asString
    yield (response.status.code, body)
