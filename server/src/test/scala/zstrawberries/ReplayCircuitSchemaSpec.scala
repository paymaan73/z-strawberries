// Replays next to circuit breakers and payload schemas (docs/replay.md, "Replays, circuit
// breakers and schemas"): a replay, also its live calls, never counts for a circuit and is
// not held by an open one; a recorded non-2xx answer replays with its status; promote checks
// the payload against an enforced schema (422); neither a replay nor a promote is learned
// from.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object ReplayCircuitSchemaSpec extends ZIOSpecDefault:
  val host = "api.down.test"

  /** HTTP calls: every call to `host` answers 503; others answer "ok:<body>". */
  final class Calls(val made: Ref[Vector[String]]) extends HttpCalls:
    def post(url: String, body: String): Task[String] =
      made.update(_ :+ s"$url $body") *>
        (if url.contains(host) then ZIO.fail(HttpStatusError(503, s"POST $url -> 503: busy"))
         else ZIO.succeed(s"ok:$body"))

  // Calls the failing host (a side effect with its URL in the name, so circuits see it).
  val callDown = JobHandler("call_down", ctx =>
    val url = s"https://$host/v1/charges"
    ctx.http(s"POST $url")(ctx.tools.http.post(url, ctx.paramOr("body", "1")))(_ => ZIO.unit)
      .unit)

  // Charges `amount` at a working host.
  val charge = JobHandler("charge", ctx =>
    for
      amount <- ctx.param("amount")
      _      <- ctx.http("POST http://pay.test/charge")(
                  ctx.tools.http.post("http://pay.test/charge", amount))(_ => ZIO.unit)
      _      <- ZIO.when(ctx.paramOr("fail", "no") == "yes")(ctx.fail("declined", "declined"))
    yield ())

  def world: ZIO[Scope, Throwable, (Engine, Ref[Vector[String]])] =
    for
      made  <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"cross-$name")
      tools  = Tools(Calls(made), db, "http://fake")
      store <- InMemoryStore.make()
      q      = queue("q").copy(maxAttempts = 1, backoffMillis = 1)
      eng   <- Engine.make(Setup(List(q), List(callDown, charge), Nil))
                 .provideSome[Scope](ZLayer.succeed(store: JobStore), ZLayer.succeed(tools))
    yield (eng, made)

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  def finished(e: Engine, handler: String, payload: (String, String)*): Task[Job] =
    for
      job <- enqueue(e, request("q", handler, payload*))
      out <- waitFor(e, job.id)(_.status.isFinished)
    yield out

  def replay(e: Engine, id: String, req: RehearsalRequest = RehearsalRequest()) =
    ok(e.rehearsals.run(id, req, "tester"))

  def spec = suite("replays with circuits and schemas")(
    test("a replay does not count for a circuit, is not held by an open one, and replays the " +
        "recorded status") {
      for
        w         <- world
        e          = w._1
        made       = w._2
        job       <- finished(e, "call_down")
        before    <- ok(e.circuits.view(host))
        calls     <- ok(e.rehearsals.calls(job.id))
        r1        <- replay(e, job.id)
        _         <- ok(e.circuits.force(host, CircuitForce.Open))
        r2        <- replay(e, job.id)
        live      <- replay(e, job.id, RehearsalRequest(payload = Some(Map("body" -> "2")),
                       allowLive = true))
        after     <- ok(e.circuits.view(host))
        real      <- made.get
      yield assertTrue(
        job.status == JobStatus.Failed, job.errorCode.contains("HttpStatusError"),
        before.calls == 1, before.failures == 1,
        calls.head.status.contains(503),
        r1.status == RehearsalStatus.Failed, r1.errorCode.contains("HttpStatusError"),
        r1.steps.head.outcome == CallMatch.InOrder, r1.error.exists(_.contains("503")),
        r2.status == RehearsalStatus.Failed, r2.steps.head.outcome == CallMatch.InOrder,
        live.steps.head.outcome == CallMatch.Live, live.errorCode.contains("HttpStatusError"),
        after.calls == 1, after.failures == 1, after.held == 0,
        real.size == 2) // the run and the live call, not the replays from the recording
    },
    test("promote is refused with 422 when the payload breaks an enforced schema; replays " +
        "and promotes are not learned from") {
      for
        e        <- world.map(_._1)
        _        <- ok(e.schemas.edit("charge",
                      SchemaEdit(List(SchemaField("amount", List("integer"))))))
        _        <- ok(e.schemas.saveSettings("charge", SchemaSettings(mode = SchemaMode.Enforce)))
        job      <- finished(e, "charge", "amount" -> "5", "fail" -> "yes")
        learned  <- ok(e.schemas.view("charge")).map(_.payloads)
        drift    <- e.schemas.recent.map(_.get("charge").fold(0)(_.size))
        bad      <- replay(e, job.id, RehearsalRequest(payload = Some(Map("amount" -> "\"abc\"")),
                      allowLive = true))
        refused  <- e.rehearsals.promote(job.id, bad.id).either
        good     <- replay(e, job.id, RehearsalRequest(payload = Some(Map("amount" -> "5")),
                      allowLive = true))
        promoted <- ok(e.rehearsals.promote(job.id, good.id))
        _        <- waitFor(e, job.id)(_.status == JobStatus.Succeeded)
        learned2 <- ok(e.schemas.view("charge")).map(_.payloads)
        drift2   <- e.schemas.recent.map(_.get("charge").fold(0)(_.size))
        enqueue  <- e.jobs.enqueue(request("q", "charge", "amount" -> "\"abc\"")).either
      yield assertTrue(
        job.status == JobStatus.Failed, learned == 1L,
        bad.status == RehearsalStatus.Succeeded,
        refused.left.exists {
          case ApiError.Invalid(_, problems) => problems.exists(_.path == "amount")
          case _                             => false
        },
        good.status == RehearsalStatus.Succeeded, promoted.payload == Map("amount" -> "5"),
        learned2 == learned, drift2 == drift,
        enqueue.left.exists(_.isInstanceOf[ApiError.Invalid]))
    }
  )
