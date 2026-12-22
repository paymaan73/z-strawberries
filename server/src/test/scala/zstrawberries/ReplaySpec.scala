// Replays (docs/replay.md): a run records its calls through ctx.tools; a replay answers
// them from the recording, blocks the others (or runs them live when allowed), changes
// nothing about the job, its log or the app database, and can be promoted to a real run.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object ReplaySpec extends ZIOSpecDefault:
  /** HTTP calls that answer "charged:<body>" and remember every call that really ran. */
  final class Payments(val calls: Ref[Vector[String]]) extends HttpCalls:
    def post(url: String, body: String): Task[String] =
      calls.update(_ :+ s"$url $body").as(s"charged:$body")

  // Charges (an HTTP call with an undo), reads the customer, saves the charge (SQL with an
  // undo), then fails when the payload says fail=true.
  val bill = JobHandler("bill", ctx =>
    val db = ctx.tools.appDb
    for
      amount <- ctx.param("amount")
      charge <- ctx.http("charge")(ctx.tools.http.post("http://pay/charge", amount))(id =>
                  ctx.tools.http.post("http://pay/refund", id).unit)
      _      <- db.strings("SELECT name FROM demo_customers WHERE name = ?", "ann")
      _      <- ctx.sql("save")(
                  db.execute("MERGE INTO report_parts (part) KEY (part) VALUES (?)", charge))(
                  _ => db.execute("DELETE FROM report_parts WHERE part = ?", charge).unit)
      _      <- ZIO.when(ctx.paramOr("fail", "false") == "true")(
                  ctx.fail("card_declined", "the card was declined"))
    yield ())

  // Charges in a saved step, then reads, then always fails: a retry skips the charge.
  val stepped = JobHandler("stepped", ctx =>
    for
      _ <- ctx.step("charge")(ctx.tools.http.post("http://pay/charge", "5"))
      _ <- ctx.tools.appDb.strings("SELECT name FROM demo_customers")
      _ <- ctx.fail("boom", "always fails")
    yield ())

  val hang = JobHandler("hang", ctx =>
    ctx.http("reserve")(ctx.tools.http.post("http://pay/reserve", "1"))(_ =>
      ctx.tools.http.post("http://pay/release", "1").unit) *> ZIO.never)

  final case class World(engine: Engine, live: Ref[Vector[String]], db: AppDb, tools: Tools)

  def world(version: Int = Int.MaxValue, record: Boolean = true, attempts: Int = 1)
      : ZIO[Scope, Throwable, World] =
    for
      live  <- Ref.make(Vector.empty[String])
      name  <- Random.nextUUID
      db    <- AppDb.make(s"replay-$name")
      tools  = Tools(Payments(live), db, "http://fake", clusterVersion = () => version,
                 recordCalls = record)
      store <- InMemoryStore.make()
      q      = queue("billing").copy(maxAttempts = attempts, backoffMillis = 1)
      eng   <- Engine.make(Setup(List(q), List(bill, stepped, hang), Nil))
                 .provideSome[Scope](ZLayer.succeed(store: JobStore), ZLayer.succeed(tools))
    yield World(eng, live, db, tools)

  def finished(w: World, handler: String, payload: (String, String)*): Task[Job] =
    for
      job <- enqueue(w.engine, request("billing", handler, payload*))
      out <- waitFor(w.engine, job.id)(_.status.isFinished)
    yield out

  def replay(w: World, id: String, req: RehearsalRequest = RehearsalRequest()): Task[Rehearsal] =
    w.engine.rehearsals.run(id, req, "tester").mapError(e => RuntimeException(e.message))

  def rows(w: World): Task[List[String]] = w.db.strings("SELECT part FROM report_parts")

  def recorded(at: Int, n: Int, key: String, undo: Boolean = false): RecordedCall =
    RecordedCall("j", n, at, "http", "POST", key, "", Some("ok"), true, None, 0L, 0L,
      undo = undo)

  def spec = suite("replay")(
    test("a run records every call it makes through ctx.tools, with its answer") {
      for
        w     <- world()
        job   <- finished(w, "bill", "amount" -> "10")
        calls <- w.engine.store.recordedCalls(job.id)
      yield assertTrue(
        job.status == JobStatus.Succeeded,
        calls.map(c => (c.n, c.kind, c.method, c.attempt)) == List((1, "http", "POST", 1),
          (2, "sql", "query", 1), (3, "sql", "execute", 1)),
        calls.head.target == "http://pay/charge", calls.head.body == "10",
        calls.head.response.contains("charged:10"), calls.head.effect.contains(1),
        calls(1).target == "SELECT name FROM demo_customers WHERE name = ?",
        calls(1).body == """["ann"]""", calls(1).response.contains("[]"), calls(1).effect.isEmpty,
        calls(2).body == """["charged:10"]""", calls(2).response.contains("1"),
        calls(2).effect.contains(2), calls.forall(c => c.ok && !c.undo && !c.truncated))
    },
    test("a replay answers from the recording and changes nothing") {
      for
        w        <- world()
        job      <- finished(w, "bill", "amount" -> "10", "fail" -> "true")
        store     = w.engine.store
        before   <- store.timeline(job.id) <*> store.sideEffects(job.id) <*>
                      store.recordedCalls(job.id)
        live0    <- w.live.get
        rows0    <- rows(w)
        r        <- replay(w, job.id)
        after    <- store.timeline(job.id) <*> store.sideEffects(job.id) <*>
                      store.recordedCalls(job.id)
        jobAfter <- store.get(job.id)
        live1    <- w.live.get
        rows1    <- rows(w)
        listed   <- w.engine.rehearsals.list(job.id)
        again    <- w.engine.rehearsals.get(job.id, r.id)
      yield assertTrue(
        r.status == RehearsalStatus.Failed, r.errorCode.contains("card_declined"),
        r.error.contains("the card was declined"),
        r.steps.map(_.outcome) == List.fill(3)(CallMatch.InOrder),
        r.steps.map(_.recorded.map(_.n)) == List(Some(1), Some(2), Some(3)),
        r.steps.head.response.contains("charged:10"), r.missing.isEmpty,
        r.original.status == JobStatus.Failed, r.original.errorCode.contains("card_declined"),
        r.original.lastAttempt.contains(1), r.original.calls == 3, !r.edited,
        r.timeline.exists(_.message.contains(s"replay ${r.id}")),
        before == after, jobAfter.contains(job), live1 == live0, rows1 == rows0,
        listed.map(_.id) == List(r.id), again == r, r.by == "tester")
    },
    test("an edited payload that changes a call is blocked and reported") {
      for
        w   <- world()
        job <- finished(w, "bill", "amount" -> "10", "fail" -> "true")
        n   <- w.live.get.map(_.size)
        r   <- replay(w, job.id, RehearsalRequest(Some(Map("amount" -> "12", "fail" -> "true"))))
        m   <- w.live.get.map(_.size)
      yield assertTrue(
        r.status == RehearsalStatus.Failed, r.errorCode.contains(Sandbox.blockedCode),
        r.steps.map(_.outcome) == List(CallMatch.Blocked), r.steps.head.body == "12",
        r.steps.head.nearest.map(c => (c.n, c.body)).contains((1, "10")),
        r.missing.map(_.n) == List(1, 2, 3), r.editedKeys == List("amount"), m == n)
    },
    test("with allowLive a call no recording matches really runs") {
      for
        w   <- world()
        job <- finished(w, "bill", "amount" -> "10", "fail" -> "true")
        r   <- replay(w, job.id,
                 RehearsalRequest(Some(Map("amount" -> "12")), allowLive = true))
        l   <- w.live.get
        own <- w.engine.store.recordedCalls(job.id)
      yield assertTrue(
        r.status == RehearsalStatus.Succeeded,
        r.steps.map(_.outcome) == List(CallMatch.Live, CallMatch.OutOfOrder, CallMatch.Live),
        l.last == "http://pay/charge 12", own.size == 3)
    },
    test("promote runs the job again for real with the payload of a replay that worked") {
      for
        w        <- world()
        job      <- finished(w, "bill", "amount" -> "10", "fail" -> "true")
        same     <- replay(w, job.id)
        refused  <- w.engine.rehearsals.promote(job.id, same.id).either
        r        <- replay(w, job.id, RehearsalRequest(Some(Map("amount" -> "10"))))
        promoted <- w.engine.rehearsals.promote(job.id, r.id)
                      .mapError(e => RuntimeException(e.message))
        twice    <- w.engine.rehearsals.promote(job.id, r.id).either
        done     <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        kept     <- w.engine.rehearsals.get(job.id, r.id)
      yield assertTrue(
        same.status == RehearsalStatus.Failed, refused.isLeft,
        r.status == RehearsalStatus.Succeeded, r.editedKeys == List("fail"),
        promoted.payload == Map("amount" -> "10"), twice.isLeft,
        done.payload == Map("amount" -> "10"), kept.promotedAt.isDefined)
    },
    test("saved steps are skipped as in a retry; fresh runs them, answered by an earlier attempt") {
      for
        w     <- world(attempts = 2)
        job   <- finished(w, "stepped")
        calls <- w.engine.store.recordedCalls(job.id)
        r     <- replay(w, job.id)
        f     <- replay(w, job.id, RehearsalRequest(fresh = true))
      yield assertTrue(
        job.attempts == 2, calls.map(c => (c.kind, c.attempt)) ==
          List(("http", 1), ("sql", 1), ("sql", 2)),
        r.steps.map(_.outcome) == List(CallMatch.InOrder), r.errorCode.contains("boom"),
        f.steps.map(_.outcome) == List(CallMatch.EarlierAttempt, CallMatch.InOrder),
        f.fresh)
    },
    test("calls of an undo are recorded as such and never answer a replay") {
      for
        w     <- world()
        job   <- enqueue(w.engine, request("billing", "hang"))
        _     <- w.engine.store.sideEffects(job.id).repeatUntil(_.nonEmpty)
        _     <- w.engine.jobs.stop(job.id).mapError(e => RuntimeException(e.message))
        calls <- w.engine.store.recordedCalls(job.id)
      yield assertTrue(calls.map(c => (c.target, c.undo)) ==
        List(("http://pay/reserve", false), ("http://pay/release", true)))
    },
    test("only ended jobs, known handlers and Scala handlers (without allowLive) replay") {
      for
        w       <- world()
        job     <- enqueue(w.engine, request("billing", "hang"))
        _       <- waitForStatus(w.engine, job.id, JobStatus.Running)
        running <- w.engine.rehearsals.run(job.id, RehearsalRequest(), "t").either
        _       <- w.engine.jobs.interrupt(job.id)
        unknown <- w.engine.rehearsals.run(job.id, RehearsalRequest(handler = Some("nope")), "t")
                     .either
        missing <- w.engine.rehearsals.run("no-such-job", RehearsalRequest(), "t").either
      yield assertTrue(
        running.left.exists(_.isInstanceOf[ApiError.Conflict]),
        unknown.left.exists(_.isInstanceOf[ApiError.BadRequest]),
        missing.left.exists(_.isInstanceOf[ApiError.NotFound]))
    },
    test("results expire and at most `keep` are kept") {
      for
        w    <- world()
        job  <- finished(w, "bill", "amount" -> "1")
        e    = w.engine
        one  <- Rehearsals.make(e.store, e.handlers, e.queues, e.jobs, w.tools, keep = 1)
        a    <- one.run(job.id, RehearsalRequest(), "t")
        b    <- one.run(job.id, RehearsalRequest(), "t")
        kept <- one.list(job.id)
        gone <- one.get(job.id, a.id).either
        zero <- Rehearsals.make(e.store, e.handlers, e.queues, e.jobs, w.tools, ttl = 1.milli)
        c    <- zero.run(job.id, RehearsalRequest(), "t")
        _    <- ZIO.sleep(5.millis)
        late <- zero.get(job.id, c.id).either
      yield assertTrue(kept.map(_.id) == List(b.id), gone.isLeft, late.isLeft)
    },
    test("nothing is recorded before the cluster reaches the version, or when it is off") {
      for
        old  <- world(version = 8)
        a    <- finished(old, "bill", "amount" -> "1")
        off  <- world(record = false)
        b    <- finished(off, "bill", "amount" -> "1")
        none <- old.engine.store.recordedCalls(a.id) <*> off.engine.store.recordedCalls(b.id)
        r    <- replay(old, a.id)
      yield assertTrue(none == (Nil, Nil), r.steps.map(_.outcome) == List(CallMatch.Blocked),
        r.original.lastAttempt.isEmpty, !Tools.recordCallsFromEnv(
          Map("ZSTRAWBERRIES_RECORD_CALLS" -> "off")), Tools.recordCallsFromEnv(Map.empty))
    },
    suite("matching")(
      test("in order first, then out of order, then earlier attempts; each call once") {
        val m0 = CallMatcher.of(List(recorded(1, 1, "a"), recorded(1, 2, "b"),
          recorded(2, 3, "a"), recorded(2, 4, "b"), recorded(2, 5, "c", undo = true)))
        val (x1, m1) = m0.take(RecordedCall.key("http", "POST", "b", ""))
        val (x2, m2) = m1.take(RecordedCall.key("http", "POST", "a", ""))
        val (x3, m3) = m2.take(RecordedCall.key("http", "POST", "a", ""))
        val (x4, m4) = m3.take(RecordedCall.key("http", "POST", "a", ""))
        val (x5, _)  = m4.take(RecordedCall.key("http", "POST", "c", ""))
        assertTrue(
          x1.map((c, how) => (c.n, how)).contains((4, CallMatch.OutOfOrder)),
          x2.map((c, how) => (c.n, how)).contains((3, CallMatch.OutOfOrder)),
          x3.map((c, how) => (c.n, how)).contains((1, CallMatch.EarlierAttempt)),
          x4.isEmpty, x5.isEmpty, m4.missing.isEmpty)
      },
      test("the next call of the last attempt matches in order") {
        val m0 = CallMatcher.of(List(recorded(1, 1, "a"), recorded(1, 2, "b")))
        val (x1, m1) = m0.take(RecordedCall.key("http", "POST", "a", ""))
        val (x2, m2) = m1.take(RecordedCall.key("http", "POST", "b", ""))
        assertTrue(x1.map(_._2).contains(CallMatch.InOrder),
          x2.map(_._2).contains(CallMatch.InOrder), m2.missing.isEmpty,
          m1.missing.map(_.n) == List(2))
      }
    ),
    test("recorded calls are kept in the log, survive a restart and are encrypted at rest") {
      val c = EncryptionSpec.on1
      for
        dir   <- ZIO.attempt(Files.createTempDirectory("zs-replay-test"))
        job    = EncryptionSpec.job(1)
        call   = RecordedCall(job.id, 1, 1, "http", "POST", "http://pay/charge", "secret-body",
                   Some("secret-answer"), true, None, 1L, 2L)
        _     <- ZIO.scoped(LogStore.make(EncryptionSpec.config(dir, c)).flatMap(s =>
                   s.save(job) *> s.recordCall(call) *> s.recordCall(call)))
        back  <- ZIO.scoped(LogStore.make(EncryptionSpec.config(dir, c))
                   .flatMap(_.recordedCalls(job.id)))
        text  <- EncryptionSpec.lines(dir).map(_.mkString("\n"))
        _     <- ZIO.scoped(LogStore.make(EncryptionSpec.config(dir, c)).flatMap(_.delete(job.id)))
        after <- ZIO.scoped(LogStore.make(EncryptionSpec.config(dir, c))
                   .flatMap(_.recordedCalls(job.id)))
      yield assertTrue(back == List(call), !text.contains("secret-answer"),
        !text.contains("secret-body"), after.isEmpty)
    }
  ) @@ TestKit.aspects
