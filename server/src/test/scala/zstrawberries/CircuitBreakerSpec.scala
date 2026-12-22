// The circuit breaker rules on their own (pure): when a circuit opens, how long it stays
// open, the trials of half-open, which errors count, host names, settings checks, and the
// settings and forced states in the log (replay and snapshot).
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.test.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.model.CircuitState.*
import zstrawberries.store.*

object CircuitBreakerSpec extends ZIOSpecDefault:
  val s = CircuitSettings(failureRatePercent = 50, minCalls = 4, windowSeconds = 10,
    consecutiveFailures = 3, openSeconds = 2, maxOpenSeconds = 5, trialCalls = 2)

  def calls(b: Breaker, outcomes: List[(Long, Boolean)], set: CircuitSettings)
      : (Breaker, List[Breaker.Move]) =
    outcomes.foldLeft((b, List.empty[Breaker.Move])) { case ((x, moves), (at, failed)) =>
      val (next, m) = x.record(at, Option.when(failed)("503"), set)
      (next, moves ++ m)
    }

  val ForceOpen = CircuitForce.Open

  def spec = suite("circuit breaker")(
    test("failures in a row open it; a success in between resets the count") {
      val row     = s.copy(failureRatePercent = 0)
      val (a, m1) = calls(Breaker.fresh("h", 0), List(1L -> true, 2L -> true, 3L -> false,
        4L -> true, 5L -> true), row)
      val (b, m2) = a.record(6, Some("503"), row)
      assertTrue(a.state == Closed, m1.isEmpty, b.state == Open,
        m2.map(_.to).contains(Open), b.reason == "3 failures in a row", b.retryAt.contains(2006L),
        b.openSince.contains(6L), b.trips == 1)
    },
    test("a failed share of the window opens it, but only with the minimum of calls") {
      val rate = s.copy(consecutiveFailures = 0)
      def run(list: List[Boolean]) =
        list.zipWithIndex.foldLeft(Breaker.fresh("h", 0))((b, p) =>
          b.record(p._2.toLong, Option.when(p._1)("x"), rate)._1)
      val few  = run(List(true, false, true))           // 3 calls: under minCalls
      val half = run(List(true, false, true, false))    // 4 calls, 50%
      val old  = run(List(true, true)).record(20000, None, rate)._1 // the window slid
      assertTrue(few.state == Closed, half.state == Open, half.reason.contains("2 of 4"),
        old.window.size == 1)
    },
    test("open, then half-open after its time; trials close it; a failed trial opens it longer") {
      val open      = Breaker.fresh("h", 0).open(1000, s, "test")._1
      val still     = open.tick(2999)._1
      val (half, m) = open.tick(3000)
      val a         = half.admit("j1", s).get
      val b         = a.admit("j2", s).get
      val third     = b.admit("j3", s)
      val again     = b.admit("j1", s)
      val one       = b.record(3100, None, s)._1
      val (closed, mc) = one.record(3200, None, s)
      val (reopened, _) = b.record(3100, Some("boom"), s)
      val (longer, _) = reopened.tick(3100 + 4000)._1.record(7200, Some("x"), s)
      assertTrue(still.state == Open, half.state == HalfOpen, m.exists(_.to == HalfOpen),
        third.isEmpty, again.isDefined, one.state == HalfOpen, closed.state == Closed,
        mc.exists(_.to == Closed), closed.streak == 0, closed.openSince.isEmpty,
        reopened.state == Open, reopened.retryAt.contains(3100L + 4000), // doubled: 2 s, 4 s
        longer.retryAt.contains(7200L + 5000))                           // capped at 5 s
    },
    test("released claims free a trial place; closed admits all, open none") {
      val half = Breaker.fresh("h", 0).copy(state = HalfOpen).admit("a", s).get.admit("b", s).get
      assertTrue(half.admit("c", s).isEmpty, half.release("a").admit("c", s).isDefined,
        Breaker.fresh("h", 0).admit("x", s).isDefined,
        Breaker.fresh("h", 0).copy(state = Open).admit("x", s).isEmpty)
    },
    test("disabled settings never open it by themselves") {
      val off = s.copy(enabled = false)
      val b = (1 to 20).foldLeft(Breaker.fresh("h", 0))((b, i) => b.record(i, Some("x"), off)._1)
      assertTrue(b.state == Closed, b.consecutive == 20)
    },
    test("host names come from URLs in a side effect's name, lowercase, without port") {
      assertTrue(
        HostNames.inText("POST https://API.Stripe.com:443/v1/charges").contains("api.stripe.com"),
        HostNames.inText("GET http://user@10.0.0.7:8080/x").contains("10.0.0.7"),
        HostNames.inText("charge card").isEmpty,
        HostNames.normal("api.stripe.com.").contains("api.stripe.com"),
        HostNames.normal("not a host").isEmpty,
        HostNames.normal("").isEmpty)
    },
    test("5xx, 429, timeouts and connection errors are told apart from 4xx and others") {
      import FailureKind.*
      assertTrue(
        HostNames.classify(HttpStatusError(503, "x")) == ServerError,
        HostNames.classify(HttpStatusError(429, "x")) == TooManyRequests,
        HostNames.classify(HttpStatusError(404, "x")) == ClientError,
        HostNames.classify(java.util.concurrent.TimeoutException()) == Timeout,
        HostNames.classify(java.net.ConnectException("refused")) == Connection,
        HostNames.classify(RuntimeException("wrap", java.net.UnknownHostException("x"))) ==
          Connection,
        HostNames.classify(RuntimeException("boom")) == Other,
        !CircuitSettings().failOn.contains(ClientError))
    },
    test("settings are checked with a message that says what to fix") {
      assertTrue(
        Circuits.check(CircuitSettings()).isRight,
        Circuits.check(CircuitSettings(failureRatePercent = 0, consecutiveFailures = 0)).isLeft,
        Circuits.check(CircuitSettings(failureRatePercent = 0, consecutiveFailures = 0,
          enabled = false)).isRight,
        Circuits.check(CircuitSettings(openSeconds = 60, maxOpenSeconds = 30))
          .left.exists(_.contains("maxOpenSeconds")),
        Circuits.check(CircuitSettings(trialCalls = 0)).isLeft,
        Circuits.check(CircuitSettings(failOn = Nil)).isLeft)
    },
    test("which hosts a job declares: its queue's hosts and a webhook's url") {
      val job = Job("j", "q", "webhook", Map("url" -> "https://hooks.example.com/a"), None,
        JobStatus.Enqueued, 0, 0, None, None, None, None, None, 0, 0)
      val q = QueueConfig("q", hosts = List("API.Stripe.com"))
      assertTrue(
        Circuits.declared(job, q) == Set("api.stripe.com", "hooks.example.com"),
        Circuits.declared(job.copy(handler = "other"), QueueConfig("q")).isEmpty)
    },
    test("settings and forced states survive a restart of the log store, and a snapshot") {
      for
        dir  <- ZIO.attempt(Files.createTempDirectory("zs-circuits"))
        conf  = LogStoreConfig.default(dir.toString)
        _    <- ZIO.scoped(LogStore.make(conf).flatMap { store =>
                  for
                    _ <- store.saveCircuit(CircuitChange.DefaultsSaved(s))
                    _ <- store.saveCircuit(
                           CircuitChange.HostSaved("a.test", Some(s.copy(trialCalls = 3))))
                    _ <- store.saveCircuit(CircuitChange.HostSaved("b.test", Some(s)))
                    _ <- store.saveCircuit(CircuitChange.HostSaved("b.test", None))
                    _ <- store.saveCircuit(CircuitChange.Forced("c.test", Some(ForceOpen), 5))
                    _ <- store.saveCircuit(CircuitChange.Forced("d.test", Some(ForceOpen), 6))
                    _ <- store.saveCircuit(CircuitChange.Forced("d.test", None, 7))
                  yield ()
                })
        book <- ZIO.scoped(LogStore.make(conf).flatMap(_.circuits))
        state = MemoryState(Map.empty, Map.empty, Map.empty, scala.collection.immutable.Queue.empty,
                  10, circuits = book)
        empty = state.copy(circuits = CircuitBook())
        again = LogEntry.fromState(state).foldLeft(empty)(LogEntry.applyTo)
      yield assertTrue(
        book.defaults.contains(s),
        book.settingsOf("a.test").trialCalls == 3,
        book.settingsOf("b.test") == s,
        book.forced.keySet == Set("c.test"),
        book.forced("c.test") == CircuitForced(ForceOpen, 5),
        again.circuits == book)
    }
  ) @@ TestKit.aspects
