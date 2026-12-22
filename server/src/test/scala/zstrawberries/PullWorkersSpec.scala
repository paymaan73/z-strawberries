// Pull workers (docs/workers.md): external queues whose jobs workers outside the server lease
// over HTTP. A leased job runs like any other job: priorities, key order, rate limits,
// circuits, retries, timeouts, stop and the Busy page apply; heartbeats keep the lease, and
// a lease that expires fails the attempt with LeaseExpired.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.WorkerRoutes
import zstrawberries.engine.*
import zstrawberries.model.*

object PullWorkersSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  def external(name: String, attempts: Int = 1): QueueConfig =
    queue(name).copy(external = true, maxAttempts = attempts, backoffMillis = 10)

  def make(queues: QueueConfig*): ZIO[Scope, Throwable, Engine] =
    engine(Setup(queues.toList, List(noop), Nil))

  def lease(e: Engine, queues: List[String], max: Int = 1, leaseSeconds: Long = 30,
      waitSeconds: Long = 0, worker: String = "host-1:4242"): Task[List[LeasedJob]] =
    e.queues.lease(LeaseRequest(worker, queues, Some(max), Some(leaseSeconds), Some(waitSeconds)))
      .mapError(err => RuntimeException(err.message))

  def leaseOne(e: Engine, queue: String, leaseSeconds: Long = 30): Task[LeasedJob] =
    lease(e, List(queue), leaseSeconds = leaseSeconds, waitSeconds = 5)
      .flatMap(l => ZIO.fromOption(l.headOption).orElseFail(RuntimeException("nothing leased")))

  def ok[A](call: IO[Leases.Problem, A]): Task[A] =
    call.mapError(p => RuntimeException(p.toString))

  def lost[A](call: IO[Leases.Problem, A]): UIO[Boolean] =
    call.either.map {
      case Left(Leases.Problem.Lost(l)) => l.error == "lease_lost"
      case _                            => false
    }

  def complete(e: Engine, job: LeasedJob, result: Option[Json] = None): Task[WorkerAck] =
    ok(e.leases.complete(job.id, CompleteRequest(job.leaseToken, result)))

  def fail(e: Engine, job: LeasedJob, cls: String, message: String, retry: Boolean = true,
      backtrace: List[String] = Nil): Task[WorkerAck] =
    ok(e.leases.fail(job.id, FailRequest(job.leaseToken, Some(cls), Some(message), backtrace,
      Some(retry), Some("urmcore"))))

  def timeline(e: Engine, id: String): UIO[List[String]] =
    e.store.timeline(id).map(_.map(ev => s"${ev.kind}: ${ev.message}"))

  def spec = suite("pull workers")(
    test("a lease waits for a job and returns as soon as one arrives; the job is Running") {
      ZIO.scoped {
        for
          e       <- make(external("rails"))
          call    <- lease(e, List("rails"), waitSeconds = 10).timed.fork
          _       <- ZIO.sleep(300.millis)
          job     <- enqueue(e, request("rails", "SendEmailJob", "to" -> "a@b.c"))
          got     <- call.join
          (took, jobs) = got
          now     <- e.store.get(job.id).someOrFail(RuntimeException("gone"))
          busy    <- Busy.rows(e)
          workers <- e.leases.list
        yield assertTrue(
          took < 5.seconds,
          jobs.map(_.id) == List(job.id),
          jobs.head.handler == "SendEmailJob", jobs.head.payload == Map("to" -> "a@b.c"),
          jobs.head.attempt == 1, jobs.head.timeoutSeconds == 30, jobs.head.leaseToken.nonEmpty,
          now.status == JobStatus.Running,
          busy.exists(b => b.id == job.id && b.worker.contains("host-1:4242")),
          workers.map(w => (w.name, w.jobs.map(_.id))) == List(("host-1:4242", List(job.id))))
      }
    },
    test("a lease with nothing to do answers an empty list after its wait") {
      ZIO.scoped {
        for
          e      <- make(external("rails"))
          result <- lease(e, List("rails"), waitSeconds = 1).timed
          (took, jobs) = result
          polled <- e.leases.list
        yield assertTrue(jobs.isEmpty, took >= 900.millis, took < 5.seconds,
          polled.exists(w => w.name == "host-1:4242" && !w.polling))
      }
    },
    test("max, queue order, priorities and key order are kept") {
      ZIO.scoped {
        for
          e      <- make(external("a"), external("b"))
          low    <- enqueue(e, request("a", "J").copy(priority = Some(1)))
          high   <- enqueue(e, request("a", "J").copy(priority = Some(9)))
          other  <- enqueue(e, request("b", "J"))
          k1     <- enqueue(e, request("b", "J").copy(key = Some("acct-1")))
          k2     <- enqueue(e, request("b", "J").copy(key = Some("acct-1")))
          first  <- lease(e, List("a", "b"), max = 3)
          second <- lease(e, List("a", "b"), max = 10)
          held   <- leaseOne(e, "b").either
          _      <- ZIO.foreachDiscard(second.filter(_.id == k1.id))(complete(e, _))
          third  <- lease(e, List("b"), max = 10, waitSeconds = 5)
        yield assertTrue(
          first.map(_.id) == List(high.id, low.id, other.id),
          second.map(_.id) == List(k1.id), // the second job of key acct-1 waits for the first
          held.isLeft,
          third.map(_.id) == List(k2.id))
      }
    },
    test("heartbeats keep the lease and report progress; complete keeps the result") {
      ZIO.scoped {
        for
          e     <- make(external("rails"))
          job   <- enqueue(e, request("rails", "Report"))
          got   <- leaseOne(e, "rails", leaseSeconds = 1)
          beats <- ZIO.foreach(1 to 5)(i =>
                     ZIO.sleep(400.millis) *>
                       ok(e.leases.heartbeat(job.id, HeartbeatRequest(got.leaseToken, None, Some(i * 10)))))
          mid   <- e.store.get(job.id).someOrFail(RuntimeException("gone"))
          ack   <- complete(e, got, Some(Json.Obj("rows" -> Json.Num(42))))
          done  <- waitForStatus(e, job.id, JobStatus.Succeeded)
          again <- lost(e.leases.heartbeat(job.id, HeartbeatRequest(got.leaseToken)))
        yield assertTrue(
          beats.forall(b => b.ok && !b.stop), beats.last.leaseExpiresAt > got.leaseExpiresAt,
          mid.status == JobStatus.Running, mid.progress == 50, ack.ok,
          done.checkpoints.get("result").contains("""{"rows":42}"""), done.attempts == 1,
          again)
      }
    },
    test("a stopped job: heartbeat answers stop, fail is noted, complete is refused") {
      ZIO.scoped {
        for
          e       <- make(external("rails"))
          job     <- enqueue(e, request("rails", "Slow"))
          got     <- leaseOne(e, "rails")
          stopped <- e.jobs.stop(job.id).mapError(err => RuntimeException(err.message))
          beat    <- ok(e.leases.heartbeat(job.id, HeartbeatRequest(got.leaseToken)))
          done    <- lost(e.leases.complete(job.id, CompleteRequest(got.leaseToken)))
          ack     <- fail(e, got, "Interrupt", "aborted")
          after   <- e.store.get(job.id).someOrFail(RuntimeException("gone"))
          lines   <- timeline(e, job.id)
        yield assertTrue(stopped.status == JobStatus.Stopped, beat.stop, done, ack.stopped,
          after.status == JobStatus.Stopped, lines.exists(_.contains("after the job was stopped")))
      }
    },
    test("a lease that expires fails the attempt with LeaseExpired; the retry is leased again") {
      ZIO.scoped {
        for
          e      <- make(external("rails", attempts = 2))
          job    <- enqueue(e, request("rails", "Flaky"))
          first  <- leaseOne(e, "rails", leaseSeconds = 1)
          _      <- timeline(e, job.id).filterOrFail(_.exists(_.contains("LeaseExpired")))(
                      RuntimeException("no expiry yet"))
                      .retry(Schedule.spaced(50.millis) && Schedule.recurs(100))
          beat   <- lost(e.leases.heartbeat(job.id, HeartbeatRequest(first.leaseToken)))
          second <- leaseOne(e, "rails")
          _      <- complete(e, second)
          done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
          lines  <- timeline(e, job.id)
          last   <- make(external("once"))
          one    <- enqueue(last, request("once", "Flaky"))
          _      <- leaseOne(last, "once", leaseSeconds = 1)
          failed <- waitForStatus(last, one.id, JobStatus.Failed)
        yield assertTrue(beat, second.attempt == 2, second.id == job.id, done.attempts == 2,
          lines.exists(_.contains("LeaseExpired: the lease of pull worker host-1:4242 expired")),
          failed.errorCode.contains("LeaseExpired"),
          failed.error.exists(_.startsWith("LeaseExpired: ")))
      }
    },
    test("a wrong token is a lost lease for heartbeat, complete and fail") {
      ZIO.scoped {
        for
          e   <- make(external("rails"))
          job <- enqueue(e, request("rails", "J"))
          got <- leaseOne(e, "rails")
          bad  = got.copy(leaseToken = "not-the-token")
          a   <- lost(e.leases.heartbeat(job.id, HeartbeatRequest(bad.leaseToken)))
          b   <- lost(e.leases.complete(job.id, CompleteRequest(bad.leaseToken)))
          c   <- lost(e.leases.fail(job.id, FailRequest(bad.leaseToken)))
          d   <- lost(e.leases.heartbeat("no-such-job", HeartbeatRequest(got.leaseToken)))
          now <- e.store.get(job.id).someOrFail(RuntimeException("gone"))
        yield assertTrue(a, b, c, d, now.status == JobStatus.Running)
      }
    },
    test("fail: the error class is the code, retry false fails now, a retry is leased again") {
      ZIO.scoped {
        for
          e      <- make(external("rails", attempts = 3))
          job    <- enqueue(e, request("rails", "Charge"))
          first  <- leaseOne(e, "rails")
          _      <- fail(e, first, "Net::ReadTimeout", "upstream slow", backtrace = List("app/jobs/charge.rb:12:in `perform'"))
          second <- leaseOne(e, "rails")
          _      <- fail(e, second, "ArgumentError", "bad amount", retry = false)
          done   <- waitForStatus(e, job.id, JobStatus.Failed)
          lines  <- timeline(e, job.id)
          tries  <- e.store.failures(job.id)
        yield assertTrue(second.attempt == 2, done.attempts == 2,
          done.errorCode.contains("ArgumentError"), done.error.contains("ArgumentError: bad amount"),
          tries.exists(f => f.attempt == 1 && f.backtrace == List("app/jobs/charge.rb:12:in `perform'") &&
            f.service.contains("urmcore")),
          lines.exists(_.contains("failed with Net::ReadTimeout: upstream slow")),
          !lines.exists(_.contains("ArgumentError: ArgumentError")))
      }
    },
    test("an attempt that passes its timeout ends, and the worker is told to stop") {
      ZIO.scoped {
        for
          e    <- make(external("rails").copy(timeoutSeconds = 1))
          job  <- enqueue(e, request("rails", "Slow"))
          got  <- leaseOne(e, "rails")
          done <- waitForStatus(e, job.id, JobStatus.Failed)
          beat <- ok(e.leases.heartbeat(job.id, HeartbeatRequest(got.leaseToken)))
        yield assertTrue(done.errorCode.contains("timeout"), beat.stop)
      }
    },
    test("the rate limit and an open circuit hold jobs back from a lease") {
      ZIO.scoped {
        for
          e      <- make(external("rated").copy(rateLimit = Some(RateLimit(1, 60))),
                      external("calls").copy(hosts = List("api.example.com")))
          _      <- ZIO.foreach(1 to 2)(_ => enqueue(e, request("rated", "J")))
          rated  <- lease(e, List("rated"), max = 2, waitSeconds = 1)
          _      <- e.circuits.force("api.example.com", CircuitForce.Open)
                      .mapError(err => RuntimeException(err.message))
          held   <- enqueue(e, request("calls", "J"))
          none   <- lease(e, List("calls"), waitSeconds = 1)
          parked <- e.store.get(held.id).someOrFail(RuntimeException("gone"))
          _      <- e.circuits.force("api.example.com", CircuitForce.Closed)
                      .mapError(err => RuntimeException(err.message))
          back   <- lease(e, List("calls"), waitSeconds = 10)
        yield assertTrue(rated.size == 1, none.isEmpty, parked.status == JobStatus.Enqueued,
          back.map(_.id) == List(held.id))
      }
    },
    test("handlers: any name in an external queue, only known ones in an internal queue") {
      ZIO.scoped {
        for
          e        <- make(external("rails"), queue("main"))
          inRails  <- e.jobs.enqueue(request("rails", "Billing::ChargeJob")).either
          inMain   <- e.jobs.enqueue(request("main", "Billing::ChargeJob")).either
          internal <- e.queues.lease(LeaseRequest("w", List("main"))).either
          unknown  <- e.queues.lease(LeaseRequest("w", List("nope"))).either
          noName   <- e.queues.lease(LeaseRequest(" ", List("rails"))).either
          race     <- e.races.start(RaceRequest(request("rails", "A"), request("main", "noop"))).either
        yield assertTrue(inRails.isRight, inMain.left.exists(_.isInstanceOf[ApiError.BadRequest]),
          internal.left.exists(_.isInstanceOf[ApiError.BadRequest]),
          unknown.left.exists(_.isInstanceOf[ApiError.NotFound]),
          noName.left.exists(_.isInstanceOf[ApiError.BadRequest]),
          race.left.exists(_.message.contains("external")))
      }
    },
    test("a queue switched live between internal and external") {
      ZIO.scoped {
        for
          e       <- make(external("q"))
          waiting <- enqueue(e, request("q", "noop"))
          _       <- ZIO.sleep(300.millis)
          before  <- e.store.get(waiting.id).someOrFail(RuntimeException("gone"))
          _       <- e.queues.reconfigure(List(queue("q")))
          ran     <- waitForStatus(e, waiting.id, JobStatus.Succeeded)
          _       <- e.queues.reconfigure(List(external("q")))
          next    <- enqueue(e, request("q", "noop"))
          leased  <- leaseOne(e, "q")
          _       <- complete(e, leased)
          done    <- waitForStatus(e, next.id, JobStatus.Succeeded)
        yield assertTrue(before.status == JobStatus.Enqueued, ran.attempts == 1,
          leased.id == next.id, done.attempts == 1)
      }
    },
    test("over HTTP: lease, a 409 lease_lost with its error field, complete with any JSON") {
      ZIO.scoped {
        for
          e      <- make(external("rails"))
          routes  = WorkerRoutes.routes(e)
          job    <- enqueue(e, request("rails", "J"))
          body    = """{"worker":"w1","queues":["rails"],"max":5,"leaseSeconds":60,"waitSeconds":2}"""
          res    <- routes.runZIO(Request.post("/workers/lease", Body.fromString(body)))
          text   <- res.body.asString
          got    <- ZIO.fromEither(text.fromJson[LeaseResponse]).mapError(RuntimeException(_))
          token   = got.jobs.head.leaseToken
          lostRes <- routes.runZIO(Request.post(s"/jobs/${job.id}/heartbeat",
                       Body.fromString("""{"leaseToken":"x"}""")))
          lostTxt <- lostRes.body.asString
          bad    <- routes.runZIO(Request.post(s"/jobs/${job.id}/complete", Body.fromString("{")))
          okRes  <- routes.runZIO(Request.post(s"/jobs/${job.id}/complete",
                      Body.fromString(s"""{"leaseToken":"$token","result":{"sent":[1,2]}}""")))
          list   <- routes.runZIO(Request.get("/workers")).flatMap(_.body.asString)
          done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
        yield assertTrue(res.status == Status.Ok, got.jobs.map(_.id) == List(job.id),
          lostRes.status == Status.Conflict, lostTxt.contains("\"error\":\"lease_lost\""),
          bad.status == Status.BadRequest, okRes.status == Status.Ok,
          list.contains("\"name\":\"w1\""),
          done.checkpoints.get("result").contains("""{"sent":[1,2]}"""))
      }
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
