// What the Rails adapter (and other pull worker clients) rely on: any handler name in an
// external queue over POST /jobs, a project's queues read with GET and written back verbatim
// with PUT, and handing a leased job back with POST /jobs/{id}/release.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.{ApiRoutes, ProjectRoutes}
import zstrawberries.engine.*
import zstrawberries.model.*

object PullWorkerClientContractSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  def external(name: String, attempts: Int = 1): QueueConfig =
    queue(name).copy(external = true, maxAttempts = attempts, backoffMillis = 10)

  def make(queues: QueueConfig*): ZIO[Scope, Throwable, Engine] =
    engine(Setup(queues.toList, List(noop), Nil))

  def leaseOne(e: Engine, queue: String): Task[LeasedJob] =
    e.queues.lease(LeaseRequest("host-1:4242", List(queue), Some(1), Some(30L), Some(5L)))
      .mapError(err => RuntimeException(err.message))
      .flatMap(l => ZIO.fromOption(l.headOption).orElseFail(RuntimeException("nothing leased")))

  def ok[E, A](call: IO[E, A]): Task[A] = call.mapError(p => RuntimeException(p.toString))

  def json(method: Method, path: String, body: String): Request =
    Request(method = method, url = URL.decode(path).toOption.get, body = Body.fromString(body))
      .addHeader(Header.ContentType(MediaType.application.json))

  def tempDir: ZIO[Scope, Throwable, Path] =
    ZIO.acquireRelease(ZIO.attemptBlocking(Files.createTempDirectory("zs-contract")))(dir =>
      ZIO.attemptBlocking {
        val walk = Files.walk(dir)
        try walk.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        finally walk.close()
      }.ignore)

  def spec = suite("pull worker clients")(
    test("POST /jobs takes any handler name in an external queue, not in an internal one") {
      ZIO.scoped {
        for
          e       <- make(external("rails"), queue("main"))
          routes   = ApiRoutes.routes(e)
          active  <- routes.runZIO(json(Method.POST, "/jobs",
                       """{"queue":"rails","handler":"activejob","payload":{"job_class":"ChargeJob"}}"""))
          sidekiq <- routes.runZIO(json(Method.POST, "/jobs",
                       """{"queue":"rails","handler":"sidekiq","payload":{"class":"HardWorker"}}"""))
          inMain  <- routes.runZIO(json(Method.POST, "/jobs",
                       """{"queue":"main","handler":"activejob"}"""))
          why     <- inMain.body.asString
          got     <- e.queues.lease(LeaseRequest("w", List("rails"), Some(2), Some(30L), Some(5L)))
                       .mapError(err => RuntimeException(err.message))
        yield assertTrue(active.status == Status.Ok, sidekiq.status == Status.Ok,
          inMain.status == Status.BadRequest, why.contains("no handler named 'activejob'"),
          got.map(_.handler).toSet == Set("activejob", "sidekiq"))
      }
    },
    test("the queues of GET /projects/{name} are taken back verbatim by PUT /projects/{name}") {
      val full = QueueConfig("rails", capacity = Some(500), strategy = FullStrategy.Dropping,
        partitions = 2, maxAttempts = 5, backoffMillis = 2000, timeoutSeconds = 900,
        keyField = Some("account_id"),
        retry = List(RetryRule("ActiveRecord::RecordNotFound", OnError.Fail)),
        rateLimit = Some(RateLimit(100, 60)), maxPayloadKb = Some(64), memoryMb = Some(32),
        maxRuntimeSeconds = Some(3600), stuckAfterSeconds = Some(120), killAfterSeconds = 15,
        agingSeconds = 30, hosts = List("service:crm", "api.example.com"), external = true)
      ZIO.scoped {
        for
          dir     <- tempDir
          ps      <- ProjectsSpec.projects(dir)
          _       <- ps.add(NewProject("shop", None, List(full, queue("main"))))
          routes   = ProjectRoutes.manage(ps)
          got     <- routes.runZIO(Request.get("/projects/shop"))
          text    <- got.body.asString
          queues   = text.fromJson[Json.Obj].toOption.flatMap(_.get("queues")).get
          put     <- routes.runZIO(json(Method.PUT, "/projects/shop",
                       Json.Obj("queues" -> queues).toJson))
          answer  <- put.body.asString
          after   <- ps.project("shop").mapError(e => RuntimeException(e.message))
        yield assertTrue(got.status == Status.Ok, put.status == Status.Ok,
          queues.toString.contains("\"external\":true"),
          after.queues.find(_.name == "rails").contains(full), answer.nonEmpty)
      }
    },
    test("release hands a leased job back: Enqueued, the attempt not counted, leased again") {
      ZIO.scoped {
        for
          e      <- make(external("rails", attempts = 3))
          job    <- enqueue(e, request("rails", "ChargeJob"))
          first  <- leaseOne(e, "rails")
          ack    <- ok(e.leases.release(job.id, ReleaseRequest(first.leaseToken)))
          back   <- waitFor(e, job.id)(_.status == JobStatus.Enqueued)
          again  <- ok(e.leases.release(job.id, ReleaseRequest(first.leaseToken))).either
          second <- leaseOne(e, "rails")
          _      <- ok(e.leases.fail(job.id, FailRequest(second.leaseToken, Some("Boom"), Some("x"))))
          third  <- leaseOne(e, "rails")
          _      <- ok(e.leases.release(job.id, ReleaseRequest(third.leaseToken)))
          back2  <- waitFor(e, job.id)(_.status == JobStatus.Enqueued)
          fourth <- leaseOne(e, "rails")
          _      <- ok(e.leases.complete(job.id, CompleteRequest(fourth.leaseToken)))
          done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
          lines  <- e.store.timeline(job.id)
          routes  = ApiRoutes.routes(e)
          lost   <- routes.runZIO(json(Method.POST, s"/jobs/${job.id}/release",
                      s"""{"leaseToken":"${fourth.leaseToken}"}"""))
          lostBody <- lost.body.asString
          groups <- ok(e.errors.list(None, 10))
        yield assertTrue(ack.ok, back.attempts == 0, again.isLeft,
          second.attempt == 1, third.attempt == 2, back2.attempts == 1, fourth.attempt == 2,
          done.attempts == 2,
          lines.exists(_.message.contains("handed the job back")),
          lost.status == Status.Conflict, lostBody.contains("lease_lost"),
          // A release is not a failure: only the fail call is grouped.
          groups.map(_.count) == List(1L))
      }
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
