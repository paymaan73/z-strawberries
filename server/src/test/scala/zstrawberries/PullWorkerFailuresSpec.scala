// A pull worker's fail call takes the same failure path as a webhook's failure answer
// (AppFailure, AppError): it is grouped, keeps its backtrace with the attempt, honours
// retry: false and counts for the circuit of the service it names. An expired lease is
// grouped too.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object PullWorkerFailuresSpec extends ZIOSpecDefault:
  def external(name: String, attempts: Int = 1): QueueConfig =
    queue(name).copy(external = true, maxAttempts = attempts, backoffMillis = 10)

  def make(queues: QueueConfig*): ZIO[Scope, Throwable, Engine] =
    engine(Setup(queues.toList, Nil, Nil))

  def leaseOne(e: Engine, queue: String, leaseSeconds: Long = 30): Task[LeasedJob] =
    e.queues.lease(LeaseRequest("host-1:4242", List(queue), Some(1), Some(leaseSeconds), Some(5L)))
      .mapError(err => RuntimeException(err.message))
      .flatMap(l => ZIO.fromOption(l.headOption).orElseFail(RuntimeException("nothing leased")))

  def ok[E, A](call: IO[E, A]): Task[A] = call.mapError(p => RuntimeException(p.toString))

  def fail(e: Engine, job: LeasedJob, cls: String, message: String, retry: Boolean = true,
      backtrace: List[String] = Nil, service: Option[String] = None): Task[WorkerAck] =
    ok(e.leases.fail(job.id, FailRequest(job.leaseToken, Some(cls), Some(message), backtrace,
      Some(retry), service)))

  def spec = suite("pull worker failures")(
    test("a fail call creates an error group by job class, keeps the backtrace on the job") {
      ZIO.scoped {
        for
          e      <- make(external("rails", attempts = 2))
          job    <- enqueue(e, request("rails", "activejob", "job_class" -> "ChargeJob"))
          first  <- leaseOne(e, "rails")
          _      <- fail(e, first, "ActiveRecord::RecordNotFound", "no user 41",
                      backtrace = List("app/jobs/charge_job.rb:12:in `perform'", "app/models/user.rb:7"))
          second <- leaseOne(e, "rails")
          _      <- fail(e, second, "ActiveRecord::RecordNotFound", "no user 42")
          done   <- waitForStatus(e, job.id, JobStatus.Failed)
          other  <- enqueue(e, request("rails", "activejob"))
          third  <- leaseOne(e, "rails")
          _      <- fail(e, third, "", "", retry = false)
          _      <- waitForStatus(e, other.id, JobStatus.Failed)
          groups <- ok(e.errors.list(None, 10))
          group   = groups.find(_.jobKind == "ChargeJob")
          detail <- ok(e.jobs.details(job.id))
        yield assertTrue(
          done.errorCode.contains("ActiveRecord::RecordNotFound"),
          done.error.contains("ActiveRecord::RecordNotFound: no user 42"),
          groups.size == 2,
          group.exists(g => g.errorClass == "ActiveRecord::RecordNotFound" && g.count == 2 &&
            g.jobs == 1 && g.normalized == "no user <n>"),
          // Without job_class the handler is the job kind; without a class, RuntimeError.
          groups.exists(g => g.jobKind == "activejob" && g.errorClass == "RuntimeError"),
          detail.failures.map(_.attempt).sorted == List(1, 2),
          detail.failures.find(_.attempt == 1).exists(_.backtrace ==
            List("app/jobs/charge_job.rb:12:in `perform'", "app/models/user.rb:7")))
      }
    },
    test("retry: false fails the job at once and is kept as permanent") {
      ZIO.scoped {
        for
          e     <- make(external("rails", attempts = 5))
          job   <- enqueue(e, request("rails", "ChargeJob"))
          got   <- leaseOne(e, "rails")
          _     <- fail(e, got, "ArgumentError", "bad amount", retry = false)
          done  <- waitForStatus(e, job.id, JobStatus.Failed)
          tries <- e.store.failures(job.id)
          lines <- e.store.timeline(job.id)
          more  <- e.queues.lease(LeaseRequest("host-1:4242", List("rails"), Some(1), Some(30L),
                     Some(0L))).mapError(err => RuntimeException(err.message))
        yield assertTrue(done.attempts == 1, done.errorCode.contains("ArgumentError"),
          tries.map(_.retry) == List(false), more.isEmpty,
          lines.exists(_.message.contains("retry: false")),
          !lines.exists(_.kind == EventKind.Retrying))
      }
    },
    test("failures that name a service open its circuit, which holds the service's jobs") {
      val settings = CircuitSettings(failureRatePercent = 0, consecutiveFailures = 2,
        openSeconds = 30, maxOpenSeconds = 30)
      ZIO.scoped {
        for
          e      <- make(external("rails"))
          _      <- ok(e.circuits.saveDefaults(settings))
          a      <- enqueue(e, request("rails", "SyncJob"))
          la     <- leaseOne(e, "rails")
          _      <- fail(e, la, "Faraday::TimeoutError", "crm timed out", service = Some("CRM"))
          _      <- waitForStatus(e, a.id, JobStatus.Failed)
          b      <- enqueue(e, request("rails", "SyncJob"))
          lb     <- leaseOne(e, "rails")
          _      <- fail(e, lb, "Faraday::TimeoutError", "crm timed out", service = Some("crm"))
          _      <- waitForStatus(e, b.id, JobStatus.Failed)
          crm    <- ok(e.circuits.view("service:crm"))
          kept   <- e.store.failures(b.id)
          held   <- enqueue(e, request("rails", "SyncJob", "service" -> "crm"))
          got    <- e.queues.lease(LeaseRequest("host-1:4242", List("rails"), Some(1), Some(30L),
                      Some(1L))).mapError(err => RuntimeException(err.message))
          still  <- e.store.get(held.id).someOrFail(RuntimeException("gone"))
          free   <- enqueue(e, request("rails", "SyncJob"))
          lf     <- leaseOne(e, "rails")
        yield assertTrue(crm.state == CircuitState.Open, crm.consecutiveFailures == 2,
          kept.map(_.service) == List(Some("crm")),
          got.isEmpty, still.status == JobStatus.Enqueued, still.attempts == 0,
          lf.id == free.id)
      }
    },
    test("retry: false with a service does not count against its circuit") {
      val settings = CircuitSettings(failureRatePercent = 0, consecutiveFailures = 1,
        openSeconds = 30, maxOpenSeconds = 30)
      ZIO.scoped {
        for
          e   <- make(external("rails"))
          _   <- ok(e.circuits.saveDefaults(settings))
          a   <- enqueue(e, request("rails", "SyncJob"))
          la  <- leaseOne(e, "rails")
          _   <- fail(e, la, "ArgumentError", "bad input", retry = false, service = Some("crm"))
          _   <- waitForStatus(e, a.id, JobStatus.Failed)
          crm <- ok(e.circuits.view("service:crm"))
        yield assertTrue(crm.state == CircuitState.Closed, crm.consecutiveFailures == 0)
      }
    },
    test("an expired lease is grouped under LeaseExpired") {
      ZIO.scoped {
        for
          e      <- make(external("rails"))
          job    <- enqueue(e, request("rails", "SlowJob"))
          _      <- leaseOne(e, "rails", leaseSeconds = 1)
          done   <- waitForStatus(e, job.id, JobStatus.Failed)
          groups <- ok(e.errors.list(None, 10))
          tries  <- e.store.failures(job.id)
        yield assertTrue(done.errorCode.contains(Leases.expiredClass),
          groups.size == 1, groups.head.errorClass == "LeaseExpired",
          groups.head.jobKind == "SlowJob",
          groups.head.message.startsWith("the lease of pull worker host-1:4242 expired"),
          tries.map(_.errorClass) == List("LeaseExpired"))
      }
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
