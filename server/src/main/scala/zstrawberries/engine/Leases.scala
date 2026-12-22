// Leases of pull workers (docs/workers.md): the jobs of an external queue are run by programs
// outside the server, which lease them over HTTP.
//
// A leased job is a running job like any other: QueueManager.lease takes it from its queue
// (priority, key order, rate limit, circuits and pause as for a worker of the server) and
// starts the Runner with the handler made here, so attempts, timeouts, retry rules, the
// runtime limit, stop, interrupt and kill, the Busy page and the metrics all apply. The
// handler's attempt hands the job to the lease call that claimed it and waits for the
// worker's report: complete, fail, or nothing until the lease expires (LeaseExpired).
// A retry after a failed attempt waits for the next lease call of the queue.
//
// Leases live in the engine's memory only: on the project's leader in a cluster. A restart or
// a new leader runs the jobs that were leased again (Recovery: they were Running), and a
// worker that still holds one gets 409 lease_lost at its next call.
package zstrawberries.engine

import zio.*
import zio.json.*
import zio.json.ast.Json
import zio.stm.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

/** A lease call's claim on one job, waiting for the job's attempt to start: the attempt fills
  * `deliver` with what the worker gets, or it is None when the job did not start after all
  * (it was held by a circuit, or deleted meanwhile). */
final case class LeaseGrant(worker: String, leaseMillis: Long, timeoutSeconds: Long,
    maxAttempts: Int, deliver: Promise[Nothing, Option[LeasedJob]])

final class Leases(
    store: JobStore,
    recorder: Recorder,
    running: RunningJobs,
    handlers: Handlers,
    labels: JobMetrics.Labels,
    pending: Ref[Map[String, LeaseGrant]],          // job id -> the claim its attempt fills
    active: Ref[Map[String, Leases.Lease]],         // job id -> the lease held now
    ended: Ref[Map[String, Leases.Ended]],          // token -> a lease ended by a stop
    retries: TRef[Map[String, Vector[Leases.Waiter]]], // queue -> jobs whose retry waits
    workers: Ref[Map[String, Leases.Seen]]          // worker name -> when it was seen
):
  import Leases.*

  // ---- what QueueManager uses ----

  /** The handler of a job of an external queue. `external` says whether its queue is still
    * external: an attempt that no lease call claimed because the queue was switched to
    * internal meanwhile runs the server's handler of that name, if there is one. */
  def handler(job: Job, external: UIO[Boolean]): JobHandler =
    JobHandler(job.handler, ctx =>
      pending.modify(m => (m.get(job.id), m - job.id)).flatMap {
        case Some(grant) => leased(ctx, grant)
        case None =>
          external.flatMap { ext =>
            handlers.get(job.handler) match
              case Some(own) if !ext =>
                recorder.event(job.id, EventKind.Log, s"queue ${job.queue} is no longer " +
                  "external: this attempt runs in the server") *> own.run(ctx)
              case _ =>
                ZIO.fail(IllegalStateException(
                  s"no pull worker leased this attempt, and queue ${job.queue} has no " +
                    s"handler '${job.handler}' in the server"))
          }
      })

  /** A lease call claims the job's next attempt. */
  def claim(jobId: String, worker: String, leaseMillis: Long, timeoutSeconds: Long,
      maxAttempts: Int): UIO[LeaseGrant] =
    Promise.make[Nothing, Option[LeasedJob]].flatMap { p =>
      val grant = LeaseGrant(worker, leaseMillis, timeoutSeconds, maxAttempts, p)
      pending.update(_.updated(jobId, grant)).as(grant)
    }

  /** The job's run ended (or never started): a claim still open gets nothing. */
  def unclaim(jobId: String): UIO[Unit] =
    pending.modify(m => (m.get(jobId), m - jobId))
      .flatMap(ZIO.foreachDiscard(_)(_.deliver.succeed(None)))

  /** Before a retry of a leased job: waits until a lease call of its queue claims it (or the
    * queue is no longer external: the attempt then runs in the server, see `handler`). */
  def awaitRetry(job: Job, external: UIO[Boolean]): UIO[Unit] =
    for
      ready <- Promise.make[Nothing, Unit]
      w      = Waiter(job.id, ready)
      _     <- retries.update(m => m.updated(job.queue, m.getOrElse(job.queue, Vector.empty) :+ w))
                 .commit
      gone   = external.flatMap(ext => if ext then ZIO.sleep(500.millis) else ZIO.unit)
                 .repeatUntilZIO(_ => external.map(!_))
      _     <- ready.await.race(gone).ensuring(dropWaiter(job.queue, job.id))
    yield ()

  private def dropWaiter(queue: String, jobId: String): UIO[Unit] =
    retries.update(m => m.get(queue).fold(m)(ws =>
      val left = ws.filterNot(_.jobId == jobId)
      if left.isEmpty then m - queue else m.updated(queue, left))).commit

  /** A job of the queue whose retry waits for a lease, taken out of the waiting list. */
  def takeRetry(queue: String): UIO[Option[Waiter]] =
    retries.modify(m => m.get(queue).flatMap(_.headOption) match
      case None => (None, m)
      case Some(w) =>
        val left = m(queue).tail
        (Some(w), if left.isEmpty then m - queue else m.updated(queue, left))).commit

  /** True when a retry of the queue waits for a lease (STM: a lease call waits on it). */
  def retryWaits(queue: String): USTM[Boolean] = retries.get.map(_.get(queue).exists(_.nonEmpty))

  /** A lease call of `worker` for these queues runs `call`; the worker counts as polling. */
  def polling[A](worker: String, queues: List[String])(call: UIO[A]): UIO[A] =
    Time.now.flatMap(now => workers.update(m =>
      val seen = m.get(worker).fold(Seen(worker, queues, now, now, 0))(s =>
        s.copy(queues = queues, lastSeen = now))
      m.updated(worker, seen.copy(polling = seen.polling + 1)))) *>
      call.ensuring(Time.now.flatMap(now => workers.update(m =>
        m.get(worker).fold(m)(s =>
          m.updated(worker, s.copy(lastSeen = now, polling = (s.polling - 1).max(0)))))))

  // ---- what the worker routes use ----

  /** Extends the lease, records progress, and says whether the worker should stop. */
  def heartbeat(jobId: String, req: HeartbeatRequest): IO[Problem, HeartbeatResponse] =
    for
      _    <- ZIO.foreachDiscard(req.leaseSeconds)(s => ZIO.fromEither(checkLease(s)))
      _    <- ZIO.foreachDiscard(req.progress)(p =>
                ZIO.when(p < 0 || p > 100)(ZIO.fail(Problem.bad("progress is 0 to 100"))))
      now  <- Time.now
      held <- active.modify { m =>
                m.get(jobId).filter(_.token == req.leaseToken) match
                  case None => (None, m)
                  case Some(l) =>
                    val millis = req.leaseSeconds.fold(l.leaseMillis)(_ * 1000)
                    val next   = l.copy(expiresAt = now + millis, leaseMillis = millis)
                    (Some(next), m.updated(jobId, next))
              }
      out  <- held match
                case Some(l) =>
                  seen(l.worker) *> recorder.heartbeat(jobId) *>
                    ZIO.foreachDiscard(req.progress)(progress(jobId, _))
                      .as(HeartbeatResponse(ok = true, stop = false, l.expiresAt))
                case None =>
                  stoppedLease(jobId, req.leaseToken).flatMap {
                    case Some(e) => ZIO.succeed(HeartbeatResponse(ok = true, stop = true, e.until))
                    case None    => ZIO.fail(lost(jobId))
                  }
    yield out

  /** The worker finished the job: the attempt succeeds. Answers once the job is Succeeded. */
  def complete(jobId: String, req: CompleteRequest): IO[Problem, WorkerAck] =
    take(jobId, req.leaseToken).flatMap {
      case Some(l) =>
        for
          // The run's end is awaited before the attempt is told, so it can not be missed.
          run  <- running.get(jobId)
          _    <- l.outcome.succeed(Outcome.Completed(req.result))
          _    <- ZIO.foreachDiscard(run)(_.finished.await.timeout(10.seconds))
        yield WorkerAck(ok = true)
      case None =>
        stoppedLease(jobId, req.leaseToken).flatMap {
          case Some(_) => ZIO.fail(Problem.Lost(LeaseLost(
                            s"job $jobId was stopped while the worker ran it; its result is not used")))
          case None    => ZIO.fail(lost(jobId))
        }
    }

  /** The worker reports a failed attempt: it fails with the same AppError as a webhook's
    * failure answer (AppFailure), so it is grouped, kept with its backtrace, honours
    * `retry: false` and counts for the circuit of the service it names; the job's retry
    * rules decide what follows. */
  def fail(jobId: String, req: FailRequest): IO[Problem, WorkerAck] =
    val failure = Leases.failureOf(req)
    take(jobId, req.leaseToken).flatMap {
      case Some(l) => l.outcome.succeed(Outcome.Failed(failure)).as(WorkerAck(ok = true))
      case None =>
        stoppedLease(jobId, req.leaseToken).flatMap {
          case Some(e) =>
            recorder.note(jobId, EventKind.Log, s"pull worker ${e.worker} reported " +
              s"${failure.text(Leases.defaultClass).take(300)} after the job was stopped").as(WorkerAck(ok = true, stopped = true))
          case None => ZIO.fail(lost(jobId))
        }
    }

  /** The worker hands the job back without finishing it (it shuts down): the attempt does not
    * count and the job goes back to its queue for the next lease call. */
  def release(jobId: String, req: ReleaseRequest): IO[Problem, WorkerAck] =
    take(jobId, req.leaseToken).flatMap {
      case Some(l) => l.outcome.succeed(Outcome.Released(l.worker)).as(WorkerAck(ok = true))
      case None =>
        stoppedLease(jobId, req.leaseToken).flatMap {
          case Some(_) => ZIO.succeed(WorkerAck(ok = true, stopped = true))
          case None    => ZIO.fail(lost(jobId))
        }
    }

  // ---- what the API and the pages show ----

  /** The pull workers seen lately, with the jobs each holds, by name. */
  def list: UIO[List[ExternalWorker]] =
    for
      now  <- Time.now
      held <- active.get
      all  <- workers.updateAndGet(_.filter((name, s) =>
                s.polling > 0 || now - s.lastSeen < ExternalWorker.listedFor ||
                  held.valuesIterator.exists(_.worker == name)))
    yield all.values.toList.sortBy(_.name).map { s =>
      val jobs = held.values.filter(_.worker == s.name).toList.sortBy(_.leasedAt).map(l =>
        HeldJob(l.jobId, l.queue, l.handler, l.attempt, l.leasedAt, l.expiresAt))
      ExternalWorker(s.name, s.queues, s.firstSeen, s.lastSeen, s.polling > 0, jobs)
    }

  /** The worker that holds the job's lease now, if any. */
  def workerOf(jobId: String): UIO[Option[String]] = active.get.map(_.get(jobId).map(_.worker))

  /** The number of connected pull workers, as a gauge (sampled with the queues). */
  def gauges: UIO[Unit] =
    for
      now <- Time.now
      all <- workers.get
      n    = all.valuesIterator.count(s => s.polling > 0 || now - s.lastSeen < ExternalWorker.connectedFor)
      _   <- JobMetrics.pullWorkers(labels, n)
    yield ()

  def zeroGauges: UIO[Unit] = JobMetrics.pullWorkers(labels, 0)

  // ---- one leased attempt ----

  private def leased(ctx: JobContext, grant: LeaseGrant): Task[Unit] =
    val job = ctx.job
    for
      n       <- ctx.attempt
      now     <- Time.now
      token   <- Random.nextUUID.map(_.toString)
      outcome <- Promise.make[Nothing, Outcome]
      lease    = Lease(job.id, job.queue, job.handler, grant.worker, token, n, now,
                   now + grant.leaseMillis, grant.leaseMillis, outcome)
      _       <- active.update(_.updated(job.id, lease))
      _       <- JobMetrics.leased(labels, job.queue, on = true)
      _       <- seen(grant.worker)
      _       <- recorder.event(job.id, EventKind.Log, s"leased by pull worker ${grant.worker} " +
                   s"for ${grant.leaseMillis / 1000} s (attempt $n)")
      latest  <- store.get(job.id).map(_.getOrElse(job))
      _       <- grant.deliver.succeed(Some(LeasedJob(job.id, job.queue, job.handler,
                   latest.payload, n, grant.maxAttempts.max(n), token, lease.expiresAt,
                   grant.timeoutSeconds)))
      result  <- outcome.await.race(expiry(job.id, token))
                   .onInterrupt(stop(job.id, token))
                   .ensuring(take(job.id, token).unit *>
                     JobMetrics.leased(labels, job.queue, on = false))
      _       <- result match
                   case Outcome.Completed(value) =>
                     ctx.ranOutside(None) *>
                       ZIO.foreachDiscard(value)(v => ctx.checkpoint("result", v.toJson))
                   case Outcome.Failed(failure) =>
                     val error = AppError(failure)
                     ctx.ranOutside(Some(error)) *> ZIO.fail(error)
                   case Outcome.Released(worker) => ZIO.fail(LeaseReleased(worker))
                   case Outcome.Expired(worker, seconds) =>
                     // Grouped like any failure, under the class LeaseExpired.
                     JobMetrics.leaseExpired(labels, job.queue) *>
                       ZIO.fail(JobError(expiredClass,
                         s"$expiredClass: the lease of pull worker $worker expired: no " +
                           s"heartbeat, complete or fail within $seconds s"))
    yield ()

  // The lease ends when its time is up without a heartbeat; a heartbeat moves the time on.
  private def expiry(jobId: String, token: String): UIO[Outcome] =
    active.get.map(_.get(jobId).filter(_.token == token)).flatMap {
      case None => ZIO.never // completed or failed meanwhile: the outcome comes from there
      case Some(l) =>
        Time.now.flatMap { now =>
          if now < l.expiresAt then
            ZIO.sleep(Duration.fromMillis((l.expiresAt - now).min(1000L))) *> expiry(jobId, token)
          else
            take(jobId, token).flatMap {
              case Some(_) => ZIO.succeed(Outcome.Expired(l.worker, l.leaseMillis / 1000))
              case None    => ZIO.never
            }
        }
    }

  // A stop, interrupt, timeout, runtime limit or kill ended the attempt: the worker's next
  // heartbeat answers stop, and its report is noted but changes nothing.
  private def stop(jobId: String, token: String): UIO[Unit] =
    for
      now  <- Time.now
      gone <- take(jobId, token)
      _    <- ZIO.foreachDiscard(gone)(l => ended.update(m =>
                m.filter((_, e) => e.until > now)
                  .updated(token, Ended(jobId, l.worker, now + l.leaseMillis.max(60000L)))))
    yield ()

  // Takes the lease out if it is still this token's: exactly one of complete, fail, release,
  // expiry and stop gets it.
  private def take(jobId: String, token: String): UIO[Option[Lease]] =
    active.modify(m => m.get(jobId).filter(_.token == token) match
      case Some(l) => (Some(l), m - jobId)
      case None    => (None, m))

  private def stoppedLease(jobId: String, token: String): UIO[Option[Ended]] =
    Time.now.flatMap(now =>
      ended.get.map(_.get(token).filter(e => e.jobId == jobId && e.until > now)))

  private def seen(worker: String): UIO[Unit] =
    Time.now.flatMap(now => workers.update(m =>
      m.updated(worker, m.get(worker).fold(Seen(worker, Nil, now, now, 0))(_.copy(lastSeen = now)))))

  private def progress(jobId: String, percent: Int): UIO[Unit] =
    store.get(jobId).flatMap(ZIO.foreachDiscard(_)(j =>
      ZIO.when(j.progress != percent)(
        store.update(j.copy(progress = percent)) *>
          recorder.event(jobId, EventKind.Progress, s"$percent%"))))

  private def lost(jobId: String): Problem =
    Problem.Lost(LeaseLost(s"the lease of job $jobId expired or is held by another worker " +
      "(or the job's project has a new leader): stop working on it"))

object Leases:
  /** The error class of an attempt whose lease expired. */
  val expiredClass = "LeaseExpired"

  /** The error class of a fail call that names none. */
  val defaultClass = "RuntimeError"

  /** What a fail call says, as the AppFailure a webhook's failure answer makes. */
  def failureOf(req: FailRequest): AppFailure =
    AppFailure.of(req.error_class.filter(_.trim.nonEmpty).orElse(Some(defaultClass)),
      req.error, req.backtrace, req.service, req.retry.getOrElse(true))

  /** Limits of a lease call: the longest wait, and lease lengths and job counts. */
  val maxWaitSeconds  = 30L
  val maxLeaseSeconds = 3600L
  val maxJobs         = 100

  final case class Lease(
      jobId: String,
      queue: String,
      handler: String,
      worker: String,
      token: String,
      attempt: Int,
      leasedAt: Long,
      expiresAt: Long,
      leaseMillis: Long,
      outcome: Promise[Nothing, Outcome]
  )

  final case class Ended(jobId: String, worker: String, until: Long)
  final case class Waiter(jobId: String, ready: Promise[Nothing, Unit])
  final case class Seen(name: String, queues: List[String], firstSeen: Long, lastSeen: Long,
      polling: Int)

  enum Outcome:
    case Completed(result: Option[Json])
    case Failed(failure: AppFailure)
    case Released(worker: String)
    case Expired(worker: String, seconds: Long)

  /** Why a worker call is refused: a bad request (400, 404) or a lost lease (409). */
  enum Problem:
    case Api(error: ApiError)
    case Lost(lost: LeaseLost)

  object Problem:
    def bad(message: String): Problem = Api(ApiError.BadRequest(message))

  def checkLease(seconds: Long): Either[Problem, Unit] =
    Either.cond(seconds >= 1 && seconds <= maxLeaseSeconds, (),
      Problem.bad(s"leaseSeconds is 1 to $maxLeaseSeconds"))

  def make(store: JobStore, recorder: Recorder, running: RunningJobs, handlers: Handlers,
      labels: JobMetrics.Labels): UIO[Leases] =
    for
      pending <- Ref.make(Map.empty[String, LeaseGrant])
      active  <- Ref.make(Map.empty[String, Lease])
      ended   <- Ref.make(Map.empty[String, Ended])
      retries <- TRef.make(Map.empty[String, Vector[Waiter]]).commit
      workers <- Ref.make(Map.empty[String, Seen])
    yield Leases(store, recorder, running, handlers, labels, pending, active, ended, retries,
      workers)
