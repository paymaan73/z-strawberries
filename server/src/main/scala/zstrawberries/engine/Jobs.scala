// The main job operations behind the API: enqueue, read, delete, stop, interrupt.
package zstrawberries.engine

import zio.*
import zstrawberries.model.Words.count
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.cluster.Protocol
import zstrawberries.store.JobStore
import zstrawberries.telemetry.Telemetry

final class Jobs(
    store: JobStore,
    queues: QueueManager,
    scheduler: JobScheduler,
    running: RunningJobs,
    recorder: Recorder,
    handlers: Handlers,
    completions: Completions,
    once: Semaphore, // enqueues with an idempotency key, one at a time
    clusterVersion: () => Int,
    uniques: UniqueKeys,
    telemetry: Telemetry = Telemetry.off,
    project: String = "default",
    schemas: zstrawberries.schemas.PayloadSchemas
):
  /** Checks the request and builds the job (not stored yet). The payload is checked against
    * its handler's schema last (docs/schemas.md); `record`: learn from it and count it. */
  def build(req: EnqueueRequest, record: Boolean = true): IO[ApiError, Job] =
    for
      _   <- ZIO.when(queues.config(req.queue).isEmpty)(
               ZIO.fail(NotFound(s"no queue named '${req.queue}'"))
             )
      _   <- ZIO.when(!known(req.queue, req.handler))(
               ZIO.fail(BadRequest(s"no handler named '${req.handler}'"))
             )
      _   <- ZIO.fromEither(RetryPolicy.check(req.retry, req.queue, queues.config(_).isDefined,
               handlers.get(_).isDefined, queues.config(_).exists(_.external)))
               .mapError(BadRequest(_))
      _   <- ZIO.fromEither(fits(req.queue, req.payload)).mapError(BadRequest(_))
      _   <- ZIO.fromEither(limits(req)).mapError(BadRequest(_))
      job <- JobFactory.fromRequest(withKey(req)).mapError(BadRequest(_))
      _   <- ZIO.when(job.unique.isDefined && clusterVersion() < Protocol.uniqueAndStuck)(
               ZIO.fail(Conflict("the cluster is being upgraded: unique jobs work once every " +
                 "node runs a version that knows them (cluster version " +
                 s"${Protocol.uniqueAndStuck}, now ${clusterVersion()})")))
      _   <- schemas.admit(req.handler, req.payload, record)
    yield job

  // A job of an external queue names the worker's job class: any name is a handler there
  // (docs/workers.md). Elsewhere the server must know it.
  private def known(queue: String, handler: String): Boolean =
    handlers.get(handler).isDefined || queues.config(queue).exists(_.external) &&
      handler.trim.nonEmpty && handler.length <= 200

  /** A job of a flow or a race: like `build`, but without a unique key (those are only
    * checked by a plain enqueue). */
  def buildPart(req: EnqueueRequest): IO[ApiError, Job] =
    if req.uniqueKey.exists(_.trim.nonEmpty) || req.unique.isDefined then
      ZIO.fail(BadRequest("a job of a flow or a race can not have a unique key; enqueue it alone"))
    else build(req)

  private def limits(req: EnqueueRequest): Either[String, Unit] =
    for
      _ <- req.priority.fold(Right(0))(Priority.check)
      _ <- Either.cond(req.maxRuntimeSeconds.forall(_ >= 1), (),
             "maxRuntimeSeconds must be at least 1")
      _ <- Either.cond(req.stuckAfterSeconds.forall(_ >= 1), (),
             "stuckAfterSeconds must be at least 1")
    yield ()

  /** A payload bigger than the queue's payload limit, or than its whole memory, is refused. */
  private def fits(queue: String, payload: Map[String, String]): Either[String, Unit] =
    val size = PayloadSize.of(payload)
    queues.config(queue) match
      case Some(c) if c.maxPayloadKb.exists(kb => size > kb * 1024L) =>
        Left(s"the payload is ${PayloadSize.describe(size)}; queue $queue takes at most ${c.maxPayloadKb.get} KB")
      case Some(c) if c.memoryMb.exists(mb => size > mb * 1024L * 1024L) =>
        Left(s"the payload is ${PayloadSize.describe(size)}; queue $queue has ${c.memoryMb.get} MB of memory in all")
      case _ => Right(())

  // A queue may take the partition key from a payload field (emails: app_id).
  private def withKey(req: EnqueueRequest): EnqueueRequest =
    val field = queues.config(req.queue).flatMap(_.keyField)
    if req.key.isDefined then req
    else req.copy(key = field.flatMap(req.payload.get))

  /** Enqueues (or schedules) a job. With an idempotency key that a job already has, that
    * job is returned and nothing new is enqueued. */
  def enqueue(req: EnqueueRequest): IO[ApiError, Job] = enqueueAs(req, identity).map(_._1)

  // `shape` changes the built job before it is stored (puts it in a batch, for example).
  // Also says whether the job is new (false: its idempotency key had a job already); a bulk
  // enqueue counts those, and the creation time can not tell within one millisecond.
  private def enqueueAs(req: EnqueueRequest, shape: Job => Job): IO[ApiError, (Job, Boolean)] =
    val policy = req.unique.fold(OnConflict.Reject)(_.onConflict)
    def fresh  = build(req).map(shape).flatMap(job => traced(req, job)(admit(_, policy)))
    req.idempotencyKey.map(_.trim).filter(_.nonEmpty) match
      case None => fresh
      case Some(key) =>
        once.withPermit(store.byIdempotencyKey(key).flatMap {
          case Some(existing) => ZIO.succeed(existing -> false)
          case None           => fresh
        })

  // A unique job is stored only when no other job holds its key. The check and the store
  // happen under the key's lock, against this engine's state: the project's leader in a
  // cluster, with every committed job of the project in it.
  private def admit(job: Job, policy: OnConflict): IO[ApiError, (Job, Boolean)] =
    job.unique match
      case None => submit(job).map(_ -> true)
      case Some(u) =>
        uniques.locked(u.key)(holder(u.key, job.id).flatMap {
          case None => submit(job).map(_ -> true)
          case Some(other) =>
            policy match
              case OnConflict.ReturnExisting => ZIO.succeed(other -> false)
              case OnConflict.Reject         => ZIO.fail(Jobs.taken(u.key, other))
        })

  /** The job (other than `except`) that holds this unique key now, if any. */
  def holder(key: String, except: String): UIO[Option[Job]] = uniques.holder(key, Set(except))

  /** Enqueues one job per payload, for example the rows of a CSV file. Everything is
    * checked before the first job is enqueued, so a bad request enqueues nothing. The jobs
    * can start now, at a time, or be spread evenly over a period. */
  def enqueueMany(req: BulkEnqueue): IO[ApiError, BulkResult] =
    val n = req.payloads.size
    for
      _     <- ZIO.when(n == 0)(ZIO.fail(BadRequest("there are no payloads")))
      _     <- ZIO.when(n > Jobs.maxBulk)(ZIO.fail(BadRequest(s"at most ${Jobs.maxBulk} jobs at a time")))
      _     <- ZIO.when(req.idempotencyKeys.nonEmpty && req.idempotencyKeys.size != n)(ZIO.fail(
                 BadRequest(s"idempotencyKeys has ${req.idempotencyKeys.size} keys for $n payloads")))
      _     <- ZIO.when(req.idempotencyKeys.exists(_.trim.isEmpty))(
                 ZIO.fail(BadRequest("idempotencyKeys can not hold an empty key")))
      _     <- ZIO.when(req.runAt.isDefined && req.delaySeconds.isDefined)(
                 ZIO.fail(BadRequest("give runAt or delaySeconds, not both")))
      _     <- ZIO.when(req.spreadSeconds.exists(_ < 0) || req.delaySeconds.exists(_ < 0))(
                 ZIO.fail(BadRequest("delaySeconds and spreadSeconds can not be negative")))
      start <- Time.now
      _     <- ZIO.foreachDiscard(req.runAt)(at => ZIO.fromEither(
                 Timing.plan(None, Some(at), None, None, None, None, start)).mapError(BadRequest(_)))
      _     <- ZIO.foreachDiscard(req.keyField)(f =>
                 ZIO.when(!req.payloads.exists(_.contains(f)))(ZIO.fail(BadRequest(s"no payload has the field '$f'"))))
      _     <- ZIO.foreachDiscard(req.payloads.zipWithIndex)((p, i) =>
                 ZIO.fromEither(fits(req.queue, p)).mapError(e => BadRequest(s"row ${i + 1}: $e")))
      _     <- ZIO.foreachDiscard(req.onComplete)(cb =>
                 ZIO.when(queues.config(cb.queue).isEmpty)(ZIO.fail(BadRequest(s"onComplete: no queue named '${cb.queue}'"))) *>
                   ZIO.when(!known(cb.queue, cb.handler))(ZIO.fail(BadRequest(s"onComplete: no handler named '${cb.handler}'"))))
      fresh <- Random.nextUUID.map(_.toString.take(8))
      prefix = req.idempotencyPrefix.map(_.trim).filter(_.nonEmpty)
      tag    = JobBatch(prefix.fold(s"batch-$fresh")(p => s"batch-$p"),
                 req.batchName.map(_.trim).filter(_.nonEmpty).getOrElse(s"${count(n.toLong, "job")} for ${req.handler}"),
                 req.onComplete)
      now   <- Time.now
      first  = req.runAt.getOrElse(now + req.delaySeconds.getOrElse(0L) * 1000)
      spread = req.spreadSeconds.getOrElse(0L) * 1000
      times  = (0 until n).map(i => if n <= 1 || spread == 0 then first else first + spread * i / (n - 1))
      reqs   = req.payloads.zip(times).zipWithIndex.map { case ((payload, at), i) =>
                 EnqueueRequest(
                   queue = req.queue,
                   handler = req.handler,
                   payload = payload,
                   key = req.keyField.flatMap(payload.get).filter(_.nonEmpty),
                   runAt = Option.when(at > now)(at),
                   retry = req.retry,
                   idempotencyKey = req.idempotencyKeys.lift(i).map(_.trim).orElse(
                     req.idempotencyPrefix.map(_.trim).filter(_.nonEmpty).map(p => s"$p-${i + 1}")),
                   priority = req.priority,
                   // A row whose key another job holds is counted as existing, not an error.
                   unique = req.unique.map(_.copy(onConflict = OnConflict.ReturnExisting)))
               }
      _     <- build(reqs.head, record = false) // queue, handler, retry rules: the same for all
      // A row that breaks an enforced schema refuses the whole request, before any is enqueued.
      _     <- ZIO.foreachDiscard(req.payloads.zipWithIndex)((p, i) =>
                 schemas.admit(req.handler, p, record = false).mapError {
                   case Invalid(m, problems) => Invalid(s"row ${i + 1}: $m", problems)
                   case other                => other
                 })
      made  <- ZIO.foreachPar(reqs)(r => enqueueAs(r, _.copy(batch = Some(tag)))).withParallelism(64)
      jobs   = made.map(_._1)
      old    = made.count(!_._2)
    yield BulkResult(n - old, old, jobs.headOption.map(_.id), jobs.lastOption.map(_.id), times.headOption,
      times.lastOption, jobs.flatMap(_.batch).headOption.map(_.id))

  /** Runs an ended job again (Failed, Stopped, Interrupted, Cancelled or Dropped), from its
    * first attempt; the steps it saved are kept, so it goes on where it stopped. */
  def retry(id: String): IO[ApiError, Job] =
    retryAs(id, identity, job => s"run again by hand after it ended ${job.status}")

  /** Runs an ended job again with another payload (and handler): the promote of a replay
    * (docs/replay.md). `fresh` forgets the steps it saved, as the replay did. The payload is
    * checked against the handler's schema like an enqueue (422 in mode Enforce), but not
    * learned from (docs/schemas.md). */
  def retryWith(id: String, payload: Map[String, String], handler: String, fresh: Boolean,
      why: String): IO[ApiError, Job] =
    for
      job <- find(id)
      _   <- ZIO.when(!known(job.queue, handler))(
               ZIO.fail(BadRequest(s"no handler named '$handler'")))
      _   <- ZIO.fromEither(fits(job.queue, payload)).mapError(BadRequest(_))
      _   <- schemas.admit(handler, payload, record = false)
      out <- retryAs(id, j => j.copy(payload = payload, handler = handler,
               checkpoints = if fresh then Map.empty else j.checkpoints), _ => why)
    yield out

  private def retryAs(id: String, change: Job => Job, note: Job => String): IO[ApiError, Job] =
    find(id).flatMap { job =>
      Jobs.whyNotRetried(job) match
        case Some(why) => ZIO.fail(Conflict(s"job $id $why"))
        case None      =>
          val again = queues.requeue(change(job), note(job))
          // Run again, it would hold its unique key again: not while another job holds it.
          job.unique.fold(again)(u =>
            uniques.locked(u.key)(holder(u.key, job.id).flatMap {
              case Some(other) => ZIO.fail(Jobs.taken(u.key, other))
              case None        => again
            }))
    }

  /** Runs many ended jobs again: those that match every filter given. */
  def retryMany(req: RetryJobs): IO[ApiError, RetryResult] =
    val statuses = if req.statuses.isEmpty then List(JobStatus.Failed) else req.statuses
    val ids      = req.ids.toSet
    for
      _       <- ZIO.foreachDiscard(statuses.filterNot(Jobs.retryable.contains))(s =>
                   ZIO.fail(BadRequest(s"$s jobs can not be run again; use ${Jobs.retryable.mkString(", ")}")))
      all     <- store.list(req.queue, None, Int.MaxValue)
      matched  = all.filter(j =>
                   statuses.contains(j.status) &&
                     req.handler.forall(_ == j.handler) &&
                     req.errorCode.forall(c => j.errorCode.contains(c)) &&
                     req.batch.forall(b => j.batch.exists(_.id == b)) &&
                     (ids.isEmpty || ids(j.id)))
      free    <- ZIO.filter(matched)(j =>
                   ZIO.foreach(j.unique)(u => holder(u.key, j.id)).map(_.flatten.isEmpty))
      (go, no) = free.partition(j => Jobs.whyNotRetried(j).isEmpty)
      taken    = matched.size - free.size
      _       <- ZIO.when(go.size > Jobs.maxBulk)(ZIO.fail(BadRequest(s"at most ${Jobs.maxBulk} jobs at a time; filter more")))
      done    <- if req.dryRun then ZIO.succeed(go)
                 else ZIO.foreachPar(go.reverse)(j => queues.requeue(j, s"run again by hand (with ${count(go.size.toLong, "other job")})"))
                        .withParallelism(64)
      dropped  = if req.dryRun then 0 else done.count(_.status == JobStatus.Dropped)
      verbText = if req.dryRun then "would run again" else "run again"
    yield RetryResult(go.size, dropped, no.size + taken, go.take(100).map(_.id), req.dryRun,
      s"${count(go.size.toLong, "job")} $verbText" +
        (if dropped > 0 then s"; ${count(dropped.toLong, "job")} found a full queue and were dropped" else "") +
        (if no.nonEmpty then
           s"; ${count(no.size.toLong, "recurring job")} skipped (they run again by their schedule)"
         else "") +
        (if taken > 0 then
           s"; ${count(taken.toLong, "job")} skipped (another job holds its unique key)"
         else ""))

  /** Enqueues a job and returns a promise of its end (used to wait for a fix job). */
  def enqueueAndWatch(req: EnqueueRequest): IO[ApiError, (Job, Promise[String, Unit])] =
    def watched(job: Job) =
      for
        promise <- completions.watch(job.id)
        latest  <- store.get(job.id).map(_.getOrElse(job))
        // It may have ended before we watched it: then answer now.
        _       <- ZIO.when(latest.status.isFinished)(
                     if latest.status == JobStatus.Succeeded then promise.succeed(())
                     else promise.fail(s"${latest.id} ${latest.status}${latest.error.fold("")(e => s": $e")}"))
      yield (latest, promise)
    req.idempotencyKey.map(_.trim).filter(_.nonEmpty) match
      case Some(key) =>
        once.withPermit(store.byIdempotencyKey(key).flatMap {
          case Some(existing) => watched(existing)
          case None => build(req).flatMap(job => completions.watch(job.id) *> submit(job).flatMap(watched))
        })
      case None => build(req).flatMap(job => completions.watch(job.id) *> submit(job).flatMap(watched))

  // The enqueue span: a child of the request's traceparent field, else of the current span
  // (the HTTP request's). The job keeps its context, so its runs join the same trace.
  // `put` stores it (a unique job only when its key is free).
  private def traced[A](req: EnqueueRequest, job: Job)(put: Job => IO[ApiError, A])
      : IO[ApiError, A] =
    if !telemetry.enabled then put(job)
    else
      val parent = req.traceparent.flatMap(Telemetry.parse)
      val attrs  = Telemetry.attrs("messaging.system" -> "z-strawberries",
        "messaging.operation" -> "publish", "messaging.destination.name" -> job.queue,
        "zs.project" -> project, "zs.job.id" -> job.id, "zs.handler" -> job.handler)
      val kind   = io.opentelemetry.api.trace.SpanKind.PRODUCER
      telemetry.span(s"enqueue ${job.queue}", kind, parent, attrs)(
        Telemetry.currentTraceparent.flatMap(tp => put(job.copy(trace = tp))))

  private def submit(job: Job): IO[ApiError, Job] =
    {
      if job.status == JobStatus.Scheduled then
        store.save(job).orDie *> scheduler.schedule(job).as(job)
      else
        queues.enqueue(job).orDie.flatMap { result =>
          if result.status == JobStatus.Dropped then
            ZIO.fail(Rejected(s"queue '${job.queue}' is full; job ${job.id} was dropped"))
          else ZIO.succeed(result)
        }
    }

  def details(id: String): IO[ApiError, JobDetails] =
    for
      job      <- find(id)
      timeline <- store.timeline(id)
      effects  <- store.sideEffects(id)
      children <- store.children(id)
      failures <- store.failures(id)
    yield JobDetails(job, timeline, effects, children, failures)

  def list(queue: Option[String], status: Option[JobStatus], limit: Int): UIO[List[Job]] =
    store.list(queue, status, limit)

  /** A page of the newest jobs that match the filter: `limit` of them after skipping `offset`. */
  def list(filter: JobFilter, limit: Int, offset: Int): UIO[List[Job]] =
    val plain = filter.batch.isEmpty && filter.text.isEmpty && filter.priority.isEmpty
    if plain && offset == 0 then store.list(filter.queue, filter.status, limit)
    else
      store.list(filter.queue, filter.status, Int.MaxValue)
        .map(_.iterator.filter(filter.matches).drop(offset).take(limit).toList)

  /** Rule 1: a running job can NOT be deleted (409). Stop or interrupt it first. */
  def delete(id: String): IO[ApiError, Unit] =
    for
      job  <- find(id)
      busy <- running.isRunning(id)
      _    <- ZIO.when(busy || job.status == JobStatus.Running)(
                ZIO.fail(Conflict(s"job $id is running; stop or interrupt it first"))
              )
      _    <- scheduler.cancel(id)
      _    <- store.delete(id).orDie
      _    <- completions.touched(job)
    yield ()

  /** Stop = interrupt the job, then undo its side effects in reverse order. */
  def stop(id: String): IO[ApiError, Job] = halt(id, StopMode.Stop)

  /** Interrupt = just interrupt the job; its side effects stay. */
  def interrupt(id: String): IO[ApiError, Job] = halt(id, StopMode.Interrupt)

  /** Kill = end a running job at once as Failed (code killed), without waiting for its fiber,
    * which is left behind: for a job that does not respond to stop or interrupt. It is not
    * run again by itself. */
  def kill(id: String): IO[ApiError, Job] =
    for
      _      <- find(id)
      killed <- running.kill(id, "ended by hand without waiting for it to respond")
      _      <- ZIO.when(!killed)(ZIO.fail(Conflict(s"job $id is not running")))
      job    <- find(id)
    yield job

  private def halt(id: String, mode: StopMode): IO[ApiError, Job] =
    for
      _       <- find(id)
      stopped <- running.stop(id, mode)
      _       <- ZIO.when(!stopped)(ZIO.fail(Conflict(s"job $id is not running")))
      job     <- find(id)
    yield job

  /** Gives a scheduled job (once or recurring) a new time; the new timing replaces the old.
    * A job that is no longer scheduled (it started, or was deleted) is a 409. */
  def reschedule(id: String, req: RescheduleRequest): IO[ApiError, Job] =
    for
      job  <- find(id)
      _    <- ZIO.when(job.status != JobStatus.Scheduled)(
                ZIO.fail(Conflict(s"job $id is ${job.status}; only scheduled jobs can be rescheduled")))
      now  <- Time.now
      plan <- ZIO.fromEither(Timing.plan(req.delaySeconds, req.runAt, req.runAtLocal, req.everySeconds,
                req.cron, req.timeZone, now)).mapError(BadRequest(_))
      p    <- ZIO.fromOption(plan).orElseFail(BadRequest(
                "give the new time: delaySeconds, runAt, runAtLocal, everySeconds or cron"))
      held <- scheduler.cancel(id)
      _    <- ZIO.when(!held)(ZIO.fail(Conflict(s"job $id is starting right now; it can not be rescheduled")))
      moved = job.copy(runAt = Some(p.runAt), everySeconds = p.everySeconds, cron = p.cron,
                timeZone = p.timeZone, updatedAt = now)
      _    <- store.update(moved)
      _    <- recorder.event(id, EventKind.Rescheduled, s"was ${Timing.describe(job)}; now ${Timing.describe(moved)}")
      _    <- scheduler.schedule(moved)
    yield moved

  /** Runs a scheduled job now. A job that runs once runs now instead of later; a recurring
    * one gets one extra run now and keeps its schedule. Returns the job that runs. */
  def runNow(id: String): IO[ApiError, Job] =
    find(id).flatMap { job =>
      if job.status != JobStatus.Scheduled then
        ZIO.fail(Conflict(s"job $id is ${job.status}; only scheduled jobs can be run now"))
      else if job.isRecurring then scheduler.runOnce(job)
      else reschedule(id, RescheduleRequest(delaySeconds = Some(0)))
    }

  private def find(id: String): IO[ApiError, Job] =
    store.get(id).someOrFail(NotFound(s"no job with id $id"))

object Jobs:
  val maxBulk = 100000

  /** The 409 for a unique key another job holds; it names that job. */
  def taken(key: String, other: Job): ApiError =
    Conflict(s"job ${other.id} holds the unique key '$key' (${other.status}; it holds it " +
      s"${other.unique.fold("")(_.describe)})", Some(other.id))

  /** The statuses a job can be run again from. */
  val retryable: List[JobStatus] =
    List(JobStatus.Failed, JobStatus.Stopped, JobStatus.Interrupted, JobStatus.Cancelled, JobStatus.Dropped)

  def whyNotRetried(job: Job): Option[String] =
    if !retryable.contains(job.status) then Some(s"is ${job.status}; only ended jobs that did not succeed can be run again")
    else if job.isRecurring then Some("is recurring; it runs again by its schedule")
    else None

/** Which jobs a list shows. `text` is searched (ignoring case) in the id, handler, key,
  * payload values, error and unique key; `priority` matches it exactly. */
final case class JobFilter(
    queue: Option[String] = None,
    status: Option[JobStatus] = None,
    batch: Option[String] = None,
    text: Option[String] = None,
    priority: Option[Int] = None
):
  private val needle = text.map(_.trim.toLowerCase).filter(_.nonEmpty)

  def matches(job: Job): Boolean =
    batch.forall(b => job.batch.exists(_.id == b)) && priority.forall(_ == job.priority) &&
      needle.forall(t => (job.id :: job.handler :: job.key.toList ++ job.payload.values ++
        job.error.toList ++ job.unique.map(_.key).toList)
        .exists(_.toLowerCase.contains(t)))
