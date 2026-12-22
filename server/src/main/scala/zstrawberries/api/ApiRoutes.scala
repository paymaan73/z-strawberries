// The API endpoints implemented with the engine, and (in `docs`) the OpenAPI document and
// its reference page.
package zstrawberries.api

import zio.*
import zio.http.*
import zstrawberries.engine.{Engine, JobFilter, Migration, ResourceUse}
import zstrawberries.model.*
import zstrawberries.security.Access

object ApiRoutes:
  /** Backup and restore: single-server mode (a cluster keeps its state on every node). */
  def backups(engine: Engine): Routes[Any, Response] =
    Routes(
      Endpoints.backup.implement(queue => engine.backups.backup(queue, ApiDocs.version)),
      Endpoints.restore.implement((queue, b) => engine.backups.restore(b, queue))
    )

  def routes(engine: Engine): Routes[Any, Response] =
    val jobs = engine.jobs
    Routes(
      Endpoints.enqueue.implement(req => jobs.enqueue(req)),
      Endpoints.listJobs.implement { (queue, status, limit, batch, offset, text, priority) =>
        for
          s    <- ZIO.fromEither(parseStatus(status))
          _    <- knownQueue(engine, queue)
          n    <- ZIO.fromEither(atLeastOne("limit", limit.getOrElse(100)))
          skip  = offset.getOrElse(0)
          _    <- ZIO.when(skip < 0)(ZIO.fail(ApiError.BadRequest("offset can not be negative")))
          _    <- ZIO.foreachDiscard(priority)(p =>
                    ZIO.fromEither(Priority.check(p)).mapError(ApiError.BadRequest(_)))
          list <- jobs.list(JobFilter(queue, s, batch, text, priority), n, skip)
        yield list
      },
      Endpoints.retryJob.implement(id => jobs.retry(id)),
      Endpoints.retryJobs.implement(req => jobs.retryMany(req)),
      Endpoints.topUsage.implement { (limit, onlyRunning, queue) =>
        for
          _   <- knownQueue(engine, queue)
          n   <- ZIO.fromEither(atLeastOne("limit", limit.getOrElse(10)))
          _   <- ZIO.when(n > 1000)(ZIO.fail(ApiError.BadRequest("limit is at most 1000")))
          top <- ResourceUse.top(engine.store, engine.running, n, onlyRunning.getOrElse(false), queue)
        yield top
      },
      Endpoints.listBatches.implement(_ => engine.batches.list),
      Endpoints.getBatch.implement(id => engine.batches.get(id)),
      Endpoints.retryBatch.implement(id =>
        engine.batches.get(id) *> jobs.retryMany(RetryJobs(batch = Some(id), statuses = engine.jobsRetryable))),
      Endpoints.getJob.implement(id => jobs.details(id)),
      Endpoints.deleteJob.implement(id => jobs.delete(id).as(Ack(s"job $id deleted"))),
      Endpoints.stopJob.implement(id => jobs.stop(id)),
      Endpoints.interruptJob.implement(id => jobs.interrupt(id)),
      Endpoints.killJob.implement(id => jobs.kill(id)),
      Endpoints.rescheduleJob.implement((id, req) => jobs.reschedule(id, req)),
      Endpoints.runNow.implement(id => jobs.runNow(id)),
      Endpoints.listQueues.implement(_ => engine.queues.infos),
      Endpoints.pauseQueue.implement(name => engine.queues.pause(name, on = true)),
      Endpoints.resumeQueue.implement(name => engine.queues.pause(name, on = false)),
      Endpoints.listHandlers.implement(_ => ZIO.succeed(engine.handlerNames)),
      Endpoints.enqueueMany.implement(req => engine.jobs.enqueueMany(req)),
      Endpoints.listScripts.implement(_ => engine.scripts.info),
      Endpoints.migrationLayouts.implement(_ => ZIO.succeed(Migration.layouts)),
      Endpoints.scanMigration.implement(req => Migration.scan(engine, req)),
      Endpoints.migrate.implement(req => Migration.run(engine, req)),
      Endpoints.getScript.implement(name => engine.scripts.get(name)),
      Endpoints.createScript.implement(req => engine.scripts.create(req)),
      Endpoints.updateScript.implement((name, req) => engine.scripts.change(name, req)),
      Endpoints.deleteScript.implement(name => engine.scripts.delete(name)),
      Endpoints.testScript.implement((name, req) => engine.scripts.test(name, req)),
      Endpoints.listTopics.implement(_ => engine.topics.infos),
      Endpoints.getTopic.implement(name => engine.topics.details(name)),
      Endpoints.createTopic.implement(req => engine.topics.create(req)),
      Endpoints.updateTopic.implement((name, req) => engine.topics.describe(name, req)),
      Endpoints.deleteTopic.implement(name => engine.topics.delete(name)),
      Endpoints.addSubscriber.implement((name, req) => engine.topics.subscribe(name, req)),
      Endpoints.updateSubscriber.implement((name, sub, req) => engine.topics.resubscribe(name, sub, req)),
      Endpoints.removeSubscriber.implement((name, sub) => engine.topics.unsubscribe(name, sub)),
      Endpoints.publish.implement((name, req) => engine.topics.publish(name, req.payload)),
      Endpoints.race.implement(req => engine.races.start(req)),
      Endpoints.flow.implement(req => engine.flows.start(req))
    ) ++ circuits(engine) ++ replays(engine) ++ errors(engine) ++
      WorkerRoutes.routes(engine) ++ FileRoutes.rejects(engine)

  /** Error groups (docs/errors.md) and webhook signing secrets (docs/rails.md). */
  def errors(engine: Engine): Routes[Any, Response] =
    val e = engine.errors
    val E = ErrorEndpoints
    // Who changed a status: the name given, else the caller (when access control is on).
    def by(req: ErrorStatusRequest): UIO[Option[String]] =
      Access.caller.map(p => req.by.map(_.trim).filter(_.nonEmpty)
        .orElse(Option.when(p.kind != "anonymous")(p.name)))
    Routes(
      E.list.implement((status, limit) =>
        e.list(status, limit.getOrElse(zstrawberries.engine.ErrorGroups.defaultLimit))),
      E.get.implement(id => e.get(id)),
      E.resolve.implement((id, req) => by(req).flatMap(e.setStatus(id, ErrorStatus.resolved, _))),
      E.ignore.implement((id, req) => by(req).flatMap(e.setStatus(id, ErrorStatus.ignored, _))),
      E.reopen.implement((id, req) => by(req).flatMap(e.setStatus(id, ErrorStatus.open, _))),
      E.retry.implement(id =>
        e.failedJobs(id).flatMap(ids =>
          if ids.isEmpty then ZIO.succeed(RetryResult(0, 0, 0, Nil, dryRun = false,
            s"error group $id has no failed job to run again"))
          else engine.jobs.retryMany(RetryJobs(ids = ids)))),
      E.secrets.implement(_ => engine.webhooks.view),
      E.addSecret.implement(req => engine.webhooks.add(req)),
      E.removeSecret.implement(id => engine.webhooks.remove(id))
    )

  /** Circuit breakers per downstream host (docs/circuit-breaker.md). */
  def circuits(engine: Engine): Routes[Any, Response] =
    val c = engine.circuits
    val E = CircuitEndpoints
    Routes(
      E.list.implement(_ => c.overview),
      E.get.implement(host => c.view(host)),
      E.saveDefaults.implement(s => c.saveDefaults(s)),
      E.saveHost.implement((host, s) => c.saveHost(host, Some(s))),
      E.removeHost.implement(host =>
        for
          h    <- zstrawberries.engine.Circuits.hostName(host)
          book <- engine.store.circuits
          _    <- ZIO.when(!book.hosts.contains(h))(
                    ZIO.fail(ApiError.NotFound(s"$h has no settings of its own")))
          out  <- c.saveHost(h, None)
        yield out),
      E.open.implement(host => c.force(host, CircuitForce.Open)),
      E.close.implement(host => c.force(host, CircuitForce.Closed)),
      E.reset.implement(host => c.reset(host))
    )

  // Replays (docs/replay.md). The audit record names the replay and says when live calls
  // were allowed.
  private def replays(engine: Engine): Routes[Any, Response] =
    val r = engine.rehearsals
    Routes(
      ReplayEndpoints.replay.implement { (id, req) =>
        for
          who <- Access.caller
          out <- r.run(id, req, who.name)
          _   <- Access.note(s"$id/replays/${out.id}" + (if req.allowLive then " allow-live" else ""))
        yield out
      },
      ReplayEndpoints.list.implement(id => r.list(id)),
      ReplayEndpoints.get.implement((id, replayId) => r.get(id, replayId)),
      ReplayEndpoints.promote.implement((id, replayId) => r.promote(id, replayId)),
      ReplayEndpoints.calls.implement(id => r.calls(id))
    )

  // GET /openapi.json (the API description) and GET /docs (its reference page)
  def docs: Routes[Any, Response] =
    Routes(
      Method.GET / "openapi.json" -> handler(Response.json(ApiDocs.jsonText)),
      Method.GET / "docs" -> Handler.fromResource("public/reference.html").orDie
        .map(_.addHeader(Header.CacheControl.NoCache)),
      Method.GET / "reference.css" -> Handler.fromResource("public/reference.css").orDie
        .map(_.addHeader(Header.CacheControl.NoCache)),
      Method.GET / "reference.js" -> Handler.fromResource("public/reference.js").orDie
        .map(_.addHeader(Header.CacheControl.NoCache))
    )

  // A filter with a typo must not look like "nothing found": unknown values are errors.
  private def parseStatus(text: Option[String]): Either[ApiError, Option[JobStatus]] =
    text.map(_.trim).filter(_.nonEmpty) match
      case None       => Right(None)
      case Some(name) =>
        JobStatus.values.find(_.toString.equalsIgnoreCase(name)).map(Some(_))
          .toRight(ApiError.BadRequest(s"unknown status '$name' (${JobStatus.values.mkString(", ")})"))

  private def knownQueue(engine: Engine, queue: Option[String]): IO[ApiError, Unit] =
    ZIO.foreachDiscard(queue)(q =>
      ZIO.when(engine.queues.config(q).isEmpty)(ZIO.fail(ApiError.NotFound(s"no queue named '$q'"))))

  private def atLeastOne(name: String, n: Int): Either[ApiError, Int] =
    if n >= 1 then Right(n) else Left(ApiError.BadRequest(s"$name must be at least 1"))
