// The script workers of one project: job handlers written as scripts (JavaScript, Python or
// Ruby) from the dashboard, the command line or the API. They are stored in the project's
// log (replicated in a cluster) and become handlers at once: jobs, topics and retry rules
// name them like the handlers in the server's code.
package zstrawberries.engine

import zstrawberries.model.Words.{count, verb}
import zio.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class ScriptWorkers private (
    store: JobStore,
    handlers: Handlers,
    config: ScriptConfig,
    runtimes: Ref[Option[List[ScriptRuntime]]], // found on first use
    lock: Semaphore
):
  import ScriptWorkers.*

  def info: UIO[ScriptsInfo] =
    for
      found   <- availableRuntimes
      workers <- store.scripts
    yield ScriptsInfo(config.enabled, found, workers)

  def get(name: String): IO[ApiError, ScriptWorker] =
    store.scripts.map(_.find(_.name == name)).someOrFail(NotFound(s"no script worker named '$name'"))

  def create(req: NewScriptWorker): IO[ApiError, ScriptWorker] =
    lock.withPermit {
      val name = req.name.trim
      for
        _      <- enabled
        _      <- ZIO.fromEither(checkName(name)).mapError(BadRequest(_))
        _      <- ZIO.when(handlers.inCode(name))(ZIO.fail(Conflict(s"'$name' is a handler in the server's code")))
        exists <- store.scripts.map(_.exists(_.name == name))
        _      <- ZIO.when(exists)(ZIO.fail(Conflict(s"script worker '$name' already exists")))
        _      <- checked(req.language, req.code, req.timeoutSeconds)
        _      <- checkedMemory(req.memoryMb)
        now    <- Time.now
        worker  = ScriptWorker(name, req.language, req.code, req.description.trim, req.timeoutSeconds, now, now,
                    req.memoryMb)
        _      <- save(worker)
      yield worker
    }

  def change(name: String, change: ScriptWorkerChange): IO[ApiError, ScriptWorker] =
    lock.withPermit {
      for
        _      <- enabled
        old    <- get(name)
        now    <- Time.now
        worker  = old.copy(
                    language = change.language.getOrElse(old.language),
                    code = change.code.getOrElse(old.code),
                    description = change.description.map(_.trim).getOrElse(old.description),
                    timeoutSeconds = change.timeoutSeconds.getOrElse(old.timeoutSeconds),
                    memoryMb = change.memoryMb.fold(old.memoryMb)(mb => Option.when(mb > 0)(mb)),
                    updatedAt = now)
        _      <- checked(worker.language, worker.code, worker.timeoutSeconds)
        _      <- checkedMemory(worker.memoryMb)
        _      <- save(worker)
      yield worker
    }

  /** Removes a script worker; refused while unfinished jobs would run it. */
  def delete(name: String): IO[ApiError, Ack] =
    lock.withPermit {
      for
        _       <- get(name)
        waiting <- store.unfinished.map(_.count(_.handler == name))
        _       <- ZIO.when(waiting > 0)(ZIO.fail(Conflict(
                     s"${count(waiting, "unfinished job")} ${verb(waiting, "uses", "use")} '$name'; stop or delete them first")))
        _       <- store.deleteScript(name).mapError(e => Conflict(s"could not store the change: ${e.getMessage}"))
        _       <- refresh
      yield Ack(s"script worker '$name' removed")
    }

  /** Makes the script workers exactly these (a restore of a whole-server backup). */
  def replaceAll(workers: List[ScriptWorker]): UIO[Unit] =
    lock.withPermit {
      for
        now <- store.scripts
        _   <- ZIO.foreachDiscard(now.filterNot(w => workers.exists(_.name == w.name)))(w => store.deleteScript(w.name).orDie)
        _   <- ZIO.foreachDiscard(workers)(w => store.saveScript(w).orDie)
        _   <- refresh
      yield ()
    }

  /** Runs a script once, outside any job: a saved worker, or code that is not saved yet. */
  def test(name: String, req: ScriptTest): IO[ApiError, ScriptTestResult] =
    for
      _        <- enabled
      saved    <- store.scripts.map(_.find(_.name == name))
      language <- ZIO.fromOption(req.language.orElse(saved.map(_.language)))
                    .orElseFail(BadRequest("give the language of the code to test"))
      code     <- ZIO.fromOption(req.code.orElse(saved.map(_.code)))
                    .orElseFail(NotFound(s"no script worker named '$name'"))
      timeout   = saved.map(_.timeoutSeconds).getOrElse(60L).min(120L)
      memory    = saved.flatMap(_.memoryMb)
      _        <- checked(language, code, timeout)
      output   <- Ref.make(Vector.empty[String])
      progress <- Ref.make(Option.empty[Int])
      code2    <- Ref.make(Option.empty[String])
      start    <- Time.now
      env       = ScriptRunner.environment(None, req.payload, Map.empty, 1)
      outcome  <- ScriptRunner.run(config, language, code, timeout, env, req.payload.toJson, {
                    case ScriptRunner.Line.Out(t) =>
                      ScriptRunner.signal(t) match
                        case Some(ScriptRunner.Signal.Progress(p))  => progress.set(Some(p)) *> keep(output, t)
                        case Some(ScriptRunner.Signal.ErrorCode(c)) => code2.set(Some(c)) *> keep(output, t)
                        case _                                      => keep(output, t)
                    case ScriptRunner.Line.Err(t) => keep(output, t)
                  }, memory).mapError(e => BadRequest(s"the script could not start: ${e.getMessage}"))
      end      <- Time.now
      lines    <- output.get
      p        <- progress.get
      c        <- code2.get
    yield ScriptTestResult(
      ok = outcome.exitCode.contains(0),
      exitCode = outcome.exitCode,
      millis = end - start,
      output = lines.toList,
      progress = p,
      // The code a job run would end with, so retry rules can be tried out here too.
      errorCode = Option.unless(outcome.exitCode.contains(0))(errorCodeOf(outcome, c)),
      error = failure(outcome, timeout, memory),
      peakRssBytes = outcome.peakRssBytes,
      cpuMillis = outcome.cpuNanos / 1000000
    )

  private def keep(output: Ref[Vector[String]], line: String): UIO[Unit] =
    output.update(v => if v.size < maxTestLines then v :+ line else v)

  private def enabled: IO[ApiError, Unit] =
    ZIO.unless(config.enabled)(ZIO.fail(Conflict(
      "this server does not run scripts: start it with ZSTRAWBERRIES_SCRIPTS=on"))).unit

  private def availableRuntimes: UIO[List[ScriptRuntime]] =
    runtimes.get.flatMap {
      case Some(list) => ZIO.succeed(list)
      case None       => ScriptRunner.runtimes(config).tap(list => runtimes.set(Some(list)))
    }

  private def checkedMemory(mb: Option[Int]): IO[ApiError, Unit] =
    ZIO.when(mb.exists(m => m < 16 || m > 1024 * 1024))(ZIO.fail(BadRequest("memoryMb must be 16 to 1048576"))).unit

  private def checked(language: ScriptLanguage, code: String, timeout: Long): IO[ApiError, Unit] =
    for
      _     <- ZIO.when(code.trim.isEmpty)(ZIO.fail(BadRequest("the script is empty")))
      _     <- ZIO.when(code.length > maxCode)(ZIO.fail(BadRequest(s"the script is longer than $maxCode characters")))
      _     <- ZIO.when(timeout < 1 || timeout > 86400)(ZIO.fail(BadRequest("timeoutSeconds must be 1 to 86400")))
      found <- availableRuntimes
      _     <- ZIO.when(!found.exists(r => r.language == language && r.version.isDefined))(
                 ZIO.fail(BadRequest(s"${config.command(language)} (for $language) was not found on the server")))
    yield ()

  private def save(worker: ScriptWorker): IO[ApiError, Unit] =
    store.saveScript(worker).mapError(e => Conflict(s"could not store the change: ${e.getMessage}")) *> refresh

  /** Makes the stored workers the project's script handlers. */
  private[engine] def refresh: UIO[Unit] =
    store.scripts.map(all => handlers.setScripts(all.map(handler(config, _))))

object ScriptWorkers:
  val maxCode      = 200000
  val maxTestLines = 500
  val maxLogLines  = 200 // lines one job writes to its timeline; the rest is not shown

  def checkName(name: String): Either[String, String] =
    Either.cond(name.matches("[a-z0-9][a-z0-9_-]{0,63}"), name,
      "a name has lowercase letters, digits, _ and -, and starts with a letter or digit")

  def make(store: JobStore, handlers: Handlers, config: ScriptConfig): UIO[ScriptWorkers] =
    for
      found   <- Ref.make(Option.empty[List[ScriptRuntime]])
      lock    <- Semaphore.make(1)
      workers  = ScriptWorkers(store, handlers, config, found, lock)
      _       <- workers.refresh
    yield workers

  /** memory_limit, timeout, the code the script printed, or script_failed. */
  private def errorCodeOf(outcome: ScriptRunner.Outcome, printed: Option[String]): String =
    if outcome.overMemory then "memory_limit"
    else if outcome.timedOut then "timeout"
    else printed.getOrElse("script_failed")

  private def failure(outcome: ScriptRunner.Outcome, timeout: Long, memoryMb: Option[Int]): Option[String] =
    if outcome.overMemory then
      Some(s"the script used more than ${memoryMb.getOrElse(0)} MB of memory and was stopped")
    else if outcome.timedOut then Some(s"the script ran longer than $timeout s and was stopped")
    else
      outcome.exitCode.filter(_ != 0).map { code =>
        val last = outcome.stderr.filter(_.trim.nonEmpty).takeRight(3).mkString(" | ")
        if last.isEmpty then s"the script ended with exit code $code" else last
      }

  /** The handler that runs a script worker for a job. */
  def handler(config: ScriptConfig, worker: ScriptWorker): JobHandler =
    JobHandler(worker.name, ctx =>
      for
        _        <- ZIO.unless(config.enabled)(ctx.fail("scripts_disabled",
                      "this server does not run scripts (ZSTRAWBERRIES_SCRIPTS is off)"))
        attempt  <- ctx.attempt
        saved    <- ctx.checkpoints
        code     <- Ref.make(Option.empty[String])
        logged   <- Ref.make(0)
        trace    <- ctx.traceparent // the attempt's span, so the script can join the trace
        env       = ScriptRunner.environment(Some(ctx.job), ctx.job.payload, saved, attempt) ++
                      trace.map("TRACEPARENT" -> _)
        log       = (text: String) => logged.getAndUpdate(_ + 1).flatMap { n =>
                      if n < maxLogLines then ctx.log(text)
                      else if n == maxLogLines then ctx.log("(more output is not shown)")
                      else ZIO.unit
                    }
        outcome  <- ScriptRunner.run(config, worker.language, worker.code, worker.timeoutSeconds, env,
                      // Any output is activity, also past the lines the timeline shows.
                      ctx.job.payload.toJson, line => ctx.heartbeat *> (line match {
                        case ScriptRunner.Line.Out(t) =>
                          ScriptRunner.signal(t) match
                            case Some(ScriptRunner.Signal.Progress(p))      => ctx.progress(p)
                            case Some(ScriptRunner.Signal.Checkpoint(k, v)) => ctx.checkpoint(k, v)
                            case Some(ScriptRunner.Signal.ErrorCode(c))     => code.set(Some(c))
                            case None                                       => log(t)
                        case ScriptRunner.Line.Err(t) => log(s"stderr: $t")
                      }), worker.memoryMb)
        errorCode <- code.get
        _         <- ZIO.unless(outcome.exitCode.contains(0))(
                       ctx.fail(errorCodeOf(outcome, errorCode),
                         failure(outcome, worker.timeoutSeconds, worker.memoryMb).getOrElse("the script failed")))
      yield ()
    )
