// Given to every handler: the job, plus tracked side effects (with undo), logs, progress,
// and saved progress: a step that finished is not run again when the job is retried (or
// run again after a crash); its saved result is used instead. The calls a handler makes
// through `tools` are recorded for replays (see CallRecording).
package zstrawberries.engine

import zio.*
import zio.json.*
import zstrawberries.model.*
import zstrawberries.store.JobStore
import zstrawberries.telemetry.Telemetry
import io.opentelemetry.api.trace.SpanKind

/** How to undo one side effect that worked. */
final case class Undo(effect: SideEffect, run: Task[Unit])

final class JobContext(
    val job: Job,
    val tools: Tools,
    recorder: Recorder,
    store: JobStore,
    undos: Ref[List[Undo]], // newest first: a stack
    counter: Ref[Int],
    saved: Ref[Map[String, String]], // checkpoints, also stored on the job
    attemptRef: Ref[Int],
    circuits: Option[Circuits],      // learns every HTTP call's host (circuit-breaker.md)
    inFlight: Ref[Option[String]],   // the host of the HTTP call running now
    calls: Option[CallLog] = None    // records the calls made through `tools`
):
  // The saved progress when this run started: a stop goes back to it (see forgetThisRun).
  private val savedBefore: Map[String, String] = job.checkpoints

  /** Fails this attempt with an error code that retry rules can match. */
  def fail(code: String, message: String): Task[Nothing] = ZIO.fail(JobError(code, message))

  /** Fails this attempt and the job: no further attempt, whatever the retry rules say (for a
    * failure another attempt can not fix, like a file that is not there). */
  def failPermanently(code: String, message: String): Task[Nothing] =
    ZIO.fail(JobError(code, message, retry = false))

  /** The attempt now running: 1 for the first. */
  def attempt: UIO[Int] = attemptRef.get

  /** A key that is the same in every attempt of this job, for idempotent outside calls
    * (an Idempotency-Key header, a unique column): "<job id>:<name>". */
  def idempotencyKey(name: String): String = s"${job.id}:$name"

  /** Runs `work` once per job. When it finished in an earlier attempt, its saved result is
    * returned and it does not run again: a retry resumes after the last finished step. */
  def step[A: JsonEncoder: JsonDecoder](name: String)(work: Task[A]): Task[A] =
    saved.get.map(_.get(s"step:$name")).flatMap {
      case Some(json) =>
        val skipped = Telemetry.attrs("zs.step.skipped" -> true)
        tools.telemetry.span(s"step $name", attributes = skipped)(
          ZIO.fromEither(json.fromJson[A])
            .mapError(e => RuntimeException(s"step $name: saved result unreadable: $e"))
            .tap(_ => recorder.event(job.id, EventKind.Checkpoint,
              s"step $name: done before, skipped")))
      case None =>
        val ran = Telemetry.attrs("zs.step.skipped" -> false)
        tools.telemetry.span(s"step $name", attributes = ran)(
          work.tap(value =>
            save(s"step:$name", value.toJson) *>
              recorder.event(job.id, EventKind.Checkpoint, s"step $name: done and saved")))
    }

  /** The W3C traceparent of the span running now (the current side effect, step or
    * attempt), to pass on to a call the handler makes itself. None when tracing is off. */
  def traceparent: UIO[Option[String]] = Telemetry.currentTraceparent

  /** Saves a value (for example how many rows were imported) that survives retries and restarts. */
  def checkpoint(key: String, value: String): UIO[Unit] = save(key, value)

  /** Saves several values at once: one write of the job instead of one per value. */
  def checkpointAll(values: Map[String, String]): UIO[Unit] =
    saved.updateAndGet(_ ++ values).flatMap { all =>
      store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(checkpoints = all))))
    }

  /** A value saved with checkpoint, if any. */
  def checkpointed(key: String): UIO[Option[String]] = saved.get.map(_.get(key))

  /** Every value saved with checkpoint so far. */
  def checkpoints: UIO[Map[String, String]] = saved.get

  private def save(key: String, value: String): UIO[Unit] =
    saved.updateAndGet(_ + (key -> value)).flatMap { all =>
      store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(checkpoints = all))))
    }

  private[engine] def startAttempt(n: Int): UIO[Unit] =
    attemptRef.set(n) *> ZIO.foreachDiscard(calls)(_.startAttempt(n))

  /** The attempt timed out: an HTTP call it was in counts as a timeout of that host. */
  private[engine] def callTimedOut(seconds: Long): UIO[Unit] =
    inFlight.getAndSet(None).flatMap(host => ZIO.foreachDiscard(host.zip(circuits))((h, c) =>
      c.record(job.id, h, Some(java.util.concurrent.TimeoutException(
        s"the attempt timed out after $seconds s during the call")))))

  /** An HTTP call with its undo (`undo` gets the call's result, e.g. a charge id). When
    * `name` holds a URL ("POST https://api.stripe.com/v1/charges"), the call counts for the
    * circuit breaker of that host (docs/circuit-breaker.md). */
  def http[A](name: String)(call: Task[A])(undo: A => Task[Unit]): Task[A] =
    track("http", name, call, undo)

  /** A database query with its undo. */
  def sql[A](name: String)(query: Task[A])(undo: A => Task[Unit]): Task[A] =
    track("sql", name, query, undo)

  def log(message: String): UIO[Unit] = recorder.event(job.id, EventKind.Log, message)

  /** The secrets that sign this project's webhook calls, newest first: the project's own
    * (docs/rails.md), else the server's ZSTRAWBERRIES_WEBHOOK_SECRET, else none. Before
    * cluster version 11 only the server's. */
  def webhookSecrets: UIO[List[String]] =
    val own =
      if tools.clusterVersion() >= zstrawberries.cluster.Protocol.errorGroups then
        store.webhooks.map(_.active.map(_.secret))
      else ZIO.succeed(Nil)
    own.map(list => if list.nonEmpty then list else tools.webhookSecret.toList)

  /** The attempt ran outside the server (a pull worker, docs/workers.md) and ended: `failure`
    * None when it worked. It counts like one call for the circuit of the service the failure
    * names, else of the service the job's payload names, as a webhook's answer would. */
  def ranOutside(failure: Option[AppError]): UIO[Unit] =
    val key = failure.flatMap(JobContext.serviceOf).orElse(JobContext.circuitOf(job, ""))
    ZIO.foreachDiscard(key.zip(circuits))((k, c) => c.record(job.id, k, failure))

  /** Says the job is alive without writing a timeline line: a long step that writes nothing
    * calls it now and then, so the job is not marked stuck (see stuckAfterSeconds). */
  def heartbeat: UIO[Unit] = recorder.heartbeat(job.id)

  def progress(percent: Int): UIO[Unit] =
    store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(progress = percent))))
      *> recorder.event(job.id, EventKind.Progress, s"$percent%")

  /** A payload value; fails with a clear message if it is missing. */
  def param(key: String): Task[String] =
    ZIO.fromOption(job.payload.get(key)).orElseFail(RuntimeException(s"payload needs '$key'"))

  def paramOr(key: String, default: String): String = job.payload.getOrElse(key, default)

  // Record the start, run the call, record the result, and push the undo on the stack. The
  // name is kept with its secrets redacted (a URL's ?token=...). An HTTP call counts for the
  // circuit of the service the job names (payload `service`), else of the URL's host; a
  // failure in which the app names a service counts for that service (circuit-breaker.md).
  // A failure the app answered in the failure format (a webhook's JSON answer) says the
  // host is up and the job failed: it counts for a service circuit, never against a host.
  private def track[A](kind: String, rawName: String, call: Task[A], undo: A => Task[Unit]) =
    val name = Redact.text(rawName)
    for
      seq    <- counter.updateAndGet(_ + 1)
      start  <- Time.now
      _      <- recorder.event(job.id, EventKind.SideEffectStarted, s"#$seq $kind $name")
      replay <- CallRecording.replaying.get
      attrs   = Telemetry.attrs(List("zs.side_effect.kind" -> kind, "zs.side_effect.seq" -> seq) ++
                  Option.when(replay)("zs.replay" -> true)*)
      host    = if kind == "http" then circuits.flatMap(_ => JobContext.circuitOf(job, name)) else None
      _      <- inFlight.set(host)
      result <- tools.telemetry.span(s"$kind $name", SpanKind.CLIENT, attributes = attrs)(
                  CallRecording.effect.locally(Some(seq))(call)).exit
      _      <- inFlight.set(None)
      failure = result.causeOption.map(_.squash)
      counted = if kind != "http" then None
                else failure.flatMap(JobContext.serviceOf).orElse(host)
      _      <- ZIO.foreachDiscard(counted.zip(circuits)) { (h, c) =>
                  val answered = failure.exists(JobContext.appAnswered) && !HostNames.isService(h)
                  c.record(job.id, h, if answered then None else failure)
                }
      end    <- Time.now
      effect  = SideEffect(job.id, seq, kind, name, start, end - start, result.isSuccess,
                  failure.map(e => Redact.text(Option(e.getMessage).getOrElse(e.toString))),
                  UndoStatus.NotNeeded)
      saved   = if result.isSuccess then effect.copy(undo = UndoStatus.Pending) else effect
      _      <- store.saveSideEffect(saved)
      status  = if result.isSuccess then "ok" else "failed"
      _      <- recorder.event(job.id, EventKind.SideEffectFinished,
                  s"#$seq $kind $name: $status in ${end - start} ms")
      _      <- result match
                  case Exit.Success(value) => undos.update(Undo(saved, undo(value)) :: _)
                  case _                   => ZIO.unit
      value  <- ZIO.done(result)
    yield value

  /** Runs every undo, newest first (Saga style), and records how each one went. Returns
    * how many undos ran. */
  def revert: UIO[Int] =
    for
      stack <- undos.getAndSet(Nil)
      _     <- ZIO.when(stack.nonEmpty)(
                 recorder.event(job.id, EventKind.Reverted,
                   s"reverting ${stack.size} side effects, newest first")
               )
      _     <- ZIO.foreachDiscard(stack) { undo =>
                 val seq = Telemetry.attrs("zs.side_effect.seq" -> undo.effect.seq)
                 val run = CallRecording.undoing.locally(true)(undo.run)
                 tools.telemetry.span(s"undo ${undo.effect.kind} ${undo.effect.name}",
                   attributes = seq)(run).exit.flatMap { exit =>
                   val status = if exit.isSuccess then UndoStatus.Undone else UndoStatus.UndoFailed
                   store.saveSideEffect(undo.effect.copy(undo = status)) *>
                     recorder.event(job.id, EventKind.Reverted,
                       s"undo #${undo.effect.seq} ${undo.effect.name}: $status")
                 }
               }
    yield stack.size

  /** After a revert: the steps this run saved are forgotten, because their side effects were
    * undone. A run again then does them again instead of skipping them. Progress saved by
    * earlier runs (whose side effects were kept) stays. */
  private[engine] def forgetThisRun: UIO[Unit] =
    saved.getAndSet(savedBefore).flatMap { now =>
      val changed = now.keySet.count(k => savedBefore.get(k) != now.get(k))
      ZIO.when(changed > 0)(
        store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(checkpoints = savedBefore)))) *>
          recorder.event(job.id, EventKind.Checkpoint,
            s"saved progress of this run cleared (${Words.count(changed.toLong, "value")}): its side effects " +
              "were undone, so a run again does those steps again")
      ).unit
    }

object JobContext:
  /** The circuit an HTTP call of the job counts for: the service the job names, else the
    * host of the URL in the call's name. */
  def circuitOf(job: Job, name: String): Option[String] =
    job.payload.get("service").flatMap(HostNames.service).orElse(HostNames.inText(name))

  /** True for a failure the app answered in the failure format (the host is up). */
  def appAnswered(error: Throwable): Boolean = error match
    case a: AppError => a.getCause != null
    case _           => false

  /** The service a failure names (an app's failure answer), as a circuit key. */
  def serviceOf(error: Throwable): Option[String] =
    error match
      case a: AppError => a.failure.service.flatMap(HostNames.service)
      case _           => None

  /** A context for one run of the job. With `record` (a real run) the calls made through
    * `tools` are recorded for replays; a replay passes its own sandboxed tools instead.
    * `circuits`: the circuit breakers that learn from its HTTP calls (a real run only: a
    * replay passes none, docs/replay.md). */
  def make(job: Job, tools: Tools, recorder: Recorder, store: JobStore,
      circuits: Option[Circuits] = None, record: Boolean = true): UIO[JobContext] =
    for
      undos   <- Ref.make(List.empty[Undo])
      // Side effects are numbered per job, not per run: a run again goes on after the
      // numbers of the earlier runs, so their records (and undo states) are kept.
      last    <- store.sideEffects(job.id).map(_.map(_.seq).maxOption.getOrElse(0))
      counter <- Ref.make(last)
      saved   <- Ref.make(job.checkpoints)
      attempt <- Ref.make(0)
      flying  <- Ref.make(Option.empty[String])
      calls   <- ZIO.when(record)(CallLog.make(job, store, recorder, tools))
      used     = calls.fold(tools)(_.wrap(tools))
    yield JobContext(job, used, recorder, store, undos, counter, saved, attempt, circuits, flying,
      calls)
