// Given to every handler: the job, plus tracked side effects (with undo), logs and progress.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.store.JobStore

/** How to undo one side effect that worked. */
final case class Undo(effect: SideEffect, run: Task[Unit])

final class JobContext(
    val job: Job,
    val tools: Tools,
    recorder: Recorder,
    store: JobStore,
    undos: Ref[List[Undo]], // newest first: a stack
    counter: Ref[Int]
):
  /** An HTTP call with its undo (`undo` gets the call's result, e.g. a charge id). */
  def http[A](name: String)(call: Task[A])(undo: A => Task[Unit]): Task[A] =
    track("http", name, call, undo)

  /** A database query with its undo. */
  def sql[A](name: String)(query: Task[A])(undo: A => Task[Unit]): Task[A] =
    track("sql", name, query, undo)

  def log(message: String): UIO[Unit] = recorder.event(job.id, EventKind.Log, message)

  def progress(percent: Int): UIO[Unit] =
    store.get(job.id).flatMap(ZIO.foreachDiscard(_)(j => store.update(j.copy(progress = percent))))
      *> recorder.event(job.id, EventKind.Progress, s"$percent%")

  /** A payload value; fails with a clear message if it is missing. */
  def param(key: String): Task[String] =
    ZIO.fromOption(job.payload.get(key)).orElseFail(RuntimeException(s"payload needs '$key'"))

  def paramOr(key: String, default: String): String = job.payload.getOrElse(key, default)

  // Record the start, run the call, record the result, and push the undo on the stack.
  private def track[A](kind: String, name: String, call: Task[A], undo: A => Task[Unit]) =
    for
      seq    <- counter.updateAndGet(_ + 1)
      start  <- Time.now
      _      <- recorder.event(job.id, EventKind.SideEffectStarted, s"#$seq $kind $name")
      result <- call.exit
      end    <- Time.now
      effect  = SideEffect(job.id, seq, kind, name, start, end - start, result.isSuccess,
                  result.causeOption.map(_.squash.getMessage), UndoStatus.NotNeeded)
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

  /** Runs every undo, newest first (Saga style), and records how each one went. */
  def revert: UIO[Unit] =
    for
      stack <- undos.getAndSet(Nil)
      _     <- ZIO.when(stack.nonEmpty)(
                 recorder.event(job.id, EventKind.Reverted,
                   s"reverting ${stack.size} side effects, newest first")
               )
      _     <- ZIO.foreachDiscard(stack) { undo =>
                 undo.run.exit.flatMap { exit =>
                   val status = if exit.isSuccess then UndoStatus.Undone else UndoStatus.UndoFailed
                   store.saveSideEffect(undo.effect.copy(undo = status)) *>
                     recorder.event(job.id, EventKind.Reverted,
                       s"undo #${undo.effect.seq} ${undo.effect.name}: $status")
                 }
               }
    yield ()

object JobContext:
  def make(job: Job, tools: Tools, recorder: Recorder, store: JobStore): UIO[JobContext] =
    for
      undos   <- Ref.make(List.empty[Undo])
      counter <- Ref.make(0)
    yield JobContext(job, tools, recorder, store, undos, counter)
