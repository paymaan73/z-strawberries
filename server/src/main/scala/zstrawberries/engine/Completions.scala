// One Promise per watched job, completed when the job ends. Flows use it to wait for children.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

final class Completions(ref: Ref[Map[String, Promise[String, Unit]]], listeners: Ref[List[Job => UIO[Unit]]]):
  /** `f` sees every job that ends (or is deleted); batches follow their jobs with it. */
  def onEnd(f: Job => UIO[Unit]): UIO[Unit] = listeners.update(_ :+ f)

  /** Tells the listeners about a job that changed without ending (deleted, for example). */
  def touched(job: Job): UIO[Unit] = listeners.get.flatMap(ZIO.foreachDiscard(_)(_(job)))

  /** The promise for this job (made on first call). Fails with a reason if the job fails. */
  def watch(id: String): UIO[Promise[String, Unit]] =
    for
      fresh   <- Promise.make[String, Unit]
      promise <- ref.modify { all =>
                   all.get(id) match
                     case Some(old) => (old, all)
                     case None      => (fresh, all + (id -> fresh))
                 }
    yield promise

  /** Called when a job reaches a final status. Only watched jobs have a promise. */
  def finished(job: Job): UIO[Unit] =
    touched(job) *> ref.modify(all => (all.get(job.id), all - job.id)).flatMap {
      case None                                         => ZIO.unit
      case Some(p) if job.status == JobStatus.Succeeded => p.succeed(()).unit
      case Some(p)                                      =>
        p.fail(s"${job.id} ${job.status}${job.error.fold("")(e => s": $e")}").unit
    }

object Completions:
  def make: UIO[Completions] =
    Ref.make(Map.empty[String, Promise[String, Unit]]).zipWith(Ref.make(List.empty[Job => UIO[Unit]]))(Completions(_, _))
