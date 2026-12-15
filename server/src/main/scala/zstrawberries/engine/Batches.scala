// Batches: the jobs of one bulk enqueue followed as a whole. Nothing is stored for a batch
// itself; every job carries its batch, and a batch is what its jobs say. When jobs of a
// batch end, the batch is checked a moment later (once for many endings), and when all its
// jobs have ended its callback job is enqueued. The callback's idempotency key makes that
// happen once, also after a restart.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*
import zstrawberries.model.ApiError.*
import zstrawberries.store.JobStore

final class Batches(store: JobStore, jobs: Jobs, dirty: Ref[Set[String]]):
  /** Called for every job that ends or is deleted. */
  def changed(job: Job): UIO[Unit] = ZIO.foreachDiscard(job.batch)(b => dirty.update(_ + b.id))

  def list: UIO[List[BatchInfo]] =
    for
      all   <- store.list(None, None, Int.MaxValue)
      infos <- ZIO.foreach(all.filter(_.batch.isDefined).groupBy(_.batch.get.id).toList)((id, js) => infoOf(id, js))
    yield infos.sortBy(-_.createdAt)

  def get(id: String): IO[ApiError, BatchInfo] =
    store.list(None, None, Int.MaxValue).map(_.filter(_.batch.exists(_.id == id))).flatMap { js =>
      if js.isEmpty then ZIO.fail(NotFound(s"no batch with id $id")) else infoOf(id, js)
    }

  private def infoOf(id: String, js: List[Job]): UIO[BatchInfo] =
    val tag      = js.flatMap(_.batch).head
    val ended    = js.filter(_.status.isFinished)
    val ok       = ended.count(_.status == JobStatus.Succeeded)
    val done     = ended.size == js.size
    val first    = js.minBy(_.createdAt)
    store.byIdempotencyKey(Batches.callbackKey(id)).map { callback =>
      BatchInfo(
        id = id,
        name = tag.name,
        queue = first.queue,
        handler = first.handler,
        total = js.size,
        finished = ended.size,
        succeeded = ok,
        failed = ended.size - ok,
        counts = js.groupBy(_.status.toString).map((s, l) => s -> l.size),
        done = done,
        createdAt = first.createdAt,
        endedAt = Option.when(done)(ended.map(_.updatedAt).max),
        onComplete = tag.onComplete,
        callbackJobId = callback.map(_.id)
      )
    }

  /** Checks the batches whose jobs changed, every half second, for as long as the engine runs.
    * At the start every batch with a callback is checked once: it may have ended while the
    * server was down. */
  def watch: URIO[Scope, Unit] =
    for
      all <- store.list(None, None, Int.MaxValue)
      _   <- dirty.update(_ ++ all.flatMap(_.batch).filter(_.onComplete.isDefined).map(_.id))
      _   <- (check *> ZIO.sleep(500.millis)).forever.forkScoped
    yield ()

  private def check: UIO[Unit] =
    dirty.getAndSet(Set.empty).flatMap { ids =>
      ZIO.when(ids.nonEmpty)(
        store.list(None, None, Int.MaxValue).flatMap { all =>
          val byBatch = all.filter(_.batch.exists(b => ids(b.id))).groupBy(_.batch.get.id)
          ZIO.foreachDiscard(byBatch.toList)((id, js) => ZIO.when(js.forall(_.status.isFinished))(complete(id, js)))
        }
      ).unit
    }

  private def complete(id: String, js: List[Job]): UIO[Unit] =
    ZIO.foreachDiscard(js.flatMap(_.batch).headOption.flatMap(_.onComplete)) { cb =>
      val ok  = js.count(_.status == JobStatus.Succeeded)
      val req = EnqueueRequest(cb.queue, cb.handler,
        cb.payload ++ Map("batch_id" -> id, "batch_total" -> js.size.toString,
          "batch_succeeded" -> ok.toString, "batch_failed" -> (js.size - ok).toString),
        idempotencyKey = Some(Batches.callbackKey(id)))
      jobs.enqueue(req).foldZIO(
        e => ZIO.logWarning(s"batch $id is done, but its callback could not be enqueued: ${e.message}"),
        j => ZIO.logInfo(s"batch $id is done: enqueued ${cb.handler} in ${cb.queue} (job ${j.id})")
      )
    }

object Batches:
  def callbackKey(id: String): String = s"batch:$id:done"

  def make(store: JobStore, jobs: Jobs, completions: Completions): URIO[Scope, Batches] =
    for
      dirty   <- Ref.make(Set.empty[String])
      batches  = Batches(store, jobs, dirty)
      _       <- completions.onEnd(batches.changed)
      _       <- batches.watch
    yield batches
