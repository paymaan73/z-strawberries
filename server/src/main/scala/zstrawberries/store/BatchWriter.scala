// Group commit: many writers, one fiber that writes them in batches (one fsync per batch).
package zstrawberries.store

import zio.*
import zio.stream.*

final class BatchWriter[A](queue: Queue[(A, Promise[Throwable, Unit])]):
  /** Puts an item in line. The promise completes when its batch is on disk. */
  def offer(item: A): UIO[Promise[Throwable, Unit]] =
    for
      done <- Promise.make[Throwable, Unit]
      _    <- queue.offer((item, done))
    yield done

  /** Puts an item in line and waits until it is on disk. */
  def write(item: A): Task[Unit] = offer(item).flatMap(_.await)

object BatchWriter:
  /**
   * Starts the writer fiber. It takes up to `maxBatch` items, or whatever arrived within
   * `maxWait`, calls `writeAll` once for the whole batch, then completes every promise.
   */
  def make[A](maxBatch: Int, maxWait: Duration)(
      writeAll: Chunk[A] => Task[Unit]
  ): URIO[Scope, BatchWriter[A]] =
    for
      queue <- Queue.bounded[(A, Promise[Throwable, Unit])](maxBatch * 64)
      _     <- ZStream
                 .fromQueue(queue)
                 .groupedWithin(maxBatch, maxWait)
                 .mapZIO { batch =>
                   writeAll(batch.map(_._1)).exit.flatMap { result =>
                     ZIO.foreachDiscard(batch)((_, done) => done.done(result))
                   }
                 }
                 .runDrain
                 .forkScoped
      // On shutdown, give the writer a moment to empty the queue first.
      waitUntilEmpty = (ZIO.sleep(10.millis) *> queue.isEmpty).repeatUntil(empty => empty)
      _     <- ZIO.addFinalizer(waitUntilEmpty.timeout(3.seconds) *> ZIO.sleep(50.millis))
    yield BatchWriter(queue)
