// Group commit: many writers, one fiber that writes them in batches (one fsync per batch).
package zstrawberries.store

import java.util.concurrent.atomic.AtomicInteger
import zio.*
import zio.metrics.*
import zio.stream.*

final class BatchWriter[A](queue: Queue[(A, Promise[Throwable, Unit])], waiting: AtomicInteger, val capacity: Int):
  /** Puts an item in line. The promise completes when its batch is on disk. When the line
    * is full this waits for room (the fiber is suspended, no thread is blocked). */
  def offer(item: A): UIO[Promise[Throwable, Unit]] =
    for
      done <- Promise.make[Throwable, Unit]
      _    <- ZIO.succeed(waiting.incrementAndGet())
      _    <- queue.offer((item, done))
    yield done

  /** Puts an item in line and waits until it is on disk. */
  def write(item: A): Task[Unit] = offer(item).flatMap(_.await)

  /** Items offered and not on disk yet, counting the ones still waiting for room. */
  def pending: Int = waiting.get

  /** True when the line is full: a new item would have to wait for a batch to be written.
    * The API answers 503 to new jobs then, so a slow disk does not pile up requests. */
  def full: Boolean = waiting.get >= capacity

object BatchWriter:
  private val fsyncMillis = Metric.histogram(
    "zstrawberries_store_fsync_ms",
    MetricKeyType.Histogram.Boundaries.exponential(0.125, 2.0, 16) // 0.125 ms .. 4 s
  )
  private val batchSize = Metric.histogram(
    "zstrawberries_store_batch_size",
    MetricKeyType.Histogram.Boundaries.exponential(1.0, 2.0, 14) // 1 .. 8192 changes
  )
  private val pendingGauge = Metric.gauge("zstrawberries_store_pending_writes")

  /**
   * Starts the writer fiber. It takes up to `maxBatch` items, or whatever arrived within
   * `maxWait`, calls `writeAll` once for the whole batch, then completes every promise.
   * The line holds `maxBatch * 64` items.
   */
  def make[A](maxBatch: Int, maxWait: Duration)(
      writeAll: Chunk[A] => Task[Unit]
  ): URIO[Scope, BatchWriter[A]] =
    val capacity = maxBatch * 64
    val waiting  = AtomicInteger(0)
    for
      queue <- Queue.bounded[(A, Promise[Throwable, Unit])](capacity)
      _     <- ZStream
                 .fromQueue(queue)
                 .groupedWithin(maxBatch, maxWait)
                 .mapZIO { batch =>
                   for
                     start  <- Clock.nanoTime
                     result <- writeAll(batch.map(_._1)).exit
                     end    <- Clock.nanoTime
                     _      <- fsyncMillis.update((end - start) / 1e6)
                     _      <- batchSize.update(batch.size.toDouble)
                     left   <- ZIO.succeed(waiting.addAndGet(-batch.size))
                     _      <- pendingGauge.set(left.toDouble)
                     _      <- ZIO.foreachDiscard(batch)((_, done) => done.done(result))
                   yield ()
                 }
                 .runDrain
                 .forkScoped
      // On shutdown, give the writer a moment to empty the queue first.
      waitUntilEmpty = (ZIO.sleep(10.millis) *> queue.isEmpty).repeatUntil(empty => empty)
      _     <- ZIO.addFinalizer(waitUntilEmpty.timeout(3.seconds) *> ZIO.sleep(50.millis))
    yield BatchWriter(queue, waiting, capacity)
