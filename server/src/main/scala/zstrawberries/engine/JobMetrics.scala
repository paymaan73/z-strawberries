// ZIO metrics per queue: counters, a running gauge and a duration histogram.
package zstrawberries.engine

import zio.*
import zio.metrics.*
import zstrawberries.model.JobStatus

object JobMetrics:
  private val enqueued = Metric.counter("zstrawberries_jobs_enqueued_total")
  private val finished = Metric.counter("zstrawberries_jobs_finished_total")
  private val running  = Metric.gauge("zstrawberries_jobs_running")
  private val bytes    = Metric.gauge("zstrawberries_queue_waiting_bytes")
  private val retried  = Metric.counter("zstrawberries_jobs_retried_total")
  private val duration = Metric.histogram(
    "zstrawberries_job_duration_ms",
    MetricKeyType.Histogram.Boundaries.exponential(1.0, 2.0, 16) // 1 ms .. 32 s
  )

  def jobEnqueued(queue: String): UIO[Unit] = enqueued.tagged("queue", queue).increment
  def jobStarted(queue: String): UIO[Unit]  = running.tagged("queue", queue).increment
  def jobRetried(queue: String): UIO[Unit]  = retried.tagged("queue", queue).increment
  def waitingBytes(queue: String, used: Long): UIO[Unit] = bytes.tagged("queue", queue).set(used.toDouble)

  def jobFinished(queue: String, status: JobStatus, millis: Long): UIO[Unit] =
    for
      _ <- running.tagged("queue", queue).decrement
      _ <- finished.tagged("queue", queue).tagged("status", status.toString).increment
      _ <- duration.tagged("queue", queue).update(millis.toDouble)
    yield ()
