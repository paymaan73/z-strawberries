// ZIO metrics, labelled by project, queue and node: job counters, a running gauge and a
// duration histogram, plus the saturation gauges (lanes, busy lanes, waiting, oldest wait,
// paused) that QueueManager samples every few seconds, and the leases of pull workers.
package zstrawberries.engine

import zio.*
import zio.metrics.*
import zstrawberries.model.{CircuitState, JobStatus}

object JobMetrics:
  /** Which engine a series belongs to: the project, and the node that runs it. */
  final case class Labels(project: String, node: String)

  private val enqueued = Metric.counter("zstrawberries_jobs_enqueued_total")
  private val finished = Metric.counter("zstrawberries_jobs_finished_total")
  private val running  = Metric.gauge("zstrawberries_jobs_running")
  private val bytes    = Metric.gauge("zstrawberries_queue_waiting_bytes")
  private val retried  = Metric.counter("zstrawberries_jobs_retried_total")
  private val duration = Metric.histogram(
    "zstrawberries_job_duration_ms",
    MetricKeyType.Histogram.Boundaries.exponential(1.0, 2.0, 16) // 1 ms .. 32 s
  )

  // Saturation, set by QueueManager.sample.
  val workers        = Metric.gauge("zstrawberries_queue_workers")
  val busyWorkers    = Metric.gauge("zstrawberries_queue_busy_workers")
  val waiting        = Metric.gauge("zstrawberries_queue_waiting")
  val oldestWait     = Metric.gauge("zstrawberries_queue_oldest_wait_seconds")
  val held           = Metric.gauge("zstrawberries_queue_held")
  val paused         = Metric.gauge("zstrawberries_queue_paused")
  val saturatedFor   = Metric.gauge("zstrawberries_queue_saturated_seconds")
  val projectLeader  = Metric.gauge("zstrawberries_project_leader")

  // Stuck and killed jobs (see StuckWatch and Runner).
  val stuck            = Metric.gauge("zstrawberries_jobs_stuck")
  private val stuckAll = Metric.counter("zstrawberries_jobs_stuck_total")
  private val killedAll = Metric.counter("zstrawberries_jobs_killed_total")
  private val zombies  = Metric.gauge("zstrawberries_zombie_fibers")

  // Replays (docs/replay.md): counted apart, never as jobs started, finished or retried.
  private val replays = Metric.counter("zstrawberries_replays_total")

  def replayed(l: Labels, queue: String, status: String): UIO[Unit] =
    q(replays, l, queue).tagged("status", status).increment

  def stuckFound(l: Labels, queue: String): UIO[Unit] = q(stuckAll, l, queue).increment
  def killed(l: Labels, queue: String, code: String): UIO[Unit] =
    q(killedAll, l, queue).tagged("code", code).increment

  /** Fibers of killed jobs that have not ended yet. */
  def zombieStarted(l: Labels): UIO[Unit] =
    zombies.tagged("project", l.project).tagged("node", l.node).increment
  def zombieEnded(l: Labels): UIO[Unit] =
    zombies.tagged("project", l.project).tagged("node", l.node).decrement

  /** 1 while this node runs the project's engine, 0 after it stopped. */
  def leading(l: Labels, on: Boolean): UIO[Unit] =
    projectLeader.tagged("project", l.project).tagged("node", l.node).set(if on then 1.0 else 0.0)

  private def q[T, In, Out](m: Metric[T, In, Out], l: Labels, queue: String): Metric[T, In, Out] =
    m.tagged("project", l.project).tagged("queue", queue).tagged("node", l.node)

  def jobEnqueued(l: Labels, queue: String): UIO[Unit] = q(enqueued, l, queue).increment
  def jobStarted(l: Labels, queue: String): UIO[Unit]  = q(running, l, queue).increment
  def jobRetried(l: Labels, queue: String): UIO[Unit]  = q(retried, l, queue).increment
  def waitingBytes(l: Labels, queue: String, used: Long): UIO[Unit] =
    q(bytes, l, queue).set(used.toDouble)

  def jobFinished(l: Labels, queue: String, status: JobStatus, millis: Long): UIO[Unit] =
    for
      _ <- q(running, l, queue).decrement
      _ <- q(finished, l, queue).tagged("status", status.toString).increment
      _ <- q(duration, l, queue).update(millis.toDouble)
    yield ()

  // Circuit breakers per downstream host (see Circuits).
  private val circuitStateGauge = Metric.gauge("zstrawberries_circuit_state")
  private val circuitTrips      = Metric.counter("zstrawberries_circuit_trips_total")
  private val circuitHeldGauge  = Metric.gauge("zstrawberries_circuit_held_jobs")

  private def project[T, In, Out](m: Metric[T, In, Out], l: Labels): Metric[T, In, Out] =
    m.tagged("project", l.project).tagged("node", l.node)

  /** 0 closed, 1 half-open, 2 open. */
  def circuitState(l: Labels, host: String, state: CircuitState): UIO[Unit] =
    val value = state match
      case CircuitState.Closed   => 0.0
      case CircuitState.HalfOpen => 1.0
      case CircuitState.Open     => 2.0
    project(circuitStateGauge, l).tagged("host", host).set(value)

  def circuitTripped(l: Labels, host: String): UIO[Unit] =
    project(circuitTrips, l).tagged("host", host).increment

  def circuitHeld(l: Labels, jobs: Int): UIO[Unit] = project(circuitHeldGauge, l).set(jobs.toDouble)

  /** A held job leaves its worker: it no longer runs, and has not finished either. */
  def jobHeld(l: Labels, queue: String): UIO[Unit] = q(running, l, queue).decrement

  // Pull workers (docs/workers.md): jobs leased now and in all, expired leases, and the
  // workers that called lately.
  private val leasedNow     = Metric.gauge("zstrawberries_jobs_leased")
  private val leasesAll     = Metric.counter("zstrawberries_leases_total")
  private val leaseExpiries = Metric.counter("zstrawberries_lease_expired_total")
  private val pullWorkerGauge = Metric.gauge("zstrawberries_pull_workers")

  /** A lease starts (`on`) or ends. */
  def leased(l: Labels, queue: String, on: Boolean): UIO[Unit] =
    if on then q(leasedNow, l, queue).increment *> q(leasesAll, l, queue).increment
    else q(leasedNow, l, queue).decrement

  def leaseExpired(l: Labels, queue: String): UIO[Unit] = q(leaseExpiries, l, queue).increment

  def pullWorkers(l: Labels, connected: Int): UIO[Unit] =
    project(pullWorkerGauge, l).set(connected.toDouble)

  /** A queue gauge of one engine. */
  def gauge(m: Metric.Gauge[Double], l: Labels, queue: String, value: Double): UIO[Unit] =
    q(m, l, queue).set(value)
