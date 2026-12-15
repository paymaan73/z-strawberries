// How much CPU and memory each job used, so the jobs that cost most can be found.
//
// Jobs written in Scala share the server's JVM, so the operating system can not tell their
// costs apart. A ZIO Supervisor can: every time a fiber of a job starts running on a thread
// it reads that thread's CPU time and allocated bytes, and when the fiber leaves the thread
// it adds the difference to the job. A fiber belongs to a job when it runs inside
// `ResourceUse.forJob` (the forks it makes belong to the same job).
//
// Script workers are separate processes: their CPU time and resident memory (with the
// programs they start) are sampled while they run, and the highest memory is kept.
package zstrawberries.engine

import java.lang.management.ManagementFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import zio.*
import zstrawberries.model.{Job, JobUsage, JobUsageRow, TopUsage}
import zstrawberries.store.JobStore

object ResourceUse:
  /** The job the current fiber works for. */
  val currentJob: FiberRef[Option[String]] =
    Unsafe.unsafe(implicit u => FiberRef.unsafe.make(Option.empty[String]))

  /** Runs the effect (and the fibers it forks) as work of this job. */
  def forJob[R, E, A](jobId: String)(effect: ZIO[R, E, A]): ZIO[R, E, A] =
    ZIO.succeed(jobs.computeIfAbsent(jobId, _ => Counters())) *> currentJob.locally(Some(jobId))(effect)

  // ---- the counters --------------------------------------------------------------------

  private final class Counters:
    val cpuNanos       = AtomicLong(0)
    val allocatedBytes = AtomicLong(0)
    val processCpu     = AtomicLong(0) // script process CPU, the latest total in nanos
    val peakRssBytes   = AtomicLong(0)
    def usage: JobUsage =
      JobUsage((cpuNanos.get + processCpu.get) / 1000000, allocatedBytes.get, peakRssBytes.get)

  private val jobs = ConcurrentHashMap[String, Counters]()

  /** The usage so far of the jobs being measured now. */
  def live: Map[String, JobUsage] = jobs.asScala.view.mapValues(_.usage).toMap

  /** Ends the measuring of a job and returns what it used (None if nothing was seen). */
  def finish(jobId: String): UIO[Option[JobUsage]] =
    ZIO.succeed(Option(jobs.remove(jobId)).map(_.usage).filter(_.nonEmpty))

  /** A script process of the job: its CPU so far and its resident memory now. */
  def process(jobId: String, cpuNanos: Long, rssBytes: Long): UIO[Unit] =
    ZIO.succeed {
      val c = jobs.get(jobId) // null once the job has finished
      if c != null then
        c.processCpu.accumulateAndGet(cpuNanos, math.max)
        c.peakRssBytes.accumulateAndGet(rssBytes, math.max)
        ()
    }

  // ---- the supervisor ------------------------------------------------------------------

  private val threads: Option[com.sun.management.ThreadMXBean] =
    ManagementFactory.getThreadMXBean match
      case bean: com.sun.management.ThreadMXBean
          if bean.isCurrentThreadCpuTimeSupported && bean.isThreadAllocatedMemorySupported =>
        scala.util.Try {
          bean.setThreadCpuTimeEnabled(true)
          bean.setThreadAllocatedMemoryEnabled(true)
        }.toOption.map(_ => bean)
      case _ => None

  /** False on a JVM that can not measure threads; then only script workers are measured. */
  def measuresJvm: Boolean = threads.isDefined

  // Which job each live fiber works for, and what its thread had used when it started on it.
  private val owner = ConcurrentHashMap[FiberId, String]()
  private final class Mark(val job: String, val cpu: Long, val allocated: Long)
  private val marks = ConcurrentHashMap[FiberId, Mark]()

  val supervisor: Supervisor[Unit] = new Supervisor[Unit]:
    def value(implicit trace: Trace): UIO[Unit] = ZIO.unit

    def onStart[R, E, A](environment: ZEnvironment[R], effect: ZIO[R, E, A],
        parent: Option[Fiber.Runtime[Any, Any]], fiber: Fiber.Runtime[E, A])(implicit unsafe: Unsafe): Unit =
      fiber.unsafe.getFiberRefs().getOrDefault(currentJob).foreach(job => owner.put(fiber.id, job))

    override def onResume[E, A](fiber: Fiber.Runtime[E, A])(implicit unsafe: Unsafe): Unit =
      threads.foreach { bean =>
        // A fiber can enter a job after it started (forJob in a running fiber): look again.
        val job = Option(owner.get(fiber.id))
          .orElse(fiber.unsafe.getFiberRefs().getOrDefault(currentJob).map { j => owner.put(fiber.id, j); j })
        job.foreach(j =>
          marks.put(fiber.id, Mark(j, bean.getCurrentThreadCpuTime, bean.getCurrentThreadAllocatedBytes)))
      }

    override def onSuspend[E, A](fiber: Fiber.Runtime[E, A])(implicit unsafe: Unsafe): Unit =
      threads.foreach { bean =>
        val mark = marks.remove(fiber.id)
        if mark != null then
          val c = jobs.get(mark.job) // onEnd comes before the last onSuspend: use the mark's job
          if c != null then
            c.cpuNanos.addAndGet((bean.getCurrentThreadCpuTime - mark.cpu).max(0))
            c.allocatedBytes.addAndGet((bean.getCurrentThreadAllocatedBytes - mark.allocated).max(0))
            ()
      }

    def onEnd[R, E, A](value: Exit[E, A], fiber: Fiber.Runtime[E, A])(implicit unsafe: Unsafe): Unit =
      owner.remove(fiber.id)
      ()

  // ---- the top lists ------------------------------------------------------------------

  /** The `limit` jobs that used the most CPU and the most memory: the running jobs of this
    * engine (numbers so far) and, unless `onlyRunning`, the ended jobs it keeps. */
  def top(store: JobStore, running: RunningJobs, limit: Int, onlyRunning: Boolean,
      queue: Option[String]): UIO[TopUsage] =
    for
      ids    <- running.ids(queue)
      now     = live
      alive  <- ZIO.foreach(ids)(id => store.get(id).map(_.map(j => row(j, now.get(id), true))))
      ended  <- if onlyRunning then ZIO.succeed(Nil)
                else store.list(queue, None, Int.MaxValue).map(_.filterNot(j => ids.contains(j.id))
                       .flatMap(j => j.usage.map(u => row(j, Some(u), false))))
      rows    = alive.flatten.filter(r => r.cpuMillis > 0 || r.memoryBytes > 0) ++ ended
      n       = limit.max(1).min(1000)
    yield TopUsage(
      cpu = rows.filter(_.cpuMillis > 0).sortBy(r => -r.cpuMillis).take(n),
      // Two measures, two lists: memory a script's process held at its peak, and bytes a
      // Scala handler allocated (freed again by the GC, so it grows with run time).
      memory = rows.filter(_.peakRssBytes > 0).sortBy(r => -r.peakRssBytes).take(n),
      allocated = rows.filter(r => r.peakRssBytes == 0 && r.allocatedBytes > 0).sortBy(r => -r.allocatedBytes).take(n),
      running = ids.size,
      measured = rows.size,
      jvmMeasured = measuresJvm
    )

  private def row(job: Job, usage: Option[JobUsage], isRunning: Boolean): JobUsageRow =
    val u = usage.getOrElse(JobUsage(0, 0))
    JobUsageRow(job.id, job.queue, job.handler, job.status, isRunning, u.cpuMillis, u.allocatedBytes,
      u.peakRssBytes, u.memoryBytes, job.updatedAt)

  /** Adds the supervisor to the runtime; part of the server's bootstrap layer. */
  val layer: ZLayer[Any, Nothing, Unit] = Runtime.addSupervisor(supervisor)
