// What this server uses: CPU, memory, threads, garbage collection and disk, from the JVM's
// management beans. A fiber takes a reading every 5 s and keeps the last 10 minutes, so
// the dashboard can draw charts as soon as it opens.
package zstrawberries.api

import java.io.File
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*
import zio.*
import zstrawberries.model.{ResourceSample, SystemInfo}

final class SystemMonitor private (mode: UIO[String], dataDir: String, history: Ref[Vector[ResourceSample]]):
  import SystemMonitor.*

  def info: UIO[SystemInfo] =
    for
      now     <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      current <- ZIO.succeed(sample(now))
      past    <- history.get
      label   <- mode
      bytes   <- ZIO.attemptBlocking(sizeOf(Path.of(dataDir))).orElseSucceed(0L)
    yield
      val heap  = memory.getHeapMemoryUsage
      val gcs   = ManagementFactory.getGarbageCollectorMXBeans.asScala.toList
      val disk  = File(dataDir).getAbsoluteFile
      SystemInfo(
        version = ApiDocs.version,
        mode = label,
        host = hostName,
        pid = ProcessHandle.current.pid,
        startedAt = runtime.getStartTime,
        now = now,
        java = s"${java.lang.System.getProperty("java.vm.name")} ${java.lang.System.getProperty("java.version")}",
        os = s"${os.getName} ${os.getVersion} (${os.getArch})",
        cpus = os.getAvailableProcessors,
        loadAverage = os.getSystemLoadAverage,
        heapUsed = heap.getUsed,
        heapCommitted = heap.getCommitted,
        heapMax = heap.getMax,
        nonHeapUsed = memory.getNonHeapMemoryUsage.getUsed,
        memoryTotal = os.getTotalMemorySize,
        memoryFree = os.getFreeMemorySize,
        threads = threadBean.getThreadCount,
        peakThreads = threadBean.getPeakThreadCount,
        gcCount = gcs.map(_.getCollectionCount.max(0L)).sum,
        gcMillis = gcs.map(_.getCollectionTime.max(0L)).sum,
        dataDir = disk.getPath,
        dataBytes = bytes,
        diskFree = disk.getUsableSpace,
        diskTotal = disk.getTotalSpace,
        current = current,
        history = (past :+ current).toList
      )

  /** The cheap part of `info` (no walk over the data dir), for the cluster view. */
  def load: UIO[SystemMonitor.Load] =
    ZIO.succeed(SystemMonitor.Load(share(os.getProcessCpuLoad), memory.getHeapMemoryUsage.getUsed,
      memory.getHeapMemoryUsage.getMax, runtime.getStartTime))

  private def record: UIO[Unit] =
    Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      .flatMap(now => history.update(h => (h :+ sample(now)).takeRight(keep)))

object SystemMonitor:
  /** This process's CPU (share of all cores), heap and start time. */
  final case class Load(cpu: Double, heapUsed: Long, heapMax: Long, startedAt: Long)

  private val every = 5.seconds
  private val keep  = 120 // 10 minutes

  private val os         = ManagementFactory.getOperatingSystemMXBean.asInstanceOf[com.sun.management.OperatingSystemMXBean]
  private val memory     = ManagementFactory.getMemoryMXBean
  private val threadBean = ManagementFactory.getThreadMXBean
  private val runtime    = ManagementFactory.getRuntimeMXBean
  // HOSTNAME first: in a container it is the container's (or the pod's) name.
  private lazy val hostName =
    sys.env.get("HOSTNAME").map(_.trim).filter(_.nonEmpty)
      .getOrElse(scala.util.Try(InetAddress.getLocalHost.getHostName).getOrElse("unknown"))

  private def share(value: Double): Double = if value.isNaN || value < 0 then 0.0 else value

  private def sample(now: Long): ResourceSample =
    ResourceSample(now, share(os.getProcessCpuLoad), share(os.getCpuLoad),
      memory.getHeapMemoryUsage.getUsed, threadBean.getThreadCount)

  private def sizeOf(dir: Path): Long =
    if !Files.isDirectory(dir) then 0L
    else
      val files = Files.walk(dir)
      try files.iterator.asScala.filter(Files.isRegularFile(_)).map(Files.size).sum
      finally files.close()

  /** Starts the reading fiber; it stops with the scope. */
  def make(mode: UIO[String], dataDir: String): URIO[Scope, SystemMonitor] =
    for
      history <- Ref.make(Vector.empty[ResourceSample])
      monitor  = SystemMonitor(mode, dataDir, history)
      _       <- monitor.record.repeat(Schedule.spaced(every)).forkScoped
    yield monitor
