// Which jobs used the most CPU and memory: Scala handlers measured by the fiber supervisor,
// script workers by sampling their process, and the top lists built from both.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object UsageSpec extends ZIOSpecDefault:
  override val bootstrap = testEnvironment ++ ResourceUse.layer

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  // Burns `millis` of this thread's CPU time (not of wall time: on a busy machine a thread
  // gets less CPU than the time that passes, and the job would use less than asked).
  def burn(millis: Long): UIO[Unit] = ZIO.succeed {
    val threads = java.lang.management.ManagementFactory.getThreadMXBean
    val end     = threads.getCurrentThreadCpuTime + millis * 1000000
    var x       = 0L
    while threads.getCurrentThreadCpuTime < end do x += x * 31 + 7
    if x == 42 then println("unlikely")
  }

  // Allocates about `mb` megabytes in small pieces (the GC frees them again).
  def allocate(mb: Int): UIO[Unit] = ZIO.succeed {
    var keep = 0
    for _ <- 1 to mb * 16 do keep += Array.ofDim[Byte](64 * 1024).length
    if keep < 0 then println("unlikely")
  }

  val handlers = List(
    JobHandler("cpu", _ => burn(300)),
    JobHandler("memory", _ => allocate(200)),
    JobHandler("forks", _ => ZIO.foreachParDiscard(1 to 4)(_ => burn(100))),
    JobHandler("idle", _ => ZIO.sleep(50.millis))
  )

  def spec = suite("resource use")(
    test("each Scala job gets its own CPU and memory; the top lists sort them") {
      for
        e     <- engine(Setup(List(queue("q", partitions = 4)), handlers, Nil))
        cpu   <- enqueue(e, request("q", "cpu", "n" -> "1"))
        mem   <- enqueue(e, request("q", "memory", "n" -> "2"))
        forks <- enqueue(e, request("q", "forks", "n" -> "3"))
        idle  <- enqueue(e, request("q", "idle", "n" -> "4"))
        done  <- ZIO.foreach(List(cpu, mem, forks, idle))(j => waitForStatus(e, j.id, JobStatus.Succeeded))
        top   <- ResourceUse.top(e.store, e.running, 10, onlyRunning = false, queue = None)
        usage  = done.map(j => j.handler -> j.usage.getOrElse(JobUsage(0, 0))).toMap
      yield assertTrue(
        ResourceUse.measuresJvm,
        usage("cpu").cpuMillis >= 200,
        usage("forks").cpuMillis >= 200,           // the forked fibers count for their job
        usage("idle").cpuMillis < 100,
        usage("memory").allocatedBytes >= 150L * 1024 * 1024,
        usage("cpu").allocatedBytes < usage("memory").allocatedBytes / 4,
        top.cpu.map(_.handler).take(2).toSet == Set("cpu", "forks"),
        // Scala handlers are ranked by what they allocated, apart from script workers' memory.
        top.memory.isEmpty,
        top.allocated.head.handler == "memory",
        top.allocated.head.allocatedBytes == usage("memory").allocatedBytes,
        !top.cpu.exists(_.running)
      )
    },
    test("a running job shows what it used so far") {
      for
        gate <- Promise.make[Nothing, Unit]
        h     = JobHandler("busy", _ => burn(200) *> gate.await)
        e    <- engine(Setup(List(queue("q")), List(h), Nil))
        job  <- enqueue(e, request("q", "busy"))
        _    <- waitForStatus(e, job.id, JobStatus.Running)
        top  <- (ResourceUse.top(e.store, e.running, 5, onlyRunning = true, queue = Some("q"))
                  .filterOrFail(_.cpu.exists(_.cpuMillis >= 150))(RuntimeException("not yet")))
                  .retry(Schedule.spaced(50.millis) && Schedule.recurs(100)).withClock(Clock.ClockLive)
        _    <- gate.succeed(())
        done <- waitForStatus(e, job.id, JobStatus.Succeeded)
      yield assertTrue(
        top.running == 1,
        top.cpu.head.id == job.id,
        top.cpu.head.running,
        done.usage.exists(_.cpuMillis >= top.cpu.head.cpuMillis)
      )
    },
    test("a script worker's CPU and highest memory are written on its job") {
      for
        python <- ScriptRunner.version("python3").map(_.isDefined)
        result <- ZIO.when(python)(
                    for
                      store <- InMemoryStore.make()
                      e     <- engine(Setup(List(queue("q")), Nil, Nil), store, ScriptConfig(true, ScriptConfig.defaults))
                      _     <- ok(e.scripts.create(NewScriptWorker("crunch", ScriptLanguage.Python,
                                 "import time\nb = bytearray(120 * 1024 * 1024)\nfor i in range(0, len(b), 4096): b[i] = 1\n" +
                                 "t = time.time()\nx = 0\nwhile time.time() - t < 0.8: x += 1\ntime.sleep(0.5)\n",
                                 timeoutSeconds = 30)))
                      job   <- enqueue(e, request("q", "crunch"))
                      done  <- waitForStatus(e, job.id, JobStatus.Succeeded)
                      top   <- ResourceUse.top(e.store, e.running, 10, onlyRunning = false, queue = None)
                    yield (done.usage, top)
                  )
      yield assertTrue(result.forall((u, top) =>
        u.exists(x => x.peakRssBytes >= 100L * 1024 * 1024 && x.cpuMillis >= 300 && x.memoryBytes == x.peakRssBytes) &&
          top.memory.map(_.handler) == List("crunch") && top.allocated.isEmpty))
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
