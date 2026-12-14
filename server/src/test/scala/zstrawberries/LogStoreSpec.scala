// The append-only log store: state survives a restart, compaction keeps it small,
// retention forgets old finished jobs, and a half-written last line is skipped.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.test.*
import zstrawberries.model.*
import zstrawberries.store.*

object LogStoreSpec extends ZIOSpecDefault:
  def job(n: Int, status: JobStatus = JobStatus.Enqueued): Job =
    Job(s"job-$n", "q", "noop", Map("n" -> n.toString), None, status, 0, 0, None, None, None,
      None, None, n.toLong, n.toLong)

  val tempDir: Task[Path] = ZIO.attempt(Files.createTempDirectory("zstrawberries-test"))

  def config(dir: Path) = LogStoreConfig.default(dir.toString)

  def files(dir: Path): Task[List[String]] =
    ZIO.attempt(dir.toFile.list.toList.sorted)

  def spec = suite("log store")(
    test("a new store on the same dir gets back jobs, timelines and side effects") {
      for
        dir <- tempDir
        _   <- ZIO.scoped(LogStore.make(config(dir)).flatMap { store =>
                 for
                   _ <- ZIO.foreachParDiscard(1 to 100)(n => store.save(job(n)))
                   _ <- store.update(job(7, JobStatus.Succeeded))
                   _ <- store.addEvent(TimelineEvent("job-7", 5, EventKind.Succeeded, "done"))
                   _ <- store.saveSideEffect(
                          SideEffect("job-7", 1, "sql", "insert", 1, 2, true, None,
                            UndoStatus.Pending)
                        )
                   _ <- store.delete("job-9")
                 yield ()
               })
        // "Restart": a brand new store that only has the files.
        again <- ZIO.scoped(LogStore.make(config(dir)).flatMap { store =>
                   for
                     all     <- store.list(None, None, 1000)
                     seven   <- store.get("job-7")
                     events  <- store.timeline("job-7")
                     effects <- store.sideEffects("job-7")
                   yield (all.size, seven.map(_.status), events.size, effects.size)
                 })
      yield assertTrue(again == (99, Some(JobStatus.Succeeded), 1, 1))
    },
    test("compaction writes a snapshot and deletes old segments; replay still works") {
      for
        dir    <- tempDir
        small   = config(dir).copy(segmentBytes = 4000, compactAfter = 2)
        _      <- ZIO.scoped(LogStore.make(small).flatMap { store =>
                    ZIO.foreachDiscard(1 to 300)(n => store.save(job(n)))
                  })
        names  <- files(dir)
        count  <- ZIO.scoped(LogStore.make(small).flatMap(_.list(None, None, 1000).map(_.size)))
      yield assertTrue(
        names.exists(_.startsWith("snapshot-")),
        names.count(_.startsWith("segment-")) <= 3, // old segments are gone
        count == 300
      )
    },
    test("retention: only the newest finished jobs are kept") {
      for
        dir   <- tempDir
        keep5  = config(dir).copy(keepFinished = 5)
        _     <- ZIO.scoped(LogStore.make(keep5).flatMap { store =>
                   ZIO.foreachDiscard(1 to 20)(n => store.save(job(n, JobStatus.Succeeded))) *>
                     store.save(job(21)) // still waiting: never forgotten
                 })
        left  <- ZIO.scoped(LogStore.make(keep5).flatMap(_.list(None, None, 100)))
      yield assertTrue(left.map(_.id).sorted == List(16, 17, 18, 19, 20, 21).map(n => s"job-$n"))
    },
    test("a half-written last line (crash during a write) is skipped") {
      for
        dir   <- tempDir
        _     <- ZIO.scoped(LogStore.make(config(dir)).flatMap(_.save(job(1))))
        last  <- files(dir).map(_.filter(_.startsWith("segment-")).last)
        _     <- ZIO.attempt(Files.writeString(dir.resolve(last), """{"JobSaved":{"job":{"id""",
                   java.nio.file.StandardOpenOption.APPEND))
        jobs  <- ZIO.scoped(LogStore.make(config(dir)).flatMap(_.list(None, None, 10)))
      yield assertTrue(jobs.map(_.id) == List("job-1"))
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.silentLogging @@ TestAspect.timeout(60.seconds)
