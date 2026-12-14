// Crash recovery: jobs left Enqueued, Running or Scheduled in the store come back on start.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object RecoverySpec extends ZIOSpecDefault:
  def job(id: String, status: JobStatus, runAt: Option[Long] = None): Job =
    Job(id, "q", "noop", Map.empty, None, status, 0, 0, None, runAt, None, None, None, 1, 1)

  def spec = suite("crash recovery")(
    test("enqueued, running and scheduled jobs are picked up again after a restart") {
      for
        store  <- InMemoryStore.make()
        now    <- Time.now
        // What a crashed server left behind:
        _      <- store.save(job("was-enqueued", JobStatus.Enqueued))
        _      <- store.save(job("was-running", JobStatus.Running))
        _      <- store.save(job("was-scheduled", JobStatus.Scheduled, Some(now + 200)))
        _      <- store.save(job("was-done", JobStatus.Succeeded))
        setup   = Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil)
        engine <- TestKit.engine(setup, store)
        ids     = List("was-enqueued", "was-running", "was-scheduled")
        _      <- ZIO.foreachDiscard(ids)(id => waitForStatus(engine, id, JobStatus.Succeeded))
        events <- store.timeline("was-running")
      yield assertTrue(events.head.kind == EventKind.Recovered)
    }
  ) @@ TestKit.aspects
