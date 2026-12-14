// Scheduled and recurring jobs, tested with TestClock: we move time instead of waiting.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object ScheduleSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil)

  def status(engine: Engine, id: String) = engine.store.get(id).map(_.map(_.status))

  def spec = suite("schedule")(
    test("a job with delaySeconds = 60 runs only after 60 seconds") {
      for
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("q", "noop").copy(delaySeconds = Some(60)))
        _      <- TestClock.adjust(59.seconds)
        before <- status(engine, job.id)
        _      <- TestClock.adjust(2.seconds)
        after  <- waitForStatus(engine, job.id, JobStatus.Succeeded)
      yield assertTrue(job.status == JobStatus.Scheduled, before.contains(JobStatus.Scheduled))
    },
    test("a recurring job (every 10 s) enqueues one run per period") {
      for
        engine   <- TestKit.engine(setup)
        template <- enqueue(engine, request("q", "noop").copy(everySeconds = Some(10)))
        _        <- TestClock.adjust(10.seconds)
        _        <- engine.store.children(template.id).repeatUntil(_.size == 1)
        _        <- TestClock.adjust(10.seconds)
        runs     <- engine.store.children(template.id).repeatUntil(_.size == 2)
        _        <- ZIO.foreachDiscard(runs)(r => waitForStatus(engine, r.id, JobStatus.Succeeded))
        again    <- status(engine, template.id)
      yield assertTrue(runs.size == 2, again.contains(JobStatus.Scheduled))
    },
    test("a bad cron expression is refused") {
      for
        engine <- TestKit.engine(setup)
        answer <- engine.jobs.enqueue(request("q", "noop").copy(cron = Some("every day"))).either
      yield assertTrue(answer.left.exists(_.isInstanceOf[ApiError.BadRequest]))
    }
  ) @@ TestAspect.withLiveRandom @@ TestAspect.silentLogging @@ TestAspect.timeout(60.seconds)
