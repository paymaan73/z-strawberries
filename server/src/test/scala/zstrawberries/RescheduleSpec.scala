// Time zones for scheduled jobs, and rescheduling. TestClock starts at 1970-01-01 00:00 UTC.
package zstrawberries

import java.time.{LocalDateTime, ZoneId}
import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*

object RescheduleSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil)

  def millis(local: String, zone: String): Long =
    LocalDateTime.parse(local).atZone(ZoneId.of(zone)).toInstant.toEpochMilli

  def error[A](io: IO[ApiError, A]): UIO[ApiError] = io.flip.orElseSucceed(ApiError.BadRequest("none"))

  def spec = suite("time zones and reschedule")(
    test("cron runs at the wall-clock time of its time zone") {
      for
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("q", "noop").copy(cron = Some("0 9 * * *"), timeZone = Some("Asia/Tehran")))
      yield assertTrue(job.runAt.contains(millis("1970-01-01T09:00", "Asia/Tehran")), job.timeZone.contains("Asia/Tehran"))
    },
    test("runAtLocal is read in the given time zone") {
      for
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("q", "noop").copy(runAtLocal = Some("1970-01-02 08:30"), timeZone = Some("America/New_York")))
      yield assertTrue(job.runAt.contains(millis("1970-01-02T08:30", "America/New_York")), job.status == JobStatus.Scheduled)
    },
    test("a scheduled job can be moved, made recurring, and run now") {
      for
        engine  <- TestKit.engine(setup)
        job     <- enqueue(engine, request("q", "noop").copy(delaySeconds = Some(3600)))
        later   <- engine.jobs.reschedule(job.id, RescheduleRequest(runAtLocal = Some("1970-01-03T10:00"), timeZone = Some("Europe/Berlin")))
        cron    <- engine.jobs.reschedule(job.id, RescheduleRequest(cron = Some("30 6 * * *"), timeZone = Some("Asia/Tokyo")))
        _       <- engine.jobs.reschedule(job.id, RescheduleRequest(delaySeconds = Some(3600)))
        _       <- TestClock.adjust(1.minute)
        still   <- engine.store.get(job.id)
        now     <- engine.jobs.reschedule(job.id, RescheduleRequest(delaySeconds = Some(0)))
        done    <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        events  <- engine.store.timeline(job.id)
        again   <- error(engine.jobs.reschedule(job.id, RescheduleRequest(delaySeconds = Some(10))))
      yield assertTrue(
        later.runAt.contains(millis("1970-01-03T10:00", "Europe/Berlin")),
        later.cron.isEmpty,
        cron.cron.contains("30 6 * * *"),
        cron.runAt.contains(millis("1970-01-01T06:30", "Asia/Tokyo") + 86400000L),
        still.exists(_.status == JobStatus.Scheduled), // the old 1 h timer was cancelled
        now.everySeconds.isEmpty && now.cron.isEmpty,
        events.count(_.kind == EventKind.Rescheduled) == 4,
        again.isInstanceOf[ApiError.Conflict]
      )
    },
    test("run now: a recurring job gets one extra run and keeps its schedule") {
      for
        engine   <- TestKit.engine(setup)
        template <- enqueue(engine, request("q", "noop").copy(cron = Some("0 9 * * *"), timeZone = Some("Asia/Tehran")))
        run      <- engine.jobs.runNow(template.id)
        _        <- waitForStatus(engine, run.id, JobStatus.Succeeded)
        after    <- engine.store.get(template.id)
        once     <- enqueue(engine, request("q", "noop").copy(delaySeconds = Some(3600)))
        same     <- engine.jobs.runNow(once.id)
        _        <- waitForStatus(engine, once.id, JobStatus.Succeeded)
      yield assertTrue(
        run.parentId.contains(template.id),
        after.exists(j => j.status == JobStatus.Scheduled && j.runAt == template.runAt && j.cron == template.cron),
        same.id == once.id
      )
    },
    test("wrong requests are refused") {
      for
        engine  <- TestKit.engine(setup)
        job     <- enqueue(engine, request("q", "noop").copy(delaySeconds = Some(60)))
        r        = engine.jobs.reschedule
        twoKind <- error(r(job.id, RescheduleRequest(delaySeconds = Some(1), cron = Some("* * * * *"))))
        noTime  <- error(r(job.id, RescheduleRequest(timeZone = Some("Asia/Tehran"))))
        badZone <- error(r(job.id, RescheduleRequest(cron = Some("0 9 * * *"), timeZone = Some("Mars/Base"))))
        badDate <- error(r(job.id, RescheduleRequest(runAtLocal = Some("tomorrow"))))
        missing <- error(r("nope", RescheduleRequest(delaySeconds = Some(1))))
        enqZone <- engine.jobs.enqueue(request("q", "noop").copy(cron = Some("0 9 * * *"), timeZone = Some("Nowhere"))).either
      yield assertTrue(
        twoKind.isInstanceOf[ApiError.BadRequest],
        noTime.isInstanceOf[ApiError.BadRequest],
        badZone.isInstanceOf[ApiError.BadRequest],
        badDate.isInstanceOf[ApiError.BadRequest],
        missing.isInstanceOf[ApiError.NotFound],
        enqZone.left.exists(_.isInstanceOf[ApiError.BadRequest])
      )
    },
    test("a time in the past is refused (a mistyped year), with a minute of grace") {
      for
        engine  <- TestKit.engine(setup)
        now     <- Time.now // the TestClock: 1970-01-01 00:00 UTC
        job     <- enqueue(engine, request("q", "noop").copy(delaySeconds = Some(3600)))
        oldYear <- error(engine.jobs.enqueue(request("q", "noop").copy(runAt = Some(now - 86400000L * 365))))
        local   <- error(engine.jobs.reschedule(job.id,
                     RescheduleRequest(runAtLocal = Some("1969-06-01 10:00"), timeZone = Some("Europe/Berlin"))))
        bulk    <- error(engine.jobs.enqueueMany(BulkEnqueue("q", "noop", List(Map.empty), runAt = Some(now - 7200000))))
        late    <- enqueue(engine, request("q", "noop").copy(runAt = Some(now - 30000))) // within the grace
        still   <- engine.store.get(job.id)
      yield assertTrue(
        oldYear.isInstanceOf[ApiError.BadRequest],
        oldYear.message.contains("is in the past"),
        local.message == "the time 1969-06-01 10:00 Europe/Berlin is in the past; to run the job now, use delaySeconds 0 (run-now)",
        bulk.message.contains("is in the past"),
        late.status == JobStatus.Scheduled,
        still.exists(_.runAt.contains(now + 3600000)) // the refused reschedule changed nothing
      )
    },
    test("jobs stored before time zones existed still load") {
      val old = """{"id":"a","queue":"q","handler":"noop","payload":{},"key":null,"status":"Scheduled","attempts":0,"progress":0,"parentId":null,"runAt":5,"everySeconds":null,"cron":"0 9 * * *","error":null,"createdAt":1,"updatedAt":1}"""
      assertTrue(old.fromJson[Job].exists(_.timeZone.isEmpty))
    }
  ) @@ TestAspect.withLiveRandom @@ TestAspect.silentLogging @@ TestAspect.timeout(60.seconds)
