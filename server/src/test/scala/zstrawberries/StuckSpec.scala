// Stuck jobs: no activity for longer than the limit marks a job stuck (event, Busy flag,
// queue count) until it shows activity again; a total runtime limit over all attempts; and
// force kill, by hand or after a stop or timeout the handler ignores: Failed, not run again.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.cluster.Protocol
import zstrawberries.engine.*
import zstrawberries.model.*

object StuckSpec extends ZIOSpecDefault:
  val noop = JobHandler("noop", _ => ZIO.unit)

  // Ignores interruption for 4 s: a call that can not be cancelled.
  val deaf = JobHandler("deaf", _ => ZIO.sleep(4.seconds).uninterruptible)

  // Silent until `beat` (then one heartbeat), done at `gate`.
  def quiet(beat: Promise[Nothing, Unit], gate: Promise[Nothing, Unit]) =
    JobHandler("quiet", ctx => ctx.log("started") *> beat.await *> ctx.heartbeat *> gate.await)

  def setup(q: QueueConfig, handlers: JobHandler*) = Setup(List(q), handlers.toList, Nil)

  val q = queue("q").copy(killAfterSeconds = 1)

  def kinds(e: Engine, id: String) = e.store.timeline(id).map(_.map(_.kind))
  def lines(e: Engine, id: String) = e.store.timeline(id).map(_.map(_.message))

  def elapsed[A](task: Task[A]): Task[(A, Long)] =
    for
      t0 <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      a  <- task
      t1 <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
    yield (a, t1 - t0)

  def spec = suite("stuck jobs, runtime limits and force kill")(
    test("no activity past the limit: marked stuck (event, Busy, queue); activity clears it") {
      for
        beat   <- Promise.make[Nothing, Unit]
        gate   <- Promise.make[Nothing, Unit]
        e      <- engine(setup(q, quiet(beat, gate)))
        job    <- enqueue(e, request("q", "quiet").copy(stuckAfterSeconds = Some(2)))
        _      <- waitForStatus(e, job.id, JobStatus.Running)
        _      <- ZIO.sleep(3500.millis)
        busy   <- Busy.rows(e)
        info   <- e.queues.infos.map(_.find(_.config.name == "q"))
        marked <- kinds(e, job.id)
        _      <- beat.succeed(())
        _      <- ZIO.sleep(1300.millis)
        after  <- Busy.rows(e)
        text   <- lines(e, job.id)
        _      <- gate.succeed(())
        done   <- waitForStatus(e, job.id, JobStatus.Succeeded)
      yield assertTrue(
        busy.head.stuck, busy.head.idleSeconds >= 2, busy.head.stuckAfterSeconds.contains(2L),
        info.exists(_.stuck == 1),
        marked.count(_ == EventKind.Stuck) == 1,
        !after.head.stuck,
        text.exists(_.contains("active again")),
        done.status == JobStatus.Succeeded // stuck jobs are only marked, never stopped
      )
    },
    test("the queue's limit applies to its jobs; timeline lines count as activity") {
      val chatty = JobHandler("chatty", ctx =>
        ZIO.foreachDiscard(1 to 12)(i => ctx.log(s"step $i") *> ZIO.sleep(250.millis)))
      for
        e     <- engine(setup(q.copy(stuckAfterSeconds = Some(1)), chatty))
        job   <- enqueue(e, request("q", "chatty"))
        done  <- waitForStatus(e, job.id, JobStatus.Succeeded)
        marks <- kinds(e, job.id)
      yield assertTrue(!marks.contains(EventKind.Stuck), done.status == JobStatus.Succeeded)
    },
    test("before every cluster node knows protocol 4, stuck is a Log line") {
      for
        beat <- Promise.make[Nothing, Unit]
        gate <- Promise.make[Nothing, Unit]
        e    <- engineAt(setup(q.copy(stuckAfterSeconds = Some(1)), quiet(beat, gate)),
                  version = Protocol.uniqueAndStuck - 1)
        job  <- enqueue(e, request("q", "quiet"))
        _    <- waitForStatus(e, job.id, JobStatus.Running)
        _    <- ZIO.sleep(2500.millis)
        all  <- e.store.timeline(job.id)
        _    <- gate.succeed(()) *> beat.succeed(())
      yield assertTrue(
        !all.exists(_.kind == EventKind.Stuck),
        all.exists(ev => ev.kind == EventKind.Log && ev.message.startsWith("stuck:")))
    },
    test("kill ends a job that ignores interruption at once: Failed, code killed, not re-run") {
      for
        e      <- engine(setup(q.copy(maxAttempts = 3), deaf, noop))
        job    <- enqueue(e, request("q", "deaf"))
        next   <- enqueue(e, request("q", "noop"))
        _      <- waitForStatus(e, job.id, JobStatus.Running)
        timed  <- elapsed(e.jobs.kill(job.id).mapError(x => RuntimeException(x.message)))
        (k, ms) = timed
        after  <- waitForStatus(e, next.id, JobStatus.Succeeded)
        events <- kinds(e, job.id)
        again  <- e.jobs.kill(job.id).flip
        later  <- e.store.get(job.id).delay(500.millis)
      yield assertTrue(
        k.status == JobStatus.Failed, k.errorCode.contains("killed"),
        k.error.exists(_.contains("force killed")),
        ms < 1000,
        events.contains(EventKind.Killed),
        events.count(_ == EventKind.Started) == 1,
        again.isInstanceOf[ApiError.Conflict],
        later.map(_.status).contains(JobStatus.Failed), // not retried, though 3 attempts allowed
        after.status == JobStatus.Succeeded // the worker went on at once
      )
    },
    test("a stop the handler ignores turns into a kill after killAfterSeconds") {
      for
        e     <- engine(setup(q, deaf))
        job   <- enqueue(e, request("q", "deaf"))
        _     <- waitForStatus(e, job.id, JobStatus.Running)
        timed <- elapsed(e.jobs.stop(job.id).mapError(x => RuntimeException(x.message)))
        (j, ms) = timed
        text  <- lines(e, job.id)
      yield assertTrue(
        j.status == JobStatus.Failed, j.errorCode.contains("killed"), ms >= 900, ms < 2500,
        j.error.exists(_.contains("did not respond to the stop")),
        text.exists(_.contains("may still finish a side effect")))
    },
    test("before every cluster node knows protocol 4, a kill writes a Log line") {
      for
        e   <- engineAt(setup(q, deaf), version = Protocol.uniqueAndStuck - 1)
        job <- enqueue(e, request("q", "deaf"))
        _   <- waitForStatus(e, job.id, JobStatus.Running)
        _   <- e.jobs.kill(job.id).mapError(x => RuntimeException(x.message))
        all <- e.store.timeline(job.id)
      yield assertTrue(
        !all.exists(_.kind == EventKind.Killed),
        all.exists(ev => ev.kind == EventKind.Log && ev.message.startsWith("killed:")))
    },
    test("an attempt past its timeout that ignores interruption is killed after killAfter") {
      for
        e     <- engine(setup(q.copy(timeoutSeconds = 1), deaf))
        job   <- enqueue(e, request("q", "deaf"))
        timed <- elapsed(waitForStatus(e, job.id, JobStatus.Failed))
        (j, ms) = timed
      yield assertTrue(j.errorCode.contains("timeout"), j.error.exists(_.contains("force killed")),
        ms < 3500)
    },
    test("the runtime limit ends a long job: Failed, code runtime_limit, not retried") {
      val slow = JobHandler("slow", _ => ZIO.sleep(10.seconds))
      for
        e     <- engine(setup(q.copy(maxAttempts = 3), slow))
        job   <- enqueue(e, request("q", "slow").copy(maxRuntimeSeconds = Some(1)))
        timed <- elapsed(waitForStatus(e, job.id, JobStatus.Failed))
        (j, ms) = timed
        kinds <- kinds(e, job.id)
      yield assertTrue(
        j.errorCode.contains(Runner.limitCode), j.error.exists(_.contains("runtime limit of 1 s")),
        j.attempts == 1, ms < 2500, kinds.contains(EventKind.TimedOut),
        j.maxRuntimeSeconds.contains(1L), j.runStartedAt.isDefined)
    },
    test("the runtime limit counts every attempt and the waits between them") {
      val flaky = JobHandler("flaky", _ =>
        ZIO.sleep(200.millis) *> ZIO.fail(RuntimeException("no")))
      val many  = q.copy(maxAttempts = 50, backoffMillis = 300, maxRuntimeSeconds = Some(2))
      for
        e <- engine(setup(many, flaky))
        job <- enqueue(e, request("q", "flaky"))
        j   <- waitForStatus(e, job.id, JobStatus.Failed)
      yield assertTrue(j.errorCode.contains(Runner.limitCode), j.attempts > 1, j.attempts < 50)
    },
    test("a job that already used up its runtime does not start again after a restart") {
      for
        e   <- engine(setup(q, noop))
        job <- enqueue(e, request("q", "noop")
                 .copy(maxRuntimeSeconds = Some(1), delaySeconds = Some(60)))
        // As if a crash came after its first start, two seconds ago.
        now <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
        back = job.copy(status = JobStatus.Enqueued, runStartedAt = Some(now - 2000))
        _   <- e.store.update(back)
        _   <- e.queues.push(back)
        j   <- waitForStatus(e, job.id, JobStatus.Failed)
        all <- kinds(e, job.id)
      yield assertTrue(j.errorCode.contains(Runner.limitCode), !all.contains(EventKind.Started))
    },
    test("bad limits are a 400") {
      for
        e  <- engine(setup(q, noop))
        a  <- e.jobs.enqueue(request("q", "noop").copy(maxRuntimeSeconds = Some(0))).flip
        b  <- e.jobs.enqueue(request("q", "noop").copy(stuckAfterSeconds = Some(-1))).flip
        c  <- e.jobs.enqueue(request("q", "noop").copy(priority = Some(10))).flip
      yield assertTrue(List(a, b, c).forall(_.isInstanceOf[ApiError.BadRequest]))
    }
  ) @@ TestKit.aspects @@ TestAspect.sequential
