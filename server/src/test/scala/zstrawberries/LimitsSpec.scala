// Queue limits and running jobs again: a rate limit over all lanes, payload and memory
// limits with the three full-queue strategies, memory limits for script workers, batches
// with their progress and callback, and retrying one job or many.
package zstrawberries

import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object LimitsSpec extends ZIOSpecDefault:
  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  // A one-second window, less the few ms a handler may start after its booked time.
  val jitterMs = 950

  def payloadOf(bytes: Int): Map[String, String] = Map("data" -> "x" * bytes)

  // A handler that blocks until the gate opens: keeps the only worker busy.
  def gated(gate: Promise[Nothing, Unit]) = JobHandler("gated", _ => gate.await)

  // A handler that fails while `failing` holds, with the error code "flaky".
  def flaky(failing: Ref[Boolean]) = JobHandler("flaky", ctx =>
    failing.get.flatMap(f => ZIO.when(f)(ctx.fail("flaky", "not now"))).unit)

  def spec = suite("limits, batches and retries")(
    suite("rate limit")(
      test("jobs start no faster than the limit, over all lanes") {
        for
          starts <- Ref.make(Vector.empty[Long])
          h       = JobHandler("tick", _ => Clock.instant.flatMap(t => starts.update(_ :+ t.toEpochMilli)))
          q       = queue("mail", partitions = 4).copy(rateLimit = Some(RateLimit(3, 1)))
          e      <- engine(Setup(List(q), List(h), Nil))
          jobs   <- ZIO.foreach(1 to 7)(_ => enqueue(e, request("mail", "tick")))
          _      <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
          times  <- starts.get.map(_.sorted)
          span    = times.last - times.head
        yield
          // 3 at once, then 3 more a second later and the 7th a second after that. In any
          // second at most 3 start: a start and the third after it are at least 1 s apart.
          // The gate books start times exactly; a handler may begin a few ms after its booked
          // time on a busy machine, so the measured gap gets 50 ms of slack. (Without the
          // limit, or with a token bucket, the gap would be near 0.)
          val windows = times.indices.drop(3).map(i => times(i) - times(i - 3))
          assertTrue(times.size == 7, span >= 1900, span < 5000, times(2) - times.head < 300,
            windows.forall(_ >= jitterMs))
      },
      test("jobs held by the rate limit count as waiting, not as nothing") {
        for
          h      <- ZIO.succeed(JobHandler("tick", _ => ZIO.unit))
          q       = queue("mail", partitions = 4).copy(rateLimit = Some(RateLimit(1, 60)))
          e      <- engine(Setup(List(q), List(h), Nil))
          jobs   <- ZIO.foreach(1 to 5)(_ => enqueue(e, request("mail", "tick")))
          _      <- waitForStatus(e, jobs.head.id, JobStatus.Succeeded)
          // One job ran; every lane's worker has taken one of the 4 left and waits for the limit.
          info   <- e.queues.infos.map(_.head).repeatUntil(_.heldByRate == 4)
                      .timeoutFail(RuntimeException("never held"))(5.seconds)
          left    = info.counts.getOrElse("Enqueued", 0)
        yield assertTrue(info.waiting == 4, left == 4, info.running == 0)
      },
      test("a retry is a start too: it waits for the rate limit") {
        for
          starts <- Ref.make(Vector.empty[Long])
          // Fails its first attempt; the retry comes at once (backoff 0 ms).
          h       = JobHandler("once", ctx => Clock.instant.flatMap(t => starts.update(_ :+ t.toEpochMilli)) *>
                      ctx.attempt.flatMap(n => ZIO.when(n == 1)(ctx.fail("first", "the first attempt fails"))).unit)
          q       = queue("mail", partitions = 2).copy(rateLimit = Some(RateLimit(2, 1)), maxAttempts = 2,
                      backoffMillis = 0)
          e      <- engine(Setup(List(q), List(h), Nil))
          jobs   <- ZIO.foreach(1 to 2)(_ => enqueue(e, request("mail", "once")))
          _      <- ZIO.foreachDiscard(jobs)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
          times  <- starts.get.map(_.sorted)
        yield
          // Two first attempts at once; the two retries a second later, not at once.
          assertTrue(times.size == 4, times(2) - times.head >= jitterMs, times(3) - times(1) >= jitterMs)
      }
    ),
    suite("memory")(
      test("a payload over the queue's payload limit is refused, also in a bulk enqueue") {
        for
          e    <- engine(Setup(List(queue("q").copy(maxPayloadKb = Some(1))), List(JobHandler("noop", _ => ZIO.unit)), Nil))
          one  <- e.jobs.enqueue(EnqueueRequest("q", "noop", payloadOf(2000))).either
          bulk <- e.jobs.enqueueMany(BulkEnqueue("q", "noop", List(payloadOf(10), payloadOf(5000)))).either
          all  <- e.jobs.list(None, None, 100)
          fine <- ok(e.jobs.enqueue(EnqueueRequest("q", "noop", payloadOf(100))))
        yield assertTrue(
          one.left.exists(_.message.contains("at most 1 KB")),
          bulk.left.exists(_.message.startsWith("row 2:")),
          all.isEmpty,
          fine.status == JobStatus.Enqueued
        )
      },
      test("Dropping: a job that does not fit in the queue's memory is dropped; the waiting bytes are shown") {
        for
          gate  <- Promise.make[Nothing, Unit]
          q      = QueueConfig("m", None, FullStrategy.Dropping, 1, 1, 10, 30, memoryMb = Some(1))
          e     <- engine(Setup(List(q), List(gated(gate)), Nil))
          first <- enqueue(e, request("m", "gated"))
          _     <- waitForStatus(e, first.id, JobStatus.Running)
          a     <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(600 * 1024)))
          b     <- e.jobs.enqueue(EnqueueRequest("m", "gated", payloadOf(600 * 1024))).either
          info  <- e.queues.infos.map(_.head)
          _     <- gate.succeed(())
          _     <- waitForStatus(e, a.id, JobStatus.Succeeded)
          after <- e.queues.infos.map(_.head)
        yield assertTrue(
          a.status == JobStatus.Enqueued,
          b.left.exists(_.isInstanceOf[ApiError.Rejected]),
          info.waitingBytes > 600 * 1024, info.waitingBytes < 1024 * 1024,
          after.waitingBytes == 0
        )
      },
      test("Sliding: the oldest waiting jobs are pushed out to make room") {
        for
          gate  <- Promise.make[Nothing, Unit]
          q      = QueueConfig("m", None, FullStrategy.Sliding, 1, 1, 10, 30, memoryMb = Some(1))
          e     <- engine(Setup(List(q), List(gated(gate)), Nil))
          first <- enqueue(e, request("m", "gated"))
          _     <- waitForStatus(e, first.id, JobStatus.Running)
          a     <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(400 * 1024)))
          b     <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(400 * 1024)))
          c     <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(400 * 1024)))
          olda  <- waitForStatus(e, a.id, JobStatus.Dropped)
          _     <- gate.succeed(())
          _     <- waitForStatus(e, c.id, JobStatus.Succeeded)
          _     <- waitForStatus(e, b.id, JobStatus.Succeeded)
        yield assertTrue(olda.error.exists(_.contains("memory limit")))
      },
      test("BackPressure: the caller waits until there is room") {
        for
          gate  <- Promise.make[Nothing, Unit]
          q      = QueueConfig("m", None, FullStrategy.BackPressure, 1, 1, 10, 30, memoryMb = Some(1))
          e     <- engine(Setup(List(q), List(gated(gate)), Nil))
          first <- enqueue(e, request("m", "gated"))
          _     <- waitForStatus(e, first.id, JobStatus.Running)
          _     <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(700 * 1024)))
          late  <- enqueue(e, EnqueueRequest("m", "gated", payloadOf(700 * 1024))).fork
          early <- late.poll.delay(300.millis)
          _     <- gate.succeed(())
          done  <- late.join
          _     <- waitForStatus(e, done.id, JobStatus.Succeeded)
        yield assertTrue(early.isEmpty)
      },
      test("queue settings are checked") {
        val bad = List(
          queue("a").copy(rateLimit = Some(RateLimit(0, 60))),
          queue("b").copy(maxPayloadKb = Some(0)),
          queue("c").copy(memoryMb = Some(-1))
        )
        assertTrue(bad.forall(q => Projects.checkQueues(List(q)).isLeft),
          Projects.checkQueues(List(queue("d").copy(rateLimit = Some(RateLimit(100, 60)), memoryMb = Some(64)))).isRight)
      }
    ),
    suite("batches")(
      test("a bulk enqueue is a batch: progress, then its callback once") {
        for
          seen  <- Ref.make(Vector.empty[Map[String, String]])
          done   = JobHandler("report", ctx => seen.update(_ :+ ctx.job.payload))
          e     <- engine(Setup(List(queue("q", 2)), List(JobHandler("noop", _ => ZIO.unit), done), Nil))
          res   <- ok(e.jobs.enqueueMany(BulkEnqueue("q", "noop", List.fill(5)(Map("a" -> "1")),
                     batchName = Some("people.csv"), onComplete = Some(BatchCallback("q", "report", Map("to" -> "ops"))))))
          id     = res.batchId.get
          info  <- ok(e.batches.get(id)).repeatUntil(_.callbackJobId.isDefined)
                     .timeoutFail(RuntimeException("no callback"))(10.seconds)
          _     <- waitForStatus(e, info.callbackJobId.get, JobStatus.Succeeded)
          _     <- ZIO.sleep(1200.millis) // more checks: the callback is not enqueued again
          calls <- seen.get
          list  <- e.batches.list
          jobs  <- e.jobs.list(None, None, 100)
        yield assertTrue(
          info.name == "people.csv", info.total == 5, info.done, info.succeeded == 5, info.failed == 0,
          calls.size == 1,
          calls.head("batch_id") == id, calls.head("batch_total") == "5", calls.head("batch_succeeded") == "5",
          calls.head("to") == "ops",
          list.map(_.id) == List(id),
          jobs.count(_.batch.exists(_.id == id)) == 5
        )
      },
      test("the same idempotency prefix is the same batch; a callback must name a known handler") {
        for
          e   <- engine(Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil))
          one <- ok(e.jobs.enqueueMany(BulkEnqueue("q", "noop", List(Map("a" -> "1")), idempotencyPrefix = Some("feb"))))
          two <- ok(e.jobs.enqueueMany(BulkEnqueue("q", "noop", List(Map("a" -> "1")), idempotencyPrefix = Some("feb"))))
          bad <- e.jobs.enqueueMany(BulkEnqueue("q", "noop", List(Map("a" -> "1")),
                   onComplete = Some(BatchCallback("q", "nope")))).either
          no  <- e.batches.get("batch-x").either
        yield assertTrue(one.batchId == Some("batch-feb"), two.batchId == one.batchId, two.existing == 1,
          bad.left.exists(_.message.contains("no handler named 'nope'")),
          no.left.exists(_.isInstanceOf[ApiError.NotFound]))
      }
    ),
    suite("retry")(
      test("one ended job runs again; a running or succeeded one can not") {
        for
          failing <- Ref.make(true)
          e       <- engine(Setup(List(queue("q")), List(flaky(failing)), Nil))
          job     <- enqueue(e, request("q", "flaky"))
          failed  <- waitForStatus(e, job.id, JobStatus.Failed)
          _       <- failing.set(false)
          again   <- ok(e.jobs.retry(job.id))
          done    <- waitForStatus(e, job.id, JobStatus.Succeeded)
          twice   <- e.jobs.retry(job.id).either
          details <- ok(e.jobs.details(job.id))
        yield assertTrue(
          failed.errorCode.contains("flaky"),
          again.status == JobStatus.Enqueued, again.attempts == 0, again.error.isEmpty,
          done.attempts == 1,
          twice.left.exists(_.isInstanceOf[ApiError.Conflict]),
          details.timeline.exists(_.message.contains("run again by hand"))
        )
      },
      test("many jobs run again by queue, error code and batch; dryRun only counts") {
        for
          failing <- Ref.make(true)
          e       <- engine(Setup(List(queue("a", 2), queue("b")), List(flaky(failing), JobHandler("noop", _ => ZIO.unit)), Nil))
          res     <- ok(e.jobs.enqueueMany(BulkEnqueue("a", "flaky", List.fill(4)(Map("x" -> "1")))))
          other   <- enqueue(e, request("b", "flaky"))
          fine    <- enqueue(e, request("a", "noop"))
          batch    = res.batchId.get
          inA     <- e.jobs.list(Some("a"), None, 100).map(_.filter(_.handler == "flaky"))
          _       <- ZIO.foreachDiscard(other :: inA)(j => waitForStatus(e, j.id, JobStatus.Failed))
          _       <- waitForStatus(e, fine.id, JobStatus.Succeeded)
          dry     <- ok(e.jobs.retryMany(RetryJobs(queue = Some("a"), errorCode = Some("flaky"), dryRun = true)))
          stillF  <- e.jobs.list(None, Some(JobStatus.Failed), 100)
          wrong   <- e.jobs.retryMany(RetryJobs(statuses = List(JobStatus.Running))).either
          _       <- failing.set(false)
          real    <- ok(e.jobs.retryMany(RetryJobs(batch = Some(batch))))
          _       <- ZIO.foreachDiscard(inA)(j => waitForStatus(e, j.id, JobStatus.Succeeded))
          info    <- ok(e.batches.get(batch))
          b       <- e.store.get(other.id)
        yield assertTrue(
          dry.retried == 4, dry.dryRun, stillF.size == 5,
          wrong.left.exists(_.isInstanceOf[ApiError.BadRequest]),
          real.retried == 4, real.dropped == 0, real.message.startsWith("4 jobs run again"),
          info.succeeded == 4, info.done,
          b.exists(_.status == JobStatus.Failed) // queue b was not in the batch
        )
      }
    ),
    suite("script memory")(
      test("a script over its memory limit is stopped with the error code memory_limit") {
        for
          python <- ScriptRunner.version("python3").map(_.isDefined)
          result <- ZIO.when(python)(
                      for
                        store <- InMemoryStore.make()
                        e     <- engine(Setup(List(queue("q")), Nil, Nil), store, ScriptConfig(true, ScriptConfig.defaults))
                        _     <- ok(e.scripts.create(NewScriptWorker("hog", ScriptLanguage.Python,
                                   "import time\nb = b'x' * (300 * 1024 * 1024)\ntime.sleep(10)\n",
                                   timeoutSeconds = 30, memoryMb = Some(64))))
                        small <- ok(e.scripts.create(NewScriptWorker("small", ScriptLanguage.Python,
                                   "print('fine')\n", memoryMb = Some(64))))
                        job   <- enqueue(e, request("q", "hog"))
                        ended <- waitForStatus(e, job.id, JobStatus.Failed)
                        fine  <- enqueue(e, request("q", "small"))
                        _     <- waitForStatus(e, fine.id, JobStatus.Succeeded)
                        test  <- ok(e.scripts.test("hog", ScriptTest()))
                        bad   <- e.scripts.create(NewScriptWorker("tiny", ScriptLanguage.Python, "pass", memoryMb = Some(1))).either
                      yield (ended, test, bad)
                    )
        yield assertTrue(result.forall { (ended, test, bad) =>
          ended.errorCode.contains("memory_limit") && ended.error.exists(_.contains("more than 64 MB")) &&
          !test.ok && test.error.exists(_.contains("64 MB")) &&
          bad.left.exists(_.message.contains("memoryMb"))
        })
      }
    )
  ) @@ TestKit.aspects
