// Retry rules by error code, follow-up jobs, resuming from saved steps, and idempotency.
package zstrawberries

import java.nio.file.Files
import zio.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object RetryPolicySpec extends ZIOSpecDefault:
  def rules(q: QueueConfig, r: RetryRule*): QueueConfig = q.copy(retry = r.toList, backoffMillis = 10)

  /** Fails with `code` while `ok` is false. */
  def picky(name: String, ok: Ref[Boolean], code: String) =
    JobHandler(name, ctx => ok.get.flatMap(fine => if fine then ZIO.unit else ctx.fail(code, s"no $code")))

  def countFix(name: String, ok: Ref[Boolean], runs: Ref[Int]) =
    JobHandler(name, _ => runs.update(_ + 1) *> ok.set(true))

  def spec = suite("retry policy")(
    test("FixThenRetry runs the fix job once, then the job succeeds") {
      for
        ok     <- Ref.make(false)
        runs   <- Ref.make(0)
        setup   = Setup(
                    List(rules(queue("work"), RetryRule("user_not_found", OnError.FixThenRetry,
                      followUp = Some(FollowUp("fixes", "create_user")))), queue("fixes")),
                    List(picky("sync_user", ok, "user_not_found"), countFix("create_user", ok, runs)), Nil)
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("work", "sync_user", "user" -> "42"))
        done   <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        fixes  <- runs.get
        fixJob <- engine.store.list(Some("fixes"), None, 10)
        events <- engine.store.timeline(job.id)
      yield assertTrue(
        done.attempts == 2,
        fixes == 1,
        fixJob.head.payload == Map("user" -> "42", "failed_job_id" -> job.id, "error_code" -> "user_not_found", "error" -> "no user_not_found"),
        events.exists(_.kind == EventKind.FollowUp)
      )
    },
    test("Fail gives up at once and enqueues its follow-up; the error code is kept") {
      for
        never  <- Ref.make(false)
        mails  <- Ref.make(0)
        setup   = Setup(
                    List(rules(queue("work").copy(maxAttempts = 5), RetryRule("card_declined", OnError.Fail,
                      followUp = Some(FollowUp("mail", "notify", Map("template" -> "declined"))))), queue("mail")),
                    List(picky("charge", never, "card_declined"), JobHandler("notify", _ => mails.update(_ + 1))), Nil)
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("work", "charge", "to" -> "a@b.c"))
        failed <- waitForStatus(engine, job.id, JobStatus.Failed)
        mail   <- engine.store.list(Some("mail"), Some(JobStatus.Succeeded), 10).repeatUntil(_.nonEmpty)
      yield assertTrue(
        failed.attempts == 1,
        failed.errorCode.contains("card_declined"),
        mail.head.payload("template") == "declined",
        mail.head.payload("failed_job_id") == job.id
      )
    },
    test("Retry follows its own attempts; other errors use the queue's") {
      for
        count  <- Ref.make(0)
        flaky   = JobHandler("flaky", ctx =>
                    count.updateAndGet(_ + 1).flatMap(n => ZIO.when(n < 4)(ctx.fail("network_error", s"try $n"))).unit)
        boom    = JobHandler("boom", _ => ZIO.fail(IllegalStateException("broken")))
        setup   = Setup(List(rules(queue("work").copy(maxAttempts = 2),
                    RetryRule("network_error", maxAttempts = Some(4), backoff = Backoff.Fixed))), List(flaky, boom), Nil)
        engine <- TestKit.engine(setup)
        a      <- enqueue(engine, request("work", "flaky"))
        b      <- enqueue(engine, request("work", "boom"))
        okA    <- waitForStatus(engine, a.id, JobStatus.Succeeded)
        badB   <- waitForStatus(engine, b.id, JobStatus.Failed)
      yield assertTrue(okA.attempts == 4, badB.attempts == 2, badB.errorCode.contains("IllegalStateException"))
    },
    test("a job's own rules come before its queue's") {
      for
        never  <- Ref.make(false)
        setup   = Setup(List(rules(queue("work").copy(maxAttempts = 3))), List(picky("x", never, "gone")), Nil)
        engine <- TestKit.engine(setup)
        job    <- enqueue(engine, request("work", "x").copy(retry = List(RetryRule("gone", OnError.Fail))))
        failed <- waitForStatus(engine, job.id, JobStatus.Failed)
      yield assertTrue(failed.attempts == 1)
    },
    test("a retry resumes after the last finished step") {
      for
        firstRuns <- Ref.make(0)
        tries     <- Ref.make(0)
        handler    = JobHandler("steps", ctx =>
                       for
                         a <- ctx.step("first")(firstRuns.update(_ + 1).as(41))
                         n <- tries.updateAndGet(_ + 1)
                         _ <- ctx.step("second")(if n < 3 then ctx.fail("network_error", "later") else ZIO.succeed(a + 1))
                       yield ())
        engine    <- TestKit.engine(Setup(List(rules(queue("work").copy(maxAttempts = 3))), List(handler), Nil))
        job       <- enqueue(engine, request("work", "steps"))
        done      <- waitForStatus(engine, job.id, JobStatus.Succeeded)
        runs      <- firstRuns.get
      yield assertTrue(done.attempts == 3, runs == 1,
        done.checkpoints == Map("step:first" -> "41", "step:second" -> "42"))
    },
    test("after a crash the job runs again from its saved steps") {
      for
        dir       <- ZIO.attempt(Files.createTempDirectory("zs-resume"))
        config     = LogStoreConfig.default(dir.toString)
        firstRuns <- Ref.make(0)
        id        <- ZIO.scoped(LogStore.make(config).flatMap { store =>
                       val hangs = JobHandler("steps", ctx =>
                         ctx.step("first")(firstRuns.update(_ + 1).as("done")) *> ZIO.never)
                       for
                         engine <- TestKit.engine(Setup(List(queue("work")), List(hangs), Nil), store)
                         job    <- enqueue(engine, request("work", "steps"))
                         _      <- waitFor(engine, job.id)(_.checkpoints.contains("step:first"))
                       yield job.id
                     }) // the scope closes while the job hangs: like a crash
        after     <- ZIO.scoped(LogStore.make(config).flatMap { store =>
                       val finishes = JobHandler("steps", ctx =>
                         ctx.step("first")(firstRuns.update(_ + 1).as("again")).unit)
                       TestKit.engine(Setup(List(queue("work")), List(finishes), Nil), store)
                         .flatMap(engine => waitForStatus(engine, id, JobStatus.Succeeded))
                     })
        runs      <- firstRuns.get
      yield assertTrue(runs == 1, after.checkpoints("step:first") == "\"done\"", after.attempts == 2)
    },
    test("the same idempotency key enqueues one job, also when sent at the same time") {
      for
        engine <- TestKit.engine(Setup(List(queue("work")), List(JobHandler("noop", _ => ZIO.unit)), Nil))
        req     = request("work", "noop").copy(idempotencyKey = Some("order-7"))
        many   <- ZIO.foreachPar(1 to 20)(_ => enqueue(engine, req))
        other  <- enqueue(engine, req.copy(idempotencyKey = Some("order-8")))
        all    <- engine.store.list(Some("work"), None, 100)
      yield assertTrue(many.map(_.id).distinct.size == 1, other.id != many.head.id, all.size == 2)
    },
    test("bad rules are refused") {
      for
        engine <- TestKit.engine(Setup(List(queue("work"), queue("other")), List(JobHandler("noop", _ => ZIO.unit)), Nil))
        same   <- engine.jobs.enqueue(request("work", "noop").copy(retry = List(
                    RetryRule("x", OnError.FixThenRetry, followUp = Some(FollowUp("work", "noop")))))).either
        noFix  <- engine.jobs.enqueue(request("work", "noop").copy(retry = List(RetryRule("x", OnError.FixThenRetry)))).either
        noJob  <- engine.jobs.enqueue(request("work", "noop").copy(retry = List(
                    RetryRule("x", OnError.Fail, followUp = Some(FollowUp("other", "nope")))))).either
      yield assertTrue(
        same.left.exists(_.message.contains("another queue")),
        noFix.isLeft, noJob.left.exists(_.message.contains("no handler"))
      )
    }
  ) @@ TestKit.aspects
