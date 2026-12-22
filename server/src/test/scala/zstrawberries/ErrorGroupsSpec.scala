// Error groups and secret redaction as values and in an engine: the shared redaction, the
// normalization of messages, grouping, counting jobs once, regression of a resolved group,
// the group limits, failure bodies, groups that survive a restart (log store, compaction),
// the API's status changes and retry of a group's failed jobs, and the NewError and
// ErrorSpike alert rules.
package zstrawberries

import java.nio.file.{Files, Path}
import zio.*
import zio.json.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.alerts.{Rules, Snapshot, Validate}
import zstrawberries.cluster.Protocol
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object ErrorGroupsSpec extends ZIOSpecDefault:
  def job(id: String, handler: String = "charge", payload: Map[String, String] = Map.empty): Job =
    Job(id, "q", handler, payload, None, JobStatus.Running, 1, 0, None, None, None, None, None,
      0L, 0L)

  def failure(jobId: String, at: Long, message: String = "user 42 not found",
      cls: String = "NotFound", attempt: Int = 1): AttemptFailure =
    ErrorGrouping.failure(job(jobId), "shop", attempt, at, cls, message)

  val hour = ErrorBook.hourMs

  def spec = suite("error groups")(
    suite("redaction")(
      test("secret query values and URL user info are replaced; the rest stays") {
        val r = Redact.text
        assertTrue(
          r("POST https://app.test/hook?token=abc123&page=2") ==
            "POST https://app.test/hook?token=***&page=2",
          r("https://x.test/a?api_key=k&Access_Token=t&sig=s&X-Amz-Signature=z#f") ==
            "https://x.test/a?api_key=***&Access_Token=***&sig=***&X-Amz-Signature=***#f",
          r("https://bob:hunter2@db.test:5432/x") == "https://***@db.test:5432/x",
          r("redis://:pw@cache:6379/0") == "redis://***@cache:6379/0",
          r("see /hook?password=p&client_secret=c and ?auth=1") ==
            "see /hook?password=***&client_secret=*** and ?auth=***",
          r("GET /jobs?status=Failed&limit=5") == "GET /jobs?status=Failed&limit=5",
          r("plain text: 42 = answer") == "plain text: 42 = answer",
          r("https://a.test/x?token=") == "https://a.test/x?token=",
          r(r("https://u:p@a.test/?key=1")) == r("https://u:p@a.test/?key=1"),
          r("") == "", Redact.option(Some("?secret=1")).contains("?secret=***"))
      }
    ),
    suite("normalization and grouping")(
      test("ids, numbers, strings, emails, query strings and addresses are replaced") {
        val n = ErrorGrouping.normalize
        assertTrue(
          n("Couldn't find User with 'id'=42") == "Couldn't find User with <str>=<n>",
          n("undefined method `name' for nil:NilClass") == "undefined method `name' for nil:NilClass",
          n("order 7d9c2c38-55e1-4b1e-9c3a-2f2f7e0c1a11 failed") == "order <uuid> failed",
          n("blob 5f2e9a0c1b7d missing, ptr 0x7ffe") == "blob <hex> missing, ptr <hex>",
          n("mail to jane.doe@example.com bounced") == "mail to <email> bounced",
          n("GET https://api.test/v1/users?id=5&t=9 returned 503") ==
            "GET https://api.test/v1/users?<q> returned <n>",
          n("#<User:0x000055d5c8a1b2c8 @id=3> is invalid") == "#<User> is invalid",
          n("said \"no way\"  twice in 2.5 s") == "said <str> twice in <n> s",
          n("deadbeef and facade stay words") == "deadbeef and facade stay words")
      },
      test("the group id is stable and depends on project, job kind, class and normal message") {
        val a = failure("j1", 1000, "user 42 not found")
        val b = failure("j2", 2000, "user 77 not found")
        val c = failure("j3", 3000, "user 42 not found", cls = "Timeout")
        val k = ErrorGrouping.failure(job("j4", payload = Map("job_class" -> "ChargeJob")), "shop",
          1, 4000, "NotFound", "user 1 not found")
        assertTrue(a.group == b.group, a.group != c.group, k.jobKind == "ChargeJob",
          k.group != a.group, a.group.length == 16, a.jobKind == "charge",
          a.group == ErrorGrouping.groupId("shop", "charge", "NotFound", "user <n> not found"))
      },
      test("an AppError groups by the app's class and message; others by their code") {
        val app = AppError(AppFailure.of(Some("ActiveRecord::RecordNotFound"), Some("no 5"), Nil,
          None, retry = true))
        val coded = JobError("card_declined", "card 4242 declined")
        assertTrue(
          ErrorGrouping.classAndMessage(app) == ("ActiveRecord::RecordNotFound", "no 5"),
          ErrorGrouping.classAndMessage(coded) == ("card_declined", "card 4242 declined"),
          ErrorGrouping.classAndMessage(RuntimeException("x"))._1 == "RuntimeException",
          app.getMessage == "ActiveRecord::RecordNotFound: no 5", app.code ==
            "ActiveRecord::RecordNotFound")
      },
      test("counts, distinct jobs, hourly counts, regression and statuses") {
        val t0 = 10 * hour + 5
        val s0 = MemoryState.empty(100).saveJob(job("j1")).saveJob(job("j2"))
        val s1 = List(failure("j1", t0), failure("j1", t0 + 10, attempt = 2),
            failure("j2", t0 + hour, "user 9 not found"))
          .foldLeft(s0)((s, f) => LogEntry.applyTo(s, LogEntry.AttemptFailed(f)))
        val g1 = s1.errors.groups.values.head
        val dup = LogEntry.applyTo(s1, LogEntry.AttemptFailed(failure("j1", t0)))
        val resolved = LogEntry.applyTo(s1, LogEntry.ErrorChanged(
          ErrorChange.StatusSet(g1.id, ErrorStatus.resolved, t0 + 2 * hour, Some("ann"))))
        val again = LogEntry.applyTo(resolved,
          LogEntry.AttemptFailed(failure("j2", t0 + 3 * hour, "user 1 not found", attempt = 2)))
        val g2 = again.errors.groups(g1.id)
        val ignored = LogEntry.applyTo(again, LogEntry.ErrorChanged(
          ErrorChange.StatusSet(g1.id, ErrorStatus.ignored, t0 + 3 * hour, None)))
        val still = LogEntry.applyTo(ignored,
          LogEntry.AttemptFailed(failure("j2", t0 + 4 * hour, attempt = 3))).errors.groups(g1.id)
        val view = g2.view(t0 + 3 * hour)
        assertTrue(
          s1.errors.groups.size == 1, g1.count == 3, g1.jobs == 2, g1.message == "user 9 not found",
          g1.lastJobId == "j2", g1.recentJobs == List("j2", "j1"), g1.firstSeen == t0,
          s1.failures("j1").size == 2,
          dup.errors == s1.errors,
          resolved.errors.groups(g1.id).status == ErrorStatus.resolved,
          resolved.errors.groups(g1.id).statusBy.contains("ann"),
          g2.status == ErrorStatus.open, g2.regressedAt.contains(t0 + 3 * hour),
          g2.regressions == 1, g2.count == 4, g2.jobs == 2,
          view.hourly.size == 24, view.hourly.takeRight(4) == List(2, 1, 0, 1), view.hourly.sum == 4,
          still.status == ErrorStatus.ignored, still.count == 5,
          g2.failuresSince(t0 + 3 * hour, 61) == 1, g2.failuresSince(t0 + 3 * hour, 181) == 4)
      },
      test("a project keeps its newest groups; open ones go last") {
        val many = (1 to ErrorBook.maxGroups + 5).map(i =>
          failure(s"j$i", i.toLong, s"distinct-$i", cls = s"Class$i"))
        val book = many.foldLeft(ErrorBook())((b, f) => b.failed(f, newJob = true))
        assertTrue(book.groups.size == ErrorBook.maxGroups,
          !book.groups.values.exists(_.lastSeen <= 5), book.groups.values.exists(_.lastSeen == 6))
      },
      test("a deleted job takes its failures; its group stays") {
        val s0 = MemoryState.empty(100).saveJob(job("j1"))
        val s1 = LogEntry.applyTo(s0, LogEntry.AttemptFailed(failure("j1", 5)))
        val s2 = s1.deleteJob("j1")
        assertTrue(s1.failures.contains("j1"), !s2.failures.contains("j1"), s2.errors.groups.size == 1)
      }
    ),
    suite("failure bodies")(
      test("the JSON failure of an app, with limits and redaction") {
        val long = (1 to 80).map(i => s"\"frame $i\"").mkString("[", ",", "]")
        val f = AppFailure.fromJson(
          s"""{"error_class":" RuntimeError ","error":"boom ?token=abc","backtrace":$long,""" +
            """"service":"urmcore","retry":false,"other":1}""")
        val text = AppFailure.fromJson("""{"error":"x","backtrace":"a.rb:1\nb.rb:2"}""")
        val none = AppFailure.fromJson("""{"message":"x"}""")
        val html = AppFailure.fromJson("<html>500</html>")
        val header = AppFailure.fromResponse(HttpStatusError(503, "m", "busy",
          Map("x-zs-service" -> "ledger")))
        val both = AppFailure.fromResponse(HttpStatusError(500, "m", """{"service":"a"}""",
          Map("x-zs-service" -> "b")))
        val nothing = AppFailure.fromResponse(HttpStatusError(500, "m", "oops"))
        assertTrue(
          f.exists(_.errorClass.contains("RuntimeError")), f.exists(_.error.contains("boom ?token=***")),
          f.exists(_.backtrace.size == 50), f.exists(_.backtrace.head == "frame 1"),
          f.exists(!_.retry), f.exists(_.service.contains("urmcore")),
          text.exists(_.backtrace == List("a.rb:1", "b.rb:2")), text.exists(_.retry),
          none.isEmpty, html.isEmpty,
          header.exists(_.service.contains("ledger")), both.exists(_.service.contains("a")),
          nothing.isEmpty,
          RetryPolicy.permanent(AppError(f.get)), !RetryPolicy.permanent(AppError(text.get)),
          // The wrapped HTTP error stays the cause: the breakers still see its status.
          HostNames.classify(AppError(header.get, Some(HttpStatusError(503, "m")))) ==
            FailureKind.ServerError,
          AppError(header.get, Some(HttpStatusError(503, "m"))).code == "HttpStatusError")
      },
      test("service keys for circuits") {
        assertTrue(HostNames.service("UrmCore").contains("service:urmcore"),
          HostNames.service("service:billing").contains("service:billing"),
          HostNames.service("bad name").isEmpty, HostNames.normal("service:Billing")
            .contains("service:billing"), HostNames.normal("api.stripe.com").contains("api.stripe.com"),
          JobContext.circuitOf(job("j", payload = Map("service" -> "billing")),
            "POST https://a.test/x").contains("service:billing"),
          JobContext.circuitOf(job("j"), "POST https://a.test/x").contains("a.test"),
          Circuits.declared(job("j", "webhook", Map("url" -> "https://a.test/h",
            "service" -> "pay")), QueueConfig("q")) == Set("service:pay"),
          Circuits.declared(job("j", "webhook", Map("url" -> "https://a.test/h")),
            QueueConfig("q")) == Set("a.test"))
      }
    ),
    suite("in an engine")(
      test("every failed attempt is grouped; resolve, regress, ignore, reopen and retry") {
        val boom = JobHandler("boom", ctx => ZIO.fail(JobError("user_missing",
          s"user ${ctx.paramOr("user", "1")} missing at https://u:p@app.test/x?token=t")))
        for
          e      <- engine(Setup(List(QueueConfig("q", maxAttempts = 2, backoffMillis = 5)),
                      List(boom), Nil))
          a      <- enqueue(e, request("q", "boom", "user" -> "5"))
          b      <- enqueue(e, request("q", "boom", "user" -> "6"))
          _      <- waitForStatus(e, a.id, JobStatus.Failed)
          done   <- waitForStatus(e, b.id, JobStatus.Failed)
          groups <- ok(e.errors.list(Some("open"), 10))
          g       = groups.head
          bad    <- e.errors.list(Some("broken"), 10).either
          none   <- e.errors.get("nope").either
          res    <- ok(e.errors.setStatus(g.id, ErrorStatus.resolved, Some("ann")))
          open   <- e.errors.openCount
          ids    <- ok(e.errors.failedJobs(g.id))
          retry  <- ok(e.jobs.retryMany(RetryJobs(ids = ids)))
          // Both fail again: the resolved group opens again (a regression).
          back   <- ok(e.errors.get(g.id)).filterOrFail(_.group.count >= 8)(RuntimeException("not yet"))
                      .retry(Schedule.spaced(20.millis) && Schedule.recurs(500))
          ign    <- ok(e.errors.setStatus(g.id, ErrorStatus.ignored, None))
          reo    <- ok(e.errors.setStatus(g.id, ErrorStatus.open, None))
        yield assertTrue(
          groups.size == 1, g.count == 4, g.jobs == 2, g.errorClass == "user_missing",
          g.normalized == "user <n> missing at https://***@app.test/x?<q>",
          !g.message.contains("u:p@"), !g.message.contains("token=t"),
          done.error.exists(e => !e.contains("token=t") && e.contains("token=***")),
          bad.isLeft, none.isLeft,
          res.status == ErrorStatus.resolved, res.statusBy.contains("ann"), open == 0,
          ids.toSet == Set(a.id, b.id), retry.retried == 2,
          back.group.status == ErrorStatus.open, back.group.regressions == 1,
          back.group.count == 8, back.group.jobs == 2, back.backtrace.isEmpty, back.latest.isDefined,
          ign.status == ErrorStatus.ignored, reo.status == ErrorStatus.open)
      },
      test("before cluster version 11 nothing is written and status changes answer 409") {
        val boom = JobHandler("boom", _ => ZIO.fail(RuntimeException("no")))
        for
          e    <- engineAt(Setup(List(QueueConfig("q", maxAttempts = 1)), List(boom), Nil),
                    Protocol.errorGroups - 1)
          j    <- enqueue(e, request("q", "boom"))
          _    <- waitForStatus(e, j.id, JobStatus.Failed)
          book <- e.store.errors
          add  <- e.webhooks.add(NewWebhookSecret(None)).either
        yield assertTrue(book.groups.isEmpty, add.left.exists(_.message.contains("upgraded")))
      },
      test("groups, statuses, failures and webhook secrets survive a restart and compaction") {
        for
          dir    <- ZIO.attempt(Files.createTempDirectory("zs-errors"))
          cfg     = LogStoreConfig.default(dir.toString)
          first  <- ZIO.scoped(LogStore.make(cfg).flatMap { store =>
                      for
                        _ <- store.save(job("j1"))
                        f  = failure("j1", 1000).copy(backtrace = List("a.rb:1"))
                        _ <- store.recordFailure(f)
                        _ <- store.saveError(ErrorChange.StatusSet(f.group, ErrorStatus.ignored,
                               2000, Some("bo")))
                        _ <- store.saveWebhook(WebhookChange.SecretAdded(
                               WebhookSecret("w1", "secret-secret-1234", 5)))
                        _ <- ZIO.sleep(200.millis)
                        b <- store.errors
                      yield b
                    })
          again  <- ZIO.scoped(LogStore.make(cfg).flatMap(s =>
                      s.errors.zip(s.failures("j1")).zip(s.webhooks)))
          (book, kept, hooks) = again
          // A snapshot writes the groups whole: restoring it counts nothing twice.
          state   = MemoryState.empty(100).saveJob(job("j1"))
          applied = LogEntry.applyTo(state, LogEntry.AttemptFailed(failure("j1", 1000)))
          copy    = LogEntry.fromState(applied).foldLeft(MemoryState.empty(100))(LogEntry.applyTo)
        yield assertTrue(book == first, book.groups.head._2.status == ErrorStatus.ignored,
          kept.map(_.backtrace) == List(List("a.rb:1")), hooks.active.map(_.id) == List("w1"),
          copy.errors == applied.errors, copy.failures == applied.failures)
      }
    ),
    suite("alerts")(
      test("NewError fires for new and regressed groups, ErrorSpike over a limit") {
        val now = 100 * hour
        val g = failure("j1", now - 1000).group
        val record = GroupRecord(g, "shop", "charge", "NotFound", "user 5 not found",
          "user <n> not found", 12, 3, now - 1000, now - 10, "j1", List("j1"), ErrorStatus.open,
          queue = "q", handler = "charge", recent = Vector.tabulate(12)(i => now - i * 1000L))
        val view = record.view(now)
        val newRule = AlertRule("n", "New errors", AlertKind.NewError)
        val spikeRule = AlertRule("s", "Spike", AlertKind.ErrorSpike, minFailures = 10,
          windowMinutes = 5)
        val fresh = Rules.evaluate(newRule, Snapshot("shop", now, newErrors = List(view -> (now - 1000))))
        val again = Rules.evaluate(newRule, Snapshot("shop", now, newErrors = List(
          view.copy(regressedAt = Some(now - 5)) -> (now - 5))))
        val other = Rules.evaluate(newRule.copy(errorCodes = List("Timeout")),
          Snapshot("shop", now, newErrors = List(view -> (now - 1000))))
        val spike = Rules.evaluate(spikeRule, Snapshot("shop", now,
          errorGroups = List(view -> record.recent)))
        val calm = Rules.evaluate(spikeRule.copy(minFailures = 13), Snapshot("shop", now,
          errorGroups = List(view -> record.recent)))
        val leaky = Rules.evaluate(newRule, Snapshot("shop", now, newErrors = List(
          view.copy(message = "bad https://a.test/?token=zz") -> (now - 1000))))
        assertTrue(
          fresh.size == 1, fresh.head.title.startsWith("New error in charge: NotFound"),
          fresh.head.labels.get("error").contains(g), fresh.head.group == s"error=$g",
          again.head.title.startsWith("Error regressed"),
          other.isEmpty, spike.size == 1, spike.head.title.contains("failed 12 times in 5 min"),
          calm.isEmpty, !leaky.head.detail.contains("zz"),
          Rules.counts(AlertKind.NewError), !Rules.counts(AlertKind.ErrorSpike),
          Validate.rule(spikeRule.copy(minFailures = 0), Set("q"), Set.empty).isLeft,
          Validate.rule(spikeRule.copy(minFailures = 500), Set("q"), Set.empty).isLeft,
          Validate.rule(spikeRule.copy(groupBy = List("error")), Set("q"), Set.empty).isRight)
      }
    )
  ) @@ TestKit.aspects

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))
