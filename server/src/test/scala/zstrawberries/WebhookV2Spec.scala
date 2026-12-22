// Webhook v2 against a real HTTP app on a random port: the request (Content-Type, the X-ZS-
// headers, the body with attempt and queue), signing with the project's secrets and their
// rotation, the server-wide default secret, failure answers (error class and message,
// backtrace, retry: false, service), circuits keyed by service, secret redaction in what is
// stored, and a replay of a signed webhook job.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object WebhookV2Spec extends ZIOSpecDefault:
  /** One request the app received: path, headers (lowercase names) and body. */
  final case class Seen(path: String, headers: Map[String, String], body: String)

  val failure =
    """{"error_class":"RuntimeError","error":"boom for user 42",""" +
      """"backtrace":["app/jobs/charge_job.rb:12:in `perform'","app/models/user.rb:7"],""" +
      """"service":"billing"}"""

  /** The app: /ok answers 200; /fail a JSON failure; /permanent retry: false; /header a
    * plain 503 with X-ZS-Service. Every request is kept. */
  def app(seen: Ref[Vector[Seen]]): Routes[Any, Response] =
    def keep(req: Request): UIO[Unit] =
      req.body.asString.orDie.flatMap(b => seen.update(_ :+ Seen(req.path.encode,
        req.headers.toList.map(h => h.headerName.toLowerCase -> h.renderedValue).toMap, b)))
    Routes(
      Method.POST / "ok" -> handler((req: Request) => keep(req).as(Response.ok)),
      Method.POST / "fail" -> handler((req: Request) => keep(req).as(
        Response.json(failure).status(Status.InternalServerError))),
      Method.POST / "permanent" -> handler((req: Request) => keep(req).as(Response.json(
        """{"error_class":"ArgumentError","error":"no user 7","retry":false}""")
        .status(Status.UnprocessableEntity))),
      Method.POST / "header" -> handler((req: Request) => keep(req).as(
        Response.text("busy").status(Status.ServiceUnavailable)
          .addHeader("X-ZS-Service", "ledger"))),
      Method.POST / "broken" -> handler((req: Request) => keep(req).as(Response.json(
        """{"error_class":"RuntimeError","error":"sync failed for aff 9"}""")
        .status(Status.InternalServerError))),
      Method.POST / "crash" -> handler((req: Request) => keep(req).as(
        Response.text("Internal Server Error").status(Status.InternalServerError)))
    )

  final case class World(engine: Engine, port: Int, seen: Ref[Vector[Seen]]):
    def url(path: String): String = s"http://127.0.0.1:$port/$path"
    def sent: UIO[Vector[Seen]] = seen.get

  def world(queues: List[QueueConfig] = List(QueueConfig("hooks", maxAttempts = 1)),
      secret: Option[String] = None): ZIO[Scope & Client & Server, Throwable, World] =
    for
      seen   <- Ref.make(Vector.empty[Seen])
      port   <- Server.install(app(seen))
      client <- ZIO.service[Client]
      db     <- AppDb.make(s"webhook-${java.util.UUID.randomUUID}")
      store  <- InMemoryStore.make()
      tools   = Tools(ZioHttpCalls(client), db, "http://fake", webhookSecret = secret)
      e      <- Engine.make(Setup(queues, List(zstrawberries.examples.Webhook.handler), Nil))
                  .provideSome[Scope](ZLayer.succeed(store: zstrawberries.store.JobStore),
                    ZLayer.succeed(tools))
    yield World(e, port, seen)

  def ok[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  def hook(w: World, path: String, extra: (String, String)*): Task[Job] =
    enqueue(w.engine, request("hooks", "webhook", (("url" -> w.url(path)) +: extra)*))

  def spec = suite("webhook v2")(
    test("JSON content type, X-ZS- headers, signature, and the body with attempt and queue") {
      for
        w      <- world()
        added  <- ok(w.engine.webhooks.add(NewWebhookSecret(Some("first-secret-0123456789"))))
        job    <- hook(w, "ok?token=s3cr3t-value&page=2", "user" -> "7",
                    "undo_url" -> "http://x/undo")
        _      <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        seen   <- w.sent.map(_.head)
        h       = seen.headers
        ts      = h("x-zs-timestamp").toLong
        body   <- ZIO.fromEither(seen.body.fromJson[Json.Obj]).mapError(RuntimeException(_))
        fields  = body.fields.toMap
        expect  = "v1=" + zstrawberries.alerts.Hmac.sha256Hex("first-secret-0123456789",
                    s"$ts.${seen.body}")
        now    <- Clock.currentTime(java.util.concurrent.TimeUnit.SECONDS)
        effects <- w.engine.store.sideEffects(job.id)
        lines  <- w.engine.store.timeline(job.id)
        calls  <- w.engine.store.recordedCalls(job.id)
      yield assertTrue(
        added.secret == "first-secret-0123456789", added.info.last4 == "6789",
        h("content-type").startsWith("application/json"),
        h("user-agent").startsWith("z-strawberries/"),
        h("x-zs-job-id") == job.id, h("x-zs-attempt") == "1", h("x-zs-project") == "default",
        math.abs(now - ts) <= 5,
        h("x-zs-signature") == expect,
        WebhookSigning.verify(h("x-zs-signature"), List("first-secret-0123456789"), ts,
          seen.body, now),
        !WebhookSigning.verify(h("x-zs-signature"), List("first-secret-0123456789"), ts - 301,
          seen.body, now),
        fields.get("attempt").contains(Json.Num(1)), fields.get("queue").contains(Json.Str("hooks")),
        fields.get("job_id").contains(Json.Str(job.id)), fields.get("user").contains(Json.Str("7")),
        !fields.contains("url"), !fields.contains("undo_url"),
        // The token never reaches what is stored or shown.
        effects.forall(e => !e.name.contains("s3cr3t") && e.name.contains("token=***")),
        effects.exists(_.name.contains("page=2")),
        lines.forall(!_.message.contains("s3cr3t")),
        calls.forall(c => !c.target.contains("s3cr3t")))
    },
    test("rotation: two secrets sign every call twice; at most two; the list shows last 4") {
      for
        w      <- world()
        first  <- ok(w.engine.webhooks.add(NewWebhookSecret(Some("old-secret-aaaaaaaaaa"))))
        second <- ok(w.engine.webhooks.add(NewWebhookSecret(None)))
        third  <- w.engine.webhooks.add(NewWebhookSecret(Some("third-secret-cccccccc"))).either
        short  <- w.engine.webhooks.add(NewWebhookSecret(Some("short"))).either
        listed <- w.engine.webhooks.view
        job    <- hook(w, "ok")
        _      <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        seen   <- w.sent.map(_.last)
        ts      = seen.headers("x-zs-timestamp").toLong
        sigs    = seen.headers("x-zs-signature").split(',').toList
        now    <- Clock.currentTime(java.util.concurrent.TimeUnit.SECONDS)
        _      <- ok(w.engine.webhooks.remove(first.info.id))
        again  <- hook(w, "ok")
        _      <- waitForStatus(w.engine, again.id, JobStatus.Succeeded)
        last   <- w.sent.map(_.last)
        after   = last.headers("x-zs-signature")
      yield assertTrue(
        second.secret.startsWith("zsw_"), second.secret.length == 68,
        third.left.exists(_.message.contains("2 webhook secrets already")),
        short.isLeft,
        listed.secrets.map(_.id) == List(second.info.id, first.info.id),
        listed.secrets.head.primary, !listed.secrets(1).primary,
        !listed.toJson.contains("old-secret"), !listed.toJson.contains(second.secret),
        sigs.size == 2, sigs.forall(_.startsWith("v1=")),
        // Newest first: an app that already has the new secret verifies the first value.
        WebhookSigning.verify(sigs.head, List(second.secret), ts, seen.body, now),
        WebhookSigning.verify(sigs(1), List("old-secret-aaaaaaaaaa"), ts, seen.body, now),
        !after.contains(","),
        WebhookSigning.verify(after, List(second.secret), last.headers("x-zs-timestamp").toLong,
          last.body, now),
        !WebhookSigning.verify(after, List("old-secret-aaaaaaaaaa"),
          last.headers("x-zs-timestamp").toLong, last.body, now))
    },
    test("no secret: no signature; ZSTRAWBERRIES_WEBHOOK_SECRET signs projects without one") {
      for
        plain  <- world()
        a      <- hook(plain, "ok")
        _      <- waitForStatus(plain.engine, a.id, JobStatus.Succeeded)
        h1     <- plain.sent.map(_.head.headers)
        env    <- world(secret = Some("server-wide-secret-123"))
        b      <- hook(env, "ok")
        _      <- waitForStatus(env.engine, b.id, JobStatus.Succeeded)
        seen   <- env.sent.map(_.head)
        listed <- env.engine.webhooks.view
        now    <- Clock.currentTime(java.util.concurrent.TimeUnit.SECONDS)
      yield assertTrue(
        !h1.contains("x-zs-signature"), h1.contains("x-zs-timestamp"),
        WebhookSigning.verify(seen.headers("x-zs-signature"), List("server-wide-secret-123"),
          seen.headers("x-zs-timestamp").toLong, seen.body, now),
        listed.fromEnvironment, listed.secrets.isEmpty,
        Tools.webhookSecretFromEnv(Map("ZSTRAWBERRIES_WEBHOOK_SECRET" -> " s ").get).contains("s"),
        Tools.webhookSecretFromEnv(Map.empty[String, String].get).isEmpty)
    },
    test("a failure body: class and message are the error, the backtrace is kept, grouped") {
      for
        w      <- world(List(QueueConfig("hooks", maxAttempts = 2, backoffMillis = 10)))
        job    <- hook(w, "fail", "job_class" -> "ChargeJob")
        done   <- waitForStatus(w.engine, job.id, JobStatus.Failed)
        tries  <- w.engine.store.failures(job.id)
        groups <- ok(w.engine.errors.list(None, 10))
        one    <- ok(w.engine.errors.get(groups.head.id))
        detail <- ok(w.engine.jobs.details(job.id))
        lines  <- w.engine.store.timeline(job.id)
      yield assertTrue(
        done.attempts == 2, done.error.contains("RuntimeError: boom for user 42"),
        done.errorCode.contains("RuntimeError"),
        lines.exists(_.message == "RuntimeError: boom for user 42"),
        tries.size == 2, tries.map(_.attempt) == List(1, 2),
        tries.forall(_.backtrace == List("app/jobs/charge_job.rb:12:in `perform'",
          "app/models/user.rb:7")),
        tries.forall(_.service.contains("billing")),
        groups.size == 1, groups.head.count == 2, groups.head.jobs == 1,
        groups.head.jobKind == "ChargeJob", groups.head.errorClass == "RuntimeError",
        groups.head.normalized == "boom for user <n>", groups.head.status == ErrorStatus.open,
        groups.head.hourly.size == 24, groups.head.hourly.last == 2,
        one.backtrace.size == 2, one.jobs.map(_.id) == List(job.id),
        detail.failures.size == 2)
    },
    test("retry: false fails the job at once, whatever the queue's attempts") {
      for
        w    <- world(List(QueueConfig("hooks", maxAttempts = 5, backoffMillis = 10)))
        job  <- hook(w, "permanent")
        done <- waitForStatus(w.engine, job.id, JobStatus.Failed)
        sent <- w.sent
        f    <- w.engine.store.failures(job.id)
        line <- w.engine.store.timeline(job.id)
      yield assertTrue(done.attempts == 1, sent.size == 1,
        done.error.contains("ArgumentError: no user 7"), f.map(_.retry) == List(false),
        line.exists(_.message.contains("retry: false")),
        !line.exists(_.kind == EventKind.Retrying))
    },
    test("circuits by service: a named service counts the failure; payload service holds jobs") {
      val settings = CircuitSettings(failureRatePercent = 0, consecutiveFailures = 2,
        openSeconds = 30, maxOpenSeconds = 30)
      for
        w      <- world(List(QueueConfig("hooks", maxAttempts = 1)))
        _      <- ok(w.engine.circuits.saveDefaults(settings))
        a      <- hook(w, "fail")
        _      <- waitForStatus(w.engine, a.id, JobStatus.Failed)
        b      <- hook(w, "header")
        _      <- waitForStatus(w.engine, b.id, JobStatus.Failed)
        c      <- hook(w, "fail")
        _      <- waitForStatus(w.engine, c.id, JobStatus.Failed)
        billing <- ok(w.engine.circuits.view("service:billing"))
        ledger <- ok(w.engine.circuits.view("service:ledger"))
        all    <- w.engine.circuits.views
        before <- w.sent.map(_.size)
        held   <- hook(w, "ok", "service" -> "Billing")
        waits  <- waitFor(w.engine, held.id)(j => j.status == JobStatus.Enqueued)
        _      <- ZIO.sleep(300.millis)
        still  <- w.engine.store.get(held.id).map(_.get)
        after  <- w.sent.map(_.size)
        free   <- hook(w, "ok", "service" -> "other")
        _      <- waitForStatus(w.engine, free.id, JobStatus.Succeeded)
      yield assertTrue(
        billing.state == CircuitState.Open, billing.consecutiveFailures == 2,
        ledger.failures == 1, ledger.state == CircuitState.Closed,
        // The failures did not count for the URL's host.
        !all.exists(i => i.host == "127.0.0.1" && i.failures > 0),
        waits.attempts == 0, still.status == JobStatus.Enqueued, still.attempts == 0,
        before == after, billing.lastError.exists(_.contains("RuntimeError")))
    },
    test("an app's failure answer does not count against the host; a plain 5xx does") {
      val settings = CircuitSettings(failureRatePercent = 0, consecutiveFailures = 2,
        openSeconds = 30, maxOpenSeconds = 30)
      for
        w       <- world(List(QueueConfig("hooks", maxAttempts = 1)))
        _       <- ok(w.engine.circuits.saveDefaults(settings))
        answers <- ZIO.foreach(List("broken", "permanent", "broken", "permanent"))(hook(w, _))
        _       <- ZIO.foreachDiscard(answers)(j => waitForStatus(w.engine, j.id, JobStatus.Failed))
        mid     <- w.engine.circuits.views
        next    <- hook(w, "ok")
        _       <- waitForStatus(w.engine, next.id, JobStatus.Succeeded)
        crashes <- ZIO.foreach(List("crash", "crash"))(hook(w, _))
        _       <- ZIO.foreachDiscard(crashes)(j => waitForStatus(w.engine, j.id, JobStatus.Failed))
        host    <- ok(w.engine.circuits.view("127.0.0.1"))
      yield assertTrue(
        !mid.exists(i => i.host == "127.0.0.1" && (i.failures > 0 || i.state != CircuitState.Closed)),
        host.state == CircuitState.Open, host.consecutiveFailures == 2)
    },
    test("a replay of a signed webhook job matches its recorded call") {
      for
        w      <- world()
        _      <- ok(w.engine.webhooks.add(NewWebhookSecret(None)))
        job    <- hook(w, "ok?api_key=k3y")
        _      <- waitForStatus(w.engine, job.id, JobStatus.Succeeded)
        _      <- ZIO.sleep(1100.millis) // a new timestamp, so new signature headers
        r      <- ok(w.engine.rehearsals.run(job.id, RehearsalRequest(), "test"))
        calls  <- w.sent
      yield assertTrue(r.status == RehearsalStatus.Succeeded, r.steps.size == 1,
        r.steps.head.outcome == CallMatch.InOrder, calls.size == 1,
        r.steps.head.target.contains("api_key=***"))
    }
  ).provideSome[Scope](Client.default, Server.defaultWith(_.onAnyOpenPort)) @@ TestKit.aspects @@
    TestAspect.sequential
