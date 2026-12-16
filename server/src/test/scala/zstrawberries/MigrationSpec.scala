// Copying jobs in from other job systems through a Redis layout: the layouts that come with
// the server (Sidekiq, Bull, Resque), a layout written for a made-up system, layout checks,
// and that Redis is only read. The Redis tests start their own redis-server on a free port and
// are skipped where it is not installed.
package zstrawberries

import java.net.ServerSocket
import scala.jdk.CollectionConverters.*
import redis.clients.jedis.Jedis
import zio.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zio.test.TestAspect.*
import zstrawberries.TestKit.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.model.SourceState.*
import zstrawberries.store.InMemoryStore

object MigrationSpec extends ZIOSpecDefault:
  val handlers = List("welcome_mailer", "invoice", "send-welcome", "noop", "resize_image").map(n => JobHandler(n, _ => ZIO.never))

  def target: ZIO[Scope, Throwable, Engine] =
    InMemoryStore.make().flatMap(store =>
      engine(Setup(List(queue("mailers", 1), queue("emails", 1), queue("default", 1), queue("media", 1)), handlers, Nil), store))

  def installed: Boolean =
    scala.util.Try(ProcessBuilder("redis-server", "--version").start().waitFor() == 0).getOrElse(false)

  /** A fresh redis-server on a free port, stopped at the end of the scope. */
  def redis: ZIO[Scope, Throwable, Int] =
    for
      port <- ZIO.attempt { val s = ServerSocket(0); try s.getLocalPort finally s.close() }
      _    <- ZIO.acquireRelease(ZIO.attempt(
                ProcessBuilder("redis-server", "--port", port.toString, "--save", "", "--appendonly", "no").start()))(p =>
                ZIO.succeed(p.destroy()))
      _    <- ZIO.attempt(Jedis("localhost", port).ping()).retry(Schedule.spaced(100.millis) && Schedule.recurs(50))
    yield port

  def on[A](port: Int)(f: Jedis => A): Task[A] =
    ZIO.attemptBlocking { val j = Jedis("localhost", port); try f(j) finally j.close() }

  // A day ahead: set when the suite is built, which in a long run can be minutes before a
  // test runs, so the times "now + 2 min" must still be in the future then.
  val now = java.lang.System.currentTimeMillis() + 86400000L

  def sidekiq(j: Jedis, ns: String = ""): Unit =
    j.sadd(ns + "queues", "mailers", "default")
    j.lpush(ns + "queue:mailers",
      """{"class":"WelcomeMailerJob","args":[{"email":"sara@example.com","name":"Sara"}],"jid":"a1","queue":"mailers","retry":true}""",
      """{"class":"WelcomeMailerJob","args":[{"email":"ali@example.com","name":"Ali"}],"jid":"a2","queue":"mailers","retry":true}""")
    j.lpush(ns + "queue:default",
      """{"class":"ActiveJob::QueueAdapters::SidekiqAdapter::JobWrapper","wrapped":"InvoiceJob","queue":"default","args":[{"job_class":"InvoiceJob","arguments":[42,"pdf"],"_aj_globalid":"x"}],"jid":"b1"}""")
    j.zadd(ns + "schedule", (now + 3600000) / 1000.0,
      """{"class":"WelcomeMailerJob","args":[{"email":"mina@example.com"}],"jid":"c1","queue":"mailers"}""")
    j.zadd(ns + "retry", (now + 60000) / 1000.0,
      """{"class":"ReportJob","args":[7],"jid":"d1","queue":"default","retry_count":2,"error_message":"boom"}""")
    j.sadd(ns + "processes", "web.1:4242:abc")
    j.hset(ns + "web.1:4242:abc:work", "tid1",
      """{"queue":"mailers","payload":"{\"class\":\"WelcomeMailerJob\",\"args\":[{\"email\":\"reza@example.com\"}],\"jid\":\"e1\",\"queue\":\"mailers\"}","run_at":1}""")
    j.zadd(ns + "dead", 1.0, """{"class":"X","args":[],"jid":"z"}""")

  def bull(j: Jedis): Unit =
    j.set("bull:emails:id", "3")
    def job(id: String, fields: Map[String, String]) = j.hset(s"bull:emails:$id", fields.asJava)
    job("1", Map("name" -> "send-welcome", "data" -> """{"to":"sara@example.com","plan":"pro"}""", "timestamp" -> now.toString, "opts" -> "{}", "attemptsMade" -> "0"))
    job("2", Map("name" -> "send-welcome", "data" -> """{"to":"ali@example.com"}""", "timestamp" -> now.toString, "delay" -> "600000", "opts" -> """{"delay":600000}"""))
    job("3", Map("name" -> "digest", "data" -> """{"week":51}""", "timestamp" -> now.toString, "opts" -> "{}", "attemptsMade" -> "1"))
    j.lpush("bull:emails:wait", "1")
    j.zadd("bull:emails:delayed", (now + 600000).toDouble * 4096, "2")
    j.lpush("bull:emails:active", "3")

  def resque(j: Jedis): Unit =
    j.sadd("resque:queues", "media")
    j.rpush("resque:queue:media",
      """{"class":"ResizeImage","args":["photo-1.png",640]}""",
      """{"class":"ResizeImage","args":["photo-2.png",320]}""")

  // A job system nobody has heard of: each queue a zset of job ids scored by when they run
  // (in ms), each job JSON text at its own key, the running ones in one hash.
  val acme = RedisLayout("acme", "a made-up job system",
    List(
      JobSource("acme:{queue}:pending", "zset", Scheduled, byId = Some("acme:job:{id}")),
      JobSource("acme:running", "hash", Active)
    ),
    JobFields(handler = List("task.name"), payload = List("task.params"), id = List("@id", "uid"),
      queue = List("lane"), attempts = List("tries"), runAt = List("@score")))

  def acmeData(j: Jedis): Unit =
    j.zadd("acme:media:pending", (now + 120000).toDouble, "j1")
    j.zadd("acme:media:pending", (now + 240000).toDouble, "j2")
    j.zadd("acme:media:pending", (now + 360000).toDouble, "gone") // its job key is missing
    j.set("acme:job:j1", """{"task":{"name":"resize_image","params":{"file":"a.png","w":640}},"tries":1}""")
    j.set("acme:job:j2", """{"task":{"name":"resize_image","params":{"file":"b.png","w":320}},"tries":0}""")
    j.hset("acme:running", "worker-1", """{"uid":"r9","lane":"media","task":{"name":"resize_image","params":{"file":"c.png"}}}""")
    j.set("acme:other:pending", "not a zset") // matches the pattern, another type: left alone

  def connect(port: Int, layout: RedisLayout) = MigrationConnect(s"redis://localhost:$port", layout)
  def request(port: Int, layout: RedisLayout) = MigrationRequest(s"redis://localhost:$port", layout)

  def run[A](io: IO[ApiError, A]): Task[A] = io.mapError(e => RuntimeException(e.message))

  /** Every key with its value as Redis DUMPs it, to see that nothing changed. */
  def snapshot(j: Jedis): Map[String, Seq[Byte]] =
    j.keys("*").asScala.toList.map(k => k -> j.dump(k).toSeq).toMap

  val reads = Set("scan", "type", "llen", "lrange", "zcard", "zrange", "sscan", "hscan", "hgetall", "get",
    "info", "ping", "select", "auth", "hello", "config|resetstat")

  def spec = suite("copying jobs in from other job systems")(
    test("paths read nested JSON, JSON inside text, and array items") {
      val job = """{"args":[{"job_class":"X","arguments":[{"to":"a@b.c"}]}],"payload":"{\"jid\":\"j9\"}"}""".fromJson[Json].toOption.get
      assertTrue(
        Migration.at(job, "args.0.arguments.0.to").contains(Json.Str("a@b.c")),
        Migration.at(job, "payload.jid").contains(Json.Str("j9")),
        Migration.at(job, "args.5").isEmpty, Migration.at(job, "nope.x").isEmpty
      )
    },
    test("payloads: objects, argument lists, ActiveJob keys left out") {
      def p(s: String) = Migration.payloadOf(s.fromJson[Json].toOption.get)
      assertTrue(
        p("""[{"email":"a@b.c","n":3,"vip":true}]""") == Map("email" -> "a@b.c", "n" -> "3", "vip" -> "true"),
        p("""[42,"pdf",{"x":1}]""") == Map("arg1" -> "42", "arg2" -> "pdf", "arg3" -> """{"x":1}"""),
        p("""{"to":"a","_aj_symbol_keys":[]}""") == Map("to" -> "a"),
        p("null") == Map.empty[String, String]
      )
    },
    test("handlers match by name in other spellings") {
      for e <- target
      yield assertTrue(
        Migration.matching(e, "WelcomeMailerJob").contains("welcome_mailer"),
        Migration.matching(e, "Billing::InvoiceWorker").contains("invoice"),
        Migration.matching(e, "SendWelcome").contains("send-welcome"),
        Migration.matching(e, "ReportJob").isEmpty
      )
    },
    test("glob patterns: {queue} and * match anything, other glob characters are literal") {
      assertTrue(
        Migration.glob("bull:{queue}:wait") == "bull:*:wait",
        Migration.glob("*:work") == "*:work",
        Migration.glob("a?[b]") == "a\\?\\[b\\]"
      )
    },
    test("the layouts that come with the server are valid; a bad layout says what is wrong") {
      def bad(l: RedisLayout) = Migration.check(l).left.toOption.getOrElse("")
      val base = Migration.resque
      assertTrue(
        Migration.layouts.forall(Migration.check(_).isRight),
        bad(base.copy(name = "Bad Name")).contains("name"),
        bad(base.copy(sources = Nil)).contains("at least one source"),
        bad(base.copy(sources = List(JobSource("q:{queue}", "stream", Waiting)))).contains("kind is one of"),
        bad(base.copy(sources = List(JobSource("jobs", "list", Waiting)))).contains("no queue"),
        bad(base.copy(sources = List(JobSource("q:{queue}", "list", Waiting, byId = Some("job:x"))))).contains("{id}"),
        bad(base.copy(fields = base.fields.copy(handler = Nil))).contains("handler"),
        bad(base.copy(fields = base.fields.copy(payload = List("args..x")))).contains("empty path")
      )
    },
    test("a bad URL or layout is refused; the password never shows") {
      for
        e <- target
        a <- Migration.scan(e, MigrationConnect("http://x", Migration.sidekiq)).flip
        b <- Migration.scan(e, MigrationConnect("redis://:s3cret@127.0.0.1:1", Migration.sidekiq)).flip
        c <- Migration.scan(e, MigrationConnect("redis://localhost:1", Migration.sidekiq.copy(name = ""))).flip
      yield assertTrue(a.message.contains("redis://"), b.message.contains("127.0.0.1:1"), !b.message.contains("s3cret"),
        c.message.contains("name"))
    },
    suite("with redis-server")(
      test("Sidekiq: queues, ActiveJob, schedule, retries and running jobs") {
        for
          port <- redis
          _    <- on(port)(sidekiq(_))
          e    <- target
          s    <- run(Migration.scan(e, connect(port, Migration.sidekiq)))
          mailers = s.queues.find(_.name == "mailers").get
        yield assertTrue(
          s.total == 6, s.layout == "sidekiq",
          s.sources.map(f => (f.key, f.jobs)) == List("queue:{queue}" -> 3, "schedule" -> 1, "retry" -> 1, "*:work" -> 1),
          mailers.counts == Map("Waiting" -> 2, "Scheduled" -> 1, "Active" -> 1),
          mailers.target.contains("mailers"),
          s.handlers.find(_.name == "WelcomeMailerJob").flatMap(_.target).contains("welcome_mailer"),
          s.handlers.find(_.name == "InvoiceJob").flatMap(_.target).contains("invoice"),
          s.handlers.find(_.name == "ReportJob").exists(_.target.isEmpty),
          s.notes.exists(_.contains("running"))
        )
      },
      test("Sidekiq: copies once, with payloads, run times and matched handlers") {
        for
          port <- redis
          _    <- on(port)(sidekiq(_))
          e    <- target
          req   = request(port, Migration.sidekiq).copy(handlers = Map("ReportJob" -> "noop"))
          dry  <- run(Migration.run(e, req.copy(dryRun = true)))
          none <- e.store.list(None, None, 100)
          r1   <- run(Migration.run(e, req))
          r2   <- run(Migration.run(e, req))
          jobs <- e.store.list(None, None, 100)
          sara  = jobs.find(_.payload.get("email").contains("sara@example.com")).get
          inv   = jobs.find(_.handler == "invoice").get
          later = jobs.find(_.payload.get("email").contains("mina@example.com")).get
        yield assertTrue(
          dry.imported == 5, none.isEmpty,
          r1.imported == 5, r1.skippedWhy == Map("Active not chosen" -> 1),
          r2.imported == 0, r2.existing == 5, jobs.size == 5,
          sara.queue == "mailers", sara.handler == "welcome_mailer", sara.payload("name") == "Sara",
          sara.idempotencyKey.contains("sidekiq:mailers:a1"),
          inv.payload == Map("arg1" -> "42", "arg2" -> "pdf"),
          later.status == JobStatus.Scheduled, later.runAt.exists(t => t > now + 3500000 && t < now + 3700000)
        )
      },
      test("Sidekiq with a namespace: the same layout with the keys changed") {
        val ns = Migration.sidekiq.copy(name = "sidekiq-ns",
          sources = Migration.sidekiq.sources.map(s => s.copy(key = "myapp:" + s.key)))
        for
          port <- redis
          _    <- on(port)(sidekiq(_, "myapp:"))
          e    <- target
          s    <- run(Migration.scan(e, connect(port, ns)))
          bare <- run(Migration.scan(e, connect(port, Migration.sidekiq)))
        yield assertTrue(s.total == 6, bare.sources.find(_.key == "queue:{queue}").exists(_.jobs == 0))
      },
      test("Bull: queues from keys, job hashes by id, delayed run times") {
        for
          port <- redis
          _    <- on(port)(bull)
          e    <- target
          s    <- run(Migration.scan(e, connect(port, Migration.bull)))
          r    <- run(Migration.run(e, request(port, Migration.bull)
                    .copy(handlers = Map("digest" -> "noop"), states = SourceState.values.toList)))
          jobs <- e.store.list(None, None, 100)
          later = jobs.find(_.payload.get("to").contains("ali@example.com")).get
        yield assertTrue(
          s.total == 3, s.queues.map(_.name) == List("emails"),
          s.queues.head.counts == Map("Waiting" -> 1, "Scheduled" -> 1, "Active" -> 1),
          s.handlers.find(_.name == "send-welcome").flatMap(_.target).contains("send-welcome"),
          r.imported == 3, jobs.map(_.queue).toSet == Set("emails"),
          jobs.exists(j => j.handler == "noop" && j.payload == Map("week" -> "51")),
          later.runAt.contains(now + 600000)
        )
      },
      test("Resque: argument lists become arg1, arg2") {
        for
          port <- redis
          _    <- on(port)(resque)
          e    <- target
          r    <- run(Migration.run(e, request(port, Migration.resque)))
          again <- run(Migration.run(e, request(port, Migration.resque)))
          jobs <- e.store.list(None, None, 100)
        yield assertTrue(
          r.imported == 2, again.existing == 2,
          jobs.map(_.payload).toSet == Set(Map("arg1" -> "photo-1.png", "arg2" -> "640"), Map("arg1" -> "photo-2.png", "arg2" -> "320")),
          jobs.forall(j => j.queue == "media" && j.handler == "resize_image")
        )
      },
      test("any other system: a layout written for it reads its jobs") {
        for
          port <- redis
          _    <- on(port)(acmeData)
          e    <- target
          s    <- run(Migration.scan(e, connect(port, acme)))
          r    <- run(Migration.run(e, request(port, acme).copy(states = SourceState.values.toList)))
          jobs <- e.store.list(None, None, 100)
          a     = jobs.find(_.payload.get("file").contains("a.png")).get
          pending = s.sources.head
        yield assertTrue(
          s.total == 3,
          pending.keys == 1, pending.jobs == 2, pending.unreadable == 1, pending.otherType == 1,
          pending.problem.exists(_.contains("acme:job:gone")),
          s.notes.exists(_.contains("of this layout")),
          r.imported == 3,
          a.queue == "media", a.handler == "resize_image", a.payload == Map("file" -> "a.png", "w" -> "640"),
          a.runAt.contains(now + 120000), a.idempotencyKey.contains("acme:media:j1"),
          jobs.exists(j => j.payload.get("file").contains("c.png") && j.idempotencyKey.contains("acme:media:r9"))
        )
      },
      test("Redis is only read: every key is the same after, and only read commands ran") {
        for
          port   <- redis
          _      <- on(port) { j => sidekiq(j); bull(j); resque(j); acmeData(j) }
          before <- on(port)(snapshot)
          _      <- on(port)(_.configResetStat())
          e      <- target
          _      <- ZIO.foreachDiscard(Migration.layouts :+ acme)(l =>
                      run(Migration.scan(e, connect(port, l))) *>
                        run(Migration.run(e, request(port, l).copy(states = SourceState.values.toList)).ignore))
          stats  <- on(port)(_.info("commandstats"))
          after  <- on(port)(snapshot)
          ran     = stats.linesIterator.collect { case l if l.startsWith("cmdstat_") => l.drop(8).takeWhile(_ != ':') }.toSet
        yield assertTrue(before.nonEmpty, after == before, ran.nonEmpty, (ran -- reads - "client|setinfo").isEmpty)
      },
      test("a queue mapped to one this project does not have is refused before anything is copied") {
        for
          port <- redis
          _    <- on(port)(bull)
          e    <- target
          err  <- Migration.run(e, request(port, Migration.bull).copy(queues = Map("emails" -> "nope"))).flip
          jobs <- e.store.list(None, None, 100)
        yield assertTrue(err.message.contains("nope"), jobs.isEmpty)
      }
    ) @@ (if installed then identity else ignore) @@ withLiveClock @@ sequential
  ) @@ timeout(180.seconds)
