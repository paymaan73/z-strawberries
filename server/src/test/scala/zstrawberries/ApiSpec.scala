// The HTTP API, called without a network: requests go straight into the routes.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.TestKit.*
import zstrawberries.api.{ApiRoutes, LiveRoutes, SystemMonitor}
import zstrawberries.engine.*
import zstrawberries.model.*

object ApiSpec extends ZIOSpecDefault:
  val setup = Setup(List(queue("q")), List(JobHandler("wait", _ => ZIO.never)), Nil)

  final case class Answer(code: Int, body: String)

  def call(routes: Routes[Any, Response], request: Request) =
    for
      response <- routes.runZIO(request)
      body     <- response.body.asString
    yield Answer(response.status.code, body)

  def post(path: String, json: String) =
    Request.post(path, Body.fromString(json))
      .addHeader(Header.ContentType(MediaType.application.json))

  def spec = suite("http api")(
    test("GET /system reports the server and its resource usage") {
      for
        dir     <- ZIO.attempt(java.nio.file.Files.createTempDirectory("zs-system"))
        _       <- ZIO.attempt(java.nio.file.Files.writeString(dir.resolve("log-1"), "x" * 100))
        monitor <- SystemMonitor.make(ZIO.succeed("single server"), dir.toString)
        answer  <- call(LiveRoutes.system(monitor), Request.get("/system"))
        info     = answer.body.fromJson[SystemInfo].toOption.get
      yield assertTrue(
        answer.code == 200,
        info.mode == "single server",
        info.cpus > 0,
        info.heapUsed > 0 && info.heapUsed <= info.heapMax,
        info.threads > 0,
        info.dataBytes == 100L,
        info.now >= info.startedAt,
        info.history.nonEmpty && info.history.last == info.current
      )
    },
    test("unique, priority and kill over HTTP: a 409 names the holder, ?priority filters") {
      for
        engine <- TestKit.engine(setup)
        routes  = ApiRoutes.routes(engine)
        body    = """{"queue":"q","handler":"wait","priority":9,"uniqueKey":"inv-1"}"""
        first  <- call(routes, post("/jobs", body))
        job     = first.body.fromJson[Job].toOption.get
        dup    <- call(routes, post("/jobs", body))
        error   = dup.body.fromJson[ApiError.Conflict].toOption
        same   <- call(routes, post("/jobs",
                    """{"queue":"q","handler":"wait","uniqueKey":"inv-1",""" +
                      """"unique":{"onConflict":"ReturnExisting"}}"""))
        bad    <- call(routes, post("/jobs", """{"queue":"q","handler":"wait","priority":12}"""))
        nines  <- call(routes, Request.get(URL.decode("/jobs?priority=9").toOption.get))
        fives  <- call(routes, Request.get(URL.decode("/jobs?priority=5").toOption.get))
        badQ   <- call(routes, Request.get(URL.decode("/jobs?priority=10").toOption.get))
        _      <- waitForStatus(engine, job.id, JobStatus.Running)
        kill   <- call(routes, Request.post(s"/jobs/${job.id}/kill", Body.empty))
        again  <- call(routes, Request.post(s"/jobs/${job.id}/kill", Body.empty))
        killed  = kill.body.fromJson[Job].toOption
      yield assertTrue(
        first.code == 200 || first.code == 201,
        job.priority == 9, job.unique.map(_.key).contains("inv-1"),
        dup.code == 409, error.flatMap(_.jobId).contains(job.id),
        same.body.fromJson[Job].toOption.map(_.id).contains(job.id),
        bad.code == 400,
        nines.body.contains(job.id), !fives.body.contains(job.id), badQ.code == 400,
        kill.code == 200, killed.exists(_.errorCode.contains("killed")),
        again.code == 409
      )
    },
    test("console lines are split like a shell") {
      assertTrue(
        zstrawberries.cli.Cli.words("""enqueue q h a="x y" b='it''s' c=d\ e""") ==
          Right(List("enqueue", "q", "h", "a=x y", "b=its", "c=d e")),
        zstrawberries.cli.Cli.words("  jobs   --limit 5 ") == Right(List("jobs", "--limit", "5")),
        zstrawberries.cli.Cli.words("""topic describe t "open""").isLeft
      )
    },
    test("POST /console runs command line tool commands on the server, never a shell") {
      ZIO.scoped {
        for
          engine <- TestKit.engine(setup)
          port   <- Server.install(ApiRoutes.routes(engine))
          self    = s"http://127.0.0.1:$port"
          console = LiveRoutes.console(self, None, "default")
          run     = (line: String) => Server.install(console) *>
                      ZIO.serviceWithZIO[Client](c => ZIO.scoped(c.batched(
                        Request.post(s"$self/console", Body.fromString(ConsoleRequest(line).toJson)))
                        .flatMap(_.body.asString))).map(_.fromJson[ConsoleResponse].toOption.get)
          made   <- run("""z-strawberries enqueue q wait note="two words" --idempotency-key k1""")
          again  <- run("enqueue q wait --idempotency-key k1 --json")
          queues <- run("queues --url http://example.invalid")
          shell  <- run("rm -rf /")
          watch  <- run("watch")
        yield assertTrue(
          made.exitCode == 0, made.output.contains("Enqueued"),
          again.exitCode == 0, again.output.fromJson[Job].toOption.exists(j => made.output.startsWith(j.id)),
          queues.exitCode == 0, queues.output.contains("q"),
          shell.exitCode == 2, shell.output.startsWith("unknown command"),
          watch.exitCode == 2
        )
      }.provide(Server.defaultWith(_.port(0)), Client.default)
    },
    test("a body sent as a form (curl -d without a Content-Type) gets a plain JSON message") {
      ZIO.scoped {
        for
          engine <- TestKit.engine(setup)
          port   <- Server.install(ApiRoutes.routes(engine))
          answer <- ZIO.serviceWithZIO[Client](c => ZIO.scoped(c.batched(
                      Request.post(s"http://127.0.0.1:$port/jobs", Body.fromString("""{"queue":"q","handler":"wait"}"""))
                        .addHeader(Header.ContentType(MediaType.application.`x-www-form-urlencoded`)))
                      .flatMap(r => r.body.asString.map(r.status.code -> _))))
        yield assertTrue(
          answer._1 == 400,
          answer._2 == """{"message":"send the body as JSON with Content-Type: application/json"}"""
        )
      }.provide(Server.defaultWith(_.port(0)), Client.default)
    },
    test("enqueue answers with the stored job; deleting it while it runs is a 409") {
      for
        engine          <- TestKit.engine(setup)
        routes           = ApiRoutes.routes(engine)
        created <- call(routes, post("/jobs", """{"queue":"q","handler":"wait"}"""))
        job      = created.body.fromJson[Job].toOption.get
        _       <- waitForStatus(engine, job.id, JobStatus.Running)
        delete  <- call(routes, Request.delete(s"/jobs/${job.id}"))
        missing <- call(routes, Request.get("/jobs/nope"))
        noQueue <- call(routes, post("/jobs", """{"queue":"nope","handler":"wait"}"""))
      yield assertTrue(
        created.code == 200,
        delete.code == 409,
        delete.body.contains("is running"),
        missing.code == 404,
        noQueue.code == 404
      )
    },
    test("GET /queues shows the waiting jobs per lane and the job counts by status") {
      val twoLanes = Setup(List(queue("q", partitions = 2)), setup.handlers, Nil)
      for
        engine <- TestKit.engine(twoLanes)
        routes  = ApiRoutes.routes(engine)
        jobs   <- ZIO.foreach(List("a", "a", "a"))(k => enqueue(engine, request("q", "wait")
                    .copy(key = Some(k))))
        _      <- waitForStatus(engine, jobs.head.id, JobStatus.Running)
        // The store says Running a moment before the runner registers the job, so ask again
        // until the running count has caught up.
        answer <- call(routes, Request.get("/queues"))
                    .repeatUntil(_.body.fromJson[List[QueueInfo]].exists(_.head.running == 1))
        info    = answer.body.fromJson[List[QueueInfo]].toOption.get.head
      yield assertTrue(
        answer.code == 200,
        info.lanes.size == 2,
        info.lanes.sorted == List(0, 2), // same key: one lane runs one job, two wait
        info.waiting == 2,
        info.running == 1,
        info.counts == Map("Running" -> 1, "Enqueued" -> 2)
      )
    },
    test("a request that can not be read answers the documented JSON error, not an HTML page") {
      for
        engine <- TestKit.engine(setup)
        routes  = ApiRoutes.routes(engine)
        asked   = List(
                    post("/jobs", "{bad"),
                    post("/jobs", """{"queue":"q"}"""),
                    post("/jobs", """{"queue":"q","handler":"wait","payload":{"n":5}}"""),
                    post("/jobs", """{"queue":"q","handler":"wait","delaySeconds":"soon"}"""),
                    post("/jobs/retry", """{"statuses":["Bogus"]}"""),
                    Request.get(URL.decode("/usage?limit=abc").toOption.get),
                    Request.get(URL.decode("/usage?running=maybe").toOption.get)
                  )
        answers <- ZIO.foreach(asked)(call(routes, _))
        messages = answers.map(_.body.fromJson[Map[String, String]].toOption.flatMap(_.get("message")))
        script  <- call(routes, post("/scripts", """{"name":"x1","language":"python","code":"print(1)"}"""))
      yield assertTrue(
        answers.forall(_.code == 400),
        messages.forall(_.isDefined),
        messages(0).exists(_.startsWith("the body is not valid JSON")),
        messages(1).contains("handler is missing"),
        messages(2).contains("payload values are strings: 'n' is not (put numbers, true and false in quotes)"),
        messages(3).contains("delaySeconds must be a whole number"),
        messages(5).contains("limit must be a whole number, not 'abc'"),
        messages(6).contains("running must be true or false, not 'maybe'"),
        // the language is read in any case: here scripts are off, so 409 (not a 400 about the body)
        script.code == 409
      )
    },
    test("unknown filter values are errors, not an empty list") {
      for
        engine  <- TestKit.engine(setup)
        routes   = ApiRoutes.routes(engine)
        status  <- call(routes, Request.get(URL.decode("/jobs?status=Bogus").toOption.get))
        queue   <- call(routes, Request.get(URL.decode("/jobs?queue=nope").toOption.get))
        usageQ  <- call(routes, Request.get(URL.decode("/usage?queue=nope").toOption.get))
        zero    <- call(routes, Request.get(URL.decode("/usage?limit=0").toOption.get))
        good    <- call(routes, Request.get(URL.decode("/jobs?status=running&queue=q").toOption.get))
      yield assertTrue(
        status.code == 400, status.body.contains("unknown status 'Bogus' (Scheduled, Waiting, Enqueued"),
        queue.code == 404, queue.body.contains("no queue named 'nope'"),
        usageQ.code == 404,
        zero.code == 400, zero.body.contains("limit must be at least 1"),
        good.code == 200
      )
    },
    test("GET /jobs pages with offset and finds jobs with q") {
      for
        engine <- TestKit.engine(Setup(List(queue("q")), List(JobHandler("noop", _ => ZIO.unit)), Nil))
        routes  = ApiRoutes.routes(engine)
        _      <- engine.jobs.enqueueMany(BulkEnqueue("q", "noop", (1 to 30).toList.map(i => Map("row" -> s"r$i"))))
                    .mapError(e => RuntimeException(e.message))
        all    <- call(routes, Request.get(URL.decode("/jobs?limit=100").toOption.get)).map(_.body.fromJson[List[Job]].toOption.get)
        page2  <- call(routes, Request.get(URL.decode("/jobs?limit=10&offset=10").toOption.get)).map(_.body.fromJson[List[Job]].toOption.get)
        found  <- call(routes, Request.get(URL.decode("/jobs?q=R17").toOption.get)).map(_.body.fromJson[List[Job]].toOption.get)
      yield assertTrue(
        all.size == 30,
        page2.map(_.id) == all.slice(10, 20).map(_.id),
        found.map(_.payload("row")) == List("r17")
      )
    },
    test("the OpenAPI document lists the endpoints") {
      for
        docs <- call(ApiRoutes.docs, Request.get("/openapi.json"))
      yield assertTrue(
        docs.code == 200,
        docs.body.contains("/jobs/{id}/stop"),
        docs.body.contains("EnqueueRequest"),
        docs.body.contains("/alerts/channels/{channelName}/test")
      )
    }
  ) @@ TestKit.aspects
