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
    test("the OpenAPI document lists the endpoints") {
      for
        docs <- call(ApiRoutes.docs, Request.get("/openapi.json"))
      yield assertTrue(
        docs.code == 200,
        docs.body.contains("/jobs/{id}/stop"),
        docs.body.contains("EnqueueRequest")
      )
    }
  ) @@ TestKit.aspects
