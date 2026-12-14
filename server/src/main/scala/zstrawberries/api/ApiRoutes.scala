// The API endpoints implemented with the engine, plus OpenAPI JSON and Swagger UI.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.http.endpoint.openapi.*
import zstrawberries.engine.Engine
import zstrawberries.model.*

object ApiRoutes:
  def routes(engine: Engine): Routes[Any, Response] =
    val jobs = engine.jobs
    Routes(
      Endpoints.enqueue.implement(req => jobs.enqueue(req)),
      Endpoints.listJobs.implement { (queue, status, limit) =>
        ZIO.fromEither(parseStatus(status)).flatMap { s =>
          jobs.list(queue, s, limit.getOrElse(100))
        }.orElseSucceed(Nil)
      },
      Endpoints.getJob.implement(id => jobs.details(id)),
      Endpoints.deleteJob.implement(id => jobs.delete(id).as(Ack(s"job $id deleted"))),
      Endpoints.stopJob.implement(id => jobs.stop(id)),
      Endpoints.interruptJob.implement(id => jobs.interrupt(id)),
      Endpoints.listQueues.implement(_ => engine.queues.infos),
      Endpoints.listHandlers.implement(_ => ZIO.succeed(engine.handlerNames)),
      Endpoints.listTopics.implement(_ => ZIO.succeed(engine.topics.infos)),
      Endpoints.publish.implement((name, req) => engine.topics.publish(name, req.payload)),
      Endpoints.race.implement(req => engine.races.start(req)),
      Endpoints.flow.implement(req => engine.flows.start(req))
    ) ++ docs

  val openApi: OpenAPI = OpenAPIGen.fromEndpoints("z-strawberries API", "1.0", Endpoints.all)

  // GET /openapi.json and the Swagger UI at GET /docs
  private def docs: Routes[Any, Response] =
    Routes(
      Method.GET / "openapi.json" -> handler(Response.json(openApi.toJsonPretty))
    ) ++ SwaggerUI.routes("docs", openApi)

  private def parseStatus(text: Option[String]): Either[String, Option[JobStatus]] =
    text match
      case None       => Right(None)
      case Some(name) =>
        JobStatus.values.find(_.toString.equalsIgnoreCase(name)).map(Some(_)).toRight(name)
