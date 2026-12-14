// The API endpoints implemented with the engine, and (in `docs`) the OpenAPI document and
// its reference page.
package zstrawberries.api

import zio.*
import zio.http.*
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
    )

  // GET /openapi.json (the API description) and GET /docs (its reference page)
  def docs: Routes[Any, Response] =
    Routes(
      Method.GET / "openapi.json" -> handler(Response.json(ApiDocs.jsonText)),
      Method.GET / "docs" -> handler(
        Response(body = Body.fromString(ApiDocs.page))
          .addHeader(Header.ContentType(MediaType.text.html, charset = Some(Charsets.Utf8)))
      )
    )

  private def parseStatus(text: Option[String]): Either[String, Option[JobStatus]] =
    text match
      case None       => Right(None)
      case Some(name) =>
        JobStatus.values.find(_.toString.equalsIgnoreCase(name)).map(Some(_)).toRight(name)
