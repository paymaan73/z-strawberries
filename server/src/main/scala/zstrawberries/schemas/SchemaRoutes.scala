// The payload schema API of one project, answered by the engine that runs it (in a cluster:
// the project's leader; other nodes forward the call there). Changes go to the project's
// log and, as every change through the API, to the audit log.
package zstrawberries.schemas

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.engine.Engine
import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object SchemaRoutes:
  def routes(engine: Engine): Routes[Any, Response] =
    val schemas = engine.schemas
    val E = SchemaEndpoints
    val documented = Routes(
      E.list.implement(_ => schemas.summaries),
      E.get.implement(schemas.view),
      E.history.implement(schemas.history),
      E.edit.implement((h, req) => schemas.edit(h, req)),
      E.pin.implement((h, req) => schemas.pin(h, req)),
      E.unpin.implement(schemas.unpin),
      E.saveSettings.implement((h, s) => schemas.saveSettings(h, s)),
      E.removeSettings.implement(schemas.removeSettings)
    )
    // A JSON Schema document has any shape, so these two read and write it themselves.
    val documents = Routes(
      Method.GET / "schemas" / string("handler") / "export" -> handler {
        (h: String, req: Request) =>
          val version = req.queryParam("version").map(_.trim).filter(_.nonEmpty)
          version.map(_.toIntOption) match
            case Some(None) => ZIO.succeed(error(BadRequest("version must be a number")))
            case v =>
              schemas.exported(h, v.flatten).fold(error, doc => Response.json(doc.toJsonPretty))
      },
      Method.POST / "schemas" / string("handler") / "import" -> handler {
        (h: String, req: Request) =>
          req.body.asString.orElseSucceed("").flatMap { text =>
            text.fromJson[Json] match
              case Left(e) => ZIO.succeed(error(BadRequest(s"the body is not JSON: $e")))
              case Right(doc) =>
                schemas.imported(h, doc).fold(error, v => Response.json(v.toJson))
          }
      }
    )
    documented ++ documents

  private def error(e: ApiError): Response =
    val status = e match
      case _: NotFound   => Status.NotFound
      case _: BadRequest => Status.BadRequest
      case _: Conflict   => Status.Conflict
      case _: Rejected   => Status.TooManyRequests
      case _: Invalid    => Status.UnprocessableEntity
    Response.json(s"""{"message":${Json.Str(e.message).toJson}}""").status(status)
