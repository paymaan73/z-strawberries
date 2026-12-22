// Uploads for stream_import (POST /files, GET /files, DELETE /files/{id}) and the rejected
// rows of a stream_import job as CSV (GET /jobs/{id}/rejects); docs/stream-imports.md.
// Plain routes: an upload is a raw body streamed to disk, and the rejects are not JSON.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.engine.{Engine, UploadProblem, Uploads}
import zstrawberries.model.StreamImports

object FileRoutes:
  /** The files of one project, kept on this node. */
  def routes(uploads: Uploads, project: String): Routes[Any, Response] =
    Routes(
      Method.POST / "files" -> handler { (req: Request) =>
        val name = req.url.queryParam("name").getOrElse("upload")
        val told = req.header(Header.ContentLength).map(_.length)
        if told.exists(_ > uploads.maxBytes) then ZIO.succeed(tooLarge(uploads.maxBytes))
        else
          uploads.save(project, name, req.body.asStream).fold(
            {
              case UploadProblem.TooLarge(max) => tooLarge(max)
              case UploadProblem.Failed(why)   =>
                ProjectRoutes.error(Status.InternalServerError, s"could not keep the file: $why")
            },
            file => Response.json(file.toJson).status(Status.Created))
      },
      Method.GET / "files" -> handler(uploads.list(project).map(list => Response.json(list.toJson))),
      Method.DELETE / "files" / string("id") -> handler { (id: String, _: Request) =>
        uploads.delete(project, id).map(found =>
          if found then Response.json(s"""{"message":"file $id deleted"}""")
          else ProjectRoutes.error(Status.NotFound, s"no file $id"))
      }
    )

  private def tooLarge(max: Long) =
    ProjectRoutes.error(Status.RequestEntityTooLarge,
      s"the file is larger than ${max / 1024 / 1024} MB (ZSTRAWBERRIES_UPLOAD_MAX_MB)")

  /** GET /jobs/{id}/rejects: the rejected rows a stream_import job kept, as CSV. */
  def rejects(engine: Engine): Routes[Any, Response] =
    Routes(
      Method.GET / "jobs" / string("id") / "rejects" -> handler { (id: String, _: Request) =>
        engine.store.get(id).map {
          case None => ProjectRoutes.error(Status.NotFound, s"no job $id")
          case Some(job) if !job.checkpoints.contains(StreamImports.rejects) =>
            ProjectRoutes.error(Status.NotFound, s"job $id has no rejected rows")
          case Some(job) =>
            Response(Status.Ok,
              Headers(Header.ContentType(MediaType.text.csv, charset = Some(Charsets.Utf8)),
                Header.Custom("Content-Disposition",
                  s"""attachment; filename="rejects-${id.take(8)}.csv"""")),
              Body.fromString(StreamImports.csv(StreamImports.rejected(job.checkpoints))))
        }
      }
    )

  /** Request bodies stream (so an upload goes to disk as it arrives); every other request's
    * body is read whole first, up to `maxBytes`, as before (413 above it). */
  def limitBodies[R](maxBytes: Long)(routes: Routes[R, Response]): Routes[R, Response] =
    routes.transform(handle =>
      Handler.scoped[R](Handler.fromFunctionZIO[Request] { req =>
        if isUpload(req) then handle(req)
        else
          val told = req.header(Header.ContentLength).map(_.length)
          if told.exists(_ > maxBytes) then ZIO.succeed(over(maxBytes))
          else
            req.body.asStream.chunks.runFoldWhileZIO(Chunk.empty[Byte])(_.size <= maxBytes)(
              (all, part) => ZIO.succeed(all ++ part)).either.flatMap {
              case Right(all) if all.size <= maxBytes =>
                val body = req.body.contentType.fold(Body.fromChunk(all))(Body.fromChunk(all, _))
                handle(req.copy(body = body))
              case Right(_) => ZIO.succeed(over(maxBytes))
              case Left(e)  => ZIO.succeed(ProjectRoutes.error(Status.BadRequest,
                                 s"could not read the request body: ${e.getMessage}"))
            }
      }))

  private def over(max: Long) =
    ProjectRoutes.error(Status.RequestEntityTooLarge,
      s"the request body is larger than ${max / 1024 / 1024} MB (ZSTRAWBERRIES_MAX_BODY_MB)")

  /** POST /files, also under /projects/<name>. */
  def isUpload(req: Request): Boolean =
    req.method == Method.POST && (req.path.segments.toList match
      case "files" :: Nil                    => true
      case "projects" :: _ :: "files" :: Nil => true
      case _                                 => false)
