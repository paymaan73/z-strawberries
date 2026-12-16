// An in-process S3 for the backup tests: PUT, GET, DELETE and ListObjectsV2 (path style),
// kept in a Ref so tests can damage objects. Like S3 it checks every request's SigV4
// signature (recomputed from what arrived) and the payload checksum of uploads.
package zstrawberries

import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.http.*
import zstrawberries.backup.SigV4

object FakeS3:
  val accessKey = "test-access"
  val secretKey = "test-secret-not-real"
  val bucket    = "backups"

  final case class Running(port: Int, objects: Ref[Map[String, Chunk[Byte]]], requests: Ref[Int])

  /** Starts it on a free port for the scope. `pageSize` makes listings paginate. */
  def start(pageSize: Int = 1000): ZIO[Scope, Throwable, Running] =
    for
      objects  <- Ref.make(Map.empty[String, Chunk[Byte]])
      requests <- Ref.make(0)
      env      <- Server.defaultWith(_.port(0)).build
      port     <- Server.install(routes(objects, requests, pageSize)).provideEnvironment(env)
    yield Running(port, objects, requests)

  private def xmlError(status: Status, code: String): Response =
    Response(
      status,
      body = Body.fromString(s"<Error><Code>$code</Code><Message>$code</Message></Error>")
    )

  private def routes(objects: Ref[Map[String, Chunk[Byte]]], requests: Ref[Int], pageSize: Int) =
    Routes(Method.ANY / trailing -> handler { (path: Path, req: Request) =>
      for
        _    <- requests.update(_ + 1)
        body <- req.body.asChunk.orDie
        resp <- ZIO.succeed(answer(path, req, body, objects, pageSize)).flatten
      yield resp
    })

  private def answer(
      path: Path,
      req: Request,
      body: Chunk[Byte],
      objects: Ref[Map[String, Chunk[Byte]]],
      pageSize: Int
  ): UIO[Response] =
    val segments = path.segments.toList
    val key      = segments.drop(1).mkString("/")
    val sha      = req.rawHeader("x-amz-content-sha256").getOrElse("")
    if !signed(req) then ZIO.succeed(xmlError(Status.Forbidden, "SignatureDoesNotMatch"))
    else if segments.headOption != Some(bucket) then
      ZIO.succeed(xmlError(Status.NotFound, "NoSuchBucket"))
    else if req.method == Method.PUT && SigV4.hex(SigV4.sha256(body.toArray)) != sha then
      ZIO.succeed(xmlError(Status.BadRequest, "XAmzContentSHA256Mismatch"))
    else
      req.method match
        case Method.PUT    => objects.update(_.updated(key, body)).as(Response.ok)
        case Method.DELETE => objects.update(_ - key).as(Response.status(Status.NoContent))
        case Method.GET if key.isEmpty =>
          val prefix = req.url.queryParam("prefix").getOrElse("")
          val after  = req.url.queryParam("continuation-token").getOrElse("")
          objects.get.map { all =>
            val keys = all.keys.toList.filter(k => k.startsWith(prefix) && k > after).sorted
            val page = keys.take(pageSize)
            val more = keys.size > pageSize
            val items = page.map(k =>
              s"<Contents><Key>$k</Key><Size>${all(k).size}</Size></Contents>"
            ).mkString
            val next =
              if more then s"<NextContinuationToken>${page.last}</NextContinuationToken>" else ""
            Response(body =
              Body.fromString(
                s"""<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>""" +
                  s"""<IsTruncated>$more</IsTruncated>""" +
                  s"$items$next</ListBucketResult>"
              )
            )
          }
        case Method.GET =>
          objects.get.map(_.get(key).fold(xmlError(Status.NotFound, "NoSuchKey"))(b =>
            Response(body = Body.fromChunk(b))
          ))
        case _ => ZIO.succeed(xmlError(Status.MethodNotAllowed, "MethodNotAllowed"))

  // Recomputes the signature from the request as it arrived (host header included).
  private def signed(req: Request): Boolean =
    req.rawHeader("Authorization").exists { auth =>
      val parts = auth.stripPrefix("AWS4-HMAC-SHA256 ").split(", ").map(_.split("=", 2)).collect {
        case Array(k, v) => k -> v
      }.toMap
      val names   = parts.getOrElse("SignedHeaders", "").split(';').toList
      val region  = parts.getOrElse("Credential", "").split('/').lift(2).getOrElse("")
      val headers = names.map(n => n -> req.rawHeader(n).getOrElse("")).toMap
      val query   = req.url.queryParams.map.toList.flatMap((k, vs) => vs.map(k -> _))
      val date    = req.rawHeader("x-amz-date").getOrElse("")
      val again = SigV4.authorization(
        req.method.name,
        req.url.path.encode,
        query,
        headers,
        req.rawHeader("x-amz-content-sha256").getOrElse(""),
        date,
        region,
        accessKey,
        secretKey
      )
      again == auth
    }

  def text(bytes: Chunk[Byte]): String = String(bytes.toArray, UTF_8)
