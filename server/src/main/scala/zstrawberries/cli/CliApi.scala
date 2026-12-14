// The HTTP calls of the command line tool. It talks to the server like any other client,
// so it works against a local server, a remote one, or any node of a cluster.
package zstrawberries.cli

import zio.*
import zio.http.*
import zio.json.*
import zio.stream.ZPipeline

/** A failed command: the message is printed and the tool exits with `code`. */
final case class CliError(message: String, code: Int = 1)

final class CliApi(base: String, apiKey: Option[String], client: Client, project: Option[String] = None):
  /** The project these calls go to, as org/project (None: the server's default/default). */
  def projectName: Option[String] = project

  def get(path: String): IO[CliError, String]                 = call(Method.GET, path, None)
  def post(path: String, body: String = "{}"): IO[CliError, String] = call(Method.POST, path, Some(body))
  def delete(path: String): IO[CliError, String]              = call(Method.DELETE, path, None)
  def put(path: String, body: String): IO[CliError, String]   = call(Method.PUT, path, Some(body))

  /** Reads JSON into a model type. */
  def as[A: JsonDecoder](text: String): IO[CliError, A] =
    ZIO.fromEither(text.fromJson[A]).mapError(e => CliError(s"unexpected answer from the server: $e"))

  /** Calls `onEvent` with the data of every Server-Sent Event until interrupted (Ctrl+C). */
  def stream(path: String)(onEvent: String => UIO[Unit]): IO[CliError, Unit] =
    ZIO.scoped {
      for
        response <- client.request(request(Method.GET, path, None)).mapError(unreachable)
        _        <- ZIO.when(!response.status.isSuccess)(failure(response))
        _        <- response.body.asStream
                      .via(ZPipeline.utf8Decode >>> ZPipeline.splitLines)
                      .collect { case line if line.startsWith("data:") => line.drop(5).trim }
                      .foreach(onEvent)
                      .mapError(unreachable)
      yield ()
    }

  private def call(method: Method, path: String, body: Option[String]): IO[CliError, String] =
    client.batched(request(method, path, body)).mapError(unreachable).flatMap { response =>
      if response.status.isSuccess then response.body.asString.mapError(unreachable)
      else failure(response)
    }

  private def request(method: Method, path: String, body: Option[String]): Request =
    val url  = URL.decode(base.stripSuffix("/") + path).getOrElse(URL.root)
    val auth = apiKey.map(k => Headers("Authorization" -> s"Bearer $k")).getOrElse(Headers.empty) ++
      project.map(p => Headers("X-Project" -> p)).getOrElse(Headers.empty)
    Request(method = method, url = url, body = body.fold(Body.empty)(Body.fromString(_)))
      .addHeaders(auth ++ Headers("Content-Type" -> "application/json", "Accept" -> "application/json"))

  // The API's errors look like {"message":"..."}; show the status code and that message.
  private def failure(response: Response): IO[CliError, Nothing] =
    response.body.asString.orElseSucceed("").flatMap { text =>
      val message = text.fromJson[Map[String, String]].toOption.flatMap(_.get("message")).getOrElse(text)
      ZIO.fail(CliError(s"${response.status.code}: $message"))
    }

  private def unreachable(error: Throwable) =
    CliError(s"cannot reach $base (${Option(error.getMessage).getOrElse(error.toString)})")
