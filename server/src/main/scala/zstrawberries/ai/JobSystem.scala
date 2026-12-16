// What the AI tools look at: the projects' own API routes, called in-process (no socket).
// Going through the routes keeps one set of rules for people, the dashboard and the AI, and
// makes cluster mode work as is: a project's routes on a node that does not lead it forward
// the call to its leader, like any API call. The server's key rides along for that hop.
package zstrawberries.ai

import zio.*
import zio.http.*
import zio.json.*
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.ProjectDirectory
import zstrawberries.model.*

/** An HTTP answer: status code and body text. */
final case class Reply(status: Int, body: String):
  def ok: Boolean = status >= 200 && status < 300

  /** The API's error message, {"message": ...}, or the body. */
  def message: String =
    body.fromJson[Map[String, String]].toOption.flatMap(_.get("message")).getOrElse(body.take(300))

final class JobSystem(
    projects: ProjectDirectory[Answer],
    server: Routes[Any, Response], // GET /system, GET|POST /quiet, POST /resume, GET /cluster
    serverKey: Option[String]
):
  def org: UIO[OrgInfo] = projects.org

  /** One call to a project's API, as if it came from outside. */
  def project(
      name: String,
      method: Method,
      path: String,
      body: Option[String] = None): ZIO[Client, Nothing, Reply] =
    projects.find(name).flatMap {
      case None         => ZIO.succeed(Reply(404, s"""{"message":"no project '$name'"}"""))
      case Some(answer) => ZIO.scoped(answer(request(method, path, body)).flatMap(read))
    }

  /** One call to a route of this server (node) itself. */
  def node(method: Method, path: String): UIO[Reply] =
    ZIO.scoped(server.runZIO(request(method, path, None)).flatMap(read))

  /** A project's answer decoded as A, or the error message. */
  def get[A: JsonDecoder](name: String, path: String): ZIO[Client, String, A] =
    project(name, Method.GET, path).flatMap(decode[A])

  def decode[A: JsonDecoder](reply: Reply): IO[String, A] =
    if !reply.ok then ZIO.fail(s"${reply.status}: ${reply.message}")
    else ZIO.fromEither(reply.body.fromJson[A]).mapError(e => s"unexpected answer: $e")

  private def request(method: Method, path: String, body: Option[String]): Request =
    val url = URL.decode(path).getOrElse(URL.root)
    val auth = serverKey.map(k => Headers("Authorization" -> s"Bearer $k")).getOrElse(Headers.empty)
    Request(method = method, url = url, body = body.fold(Body.empty)(Body.fromString(_)))
      .addHeaders(auth ++ Headers("Content-Type" -> "application/json"))

  private def read(response: Response): UIO[Reply] =
    response.body.asString.orElseSucceed("").map(Reply(response.status.code, _))
