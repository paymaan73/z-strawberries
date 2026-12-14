// The organization and its projects over HTTP: the calls that manage the projects, and the
// dispatcher that sends every other API call to its project. A call names its project with
// the path prefix /projects/<project>, the X-Project header, or the zs_project cookie (set
// by the dashboard's project picker); without any of them it goes to the built-in "default".
package zstrawberries.api

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.http.*
import zstrawberries.engine.{ProjectDirectory, Projects}
import zstrawberries.model.ApiError.*

object ProjectRoutes:
  val header     = "X-Project"
  val cookieName = "zs_project"

  /** How a project answers one of its requests. */
  type Answer = Request => ZIO[Client & Scope, Nothing, Response]

  def manage(projects: ProjectDirectory[Any]): Routes[Any, Response] =
    Routes(
      Endpoints.getOrg.implement(_ => projects.org),
      Endpoints.listProjects.implement(_ => projects.org.map(_.projects)),
      Endpoints.createProject.implement(req => projects.add(req)),
      Endpoints.getProject.implement(name => projects.project(name)),
      Endpoints.updateProject.implement((name, change) => projects.change(name, change)),
      Endpoints.deleteProject.implement { (name, confirm) =>
        if confirm != name then ZIO.fail(BadRequest(s"confirm must be the project's name, $name"))
        else projects.remove(name)
      }
    )

  /** Every call no other route took: to its project. */
  def dispatch(projects: ProjectDirectory[Answer]): Routes[Client, Response] =
    Routes(
      Method.ANY / trailing -> Handler.fromFunctionZIO[Request] { req =>
        target(req) match
          case Left(problem) => ZIO.succeed(error(Status.BadRequest, problem))
          case Right((name, inner)) =>
            projects.find(name).flatMap {
              case Some(answer) => ZIO.scoped(answer(inner))
              case None => ZIO.succeed(error(Status.NotFound,
                s"no project '$name'; see GET /projects, or create it with POST /projects"))
            }
      }
    )

  /** The routes of one engine as an Answer. */
  def answer(routes: Routes[Client, Response]): Answer = req => routes(req).merge

  /** The project a request is for, and the request as that project's routes see it. */
  def target(req: Request): Either[String, (String, Request)] =
    req.path.segments.toList match
      case "projects" :: project :: rest if rest.nonEmpty =>
        val inner = Path.decode(rest.mkString("/", "/", ""))
        Right((project, req.copy(url = req.url.copy(path = inner))))
      case _ =>
        named(req) match
          case None => Right((Projects.builtInName, req))
          case Some(name) if !name.contains('/') => Right((name, req))
          case Some(name) => Left(s"project '$name': give the project's name only, like shop")

  private def named(req: Request): Option[String] =
    req.rawHeader(header).map(_.trim).filter(_.nonEmpty).orElse(cookie(req))

  private def cookie(req: Request): Option[String] =
    req.rawHeader("Cookie").toList
      .flatMap(_.split(';').map(_.trim))
      .collectFirst { case c if c.startsWith(s"$cookieName=") => c.drop(cookieName.length + 1) }
      .map(value => URLDecoder.decode(value, UTF_8).trim)
      .filter(_.nonEmpty)

  def error(status: Status, message: String): Response =
    Response.json(s"""{"message":${zio.json.ast.Json.Str(message).toString}}""").status(status)
