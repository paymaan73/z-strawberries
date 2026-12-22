// The assistant's HTTP API: ask a question, confirm a pending change, see the setup, and
// read or change the business context. Stateless: the client sends the conversation.
//   GET  /assistant/status    on or off, model, write mode, and what is missing
//   POST /assistant/chat      {messages, project?} -> answer, tool calls, pending action
//   POST /assistant/confirm   {tool, input, project?} -> runs a write tool a person confirmed
//   GET  /assistant/context   the business context and where it comes from
//   PUT  /assistant/context   {text} -> stores it in the log ("" goes back to the file)
package zstrawberries.ai

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.api.ProjectRoutes
import zstrawberries.engine.Projects
import zstrawberries.model.*

final class AiRoutes(
    config: AiConfig,
    tools: AiTools,
    context: BusinessContext,
    assistant: Option[Assistant]):
  import AiRoutes.*

  def routes: Routes[Client, Response] =
    Routes(
      Method.GET / "assistant" / "status" -> handler(status.map(s => Response.json(s.toJson))),
      Method.POST / "assistant" / "chat" -> handler((req: Request) =>
        body[ChatRequest](req)(chat(req, _))),
      Method.POST / "assistant" / "confirm" -> handler((req: Request) =>
        body[ConfirmRequest](req)(confirm(req, _))),
      Method.GET / "assistant" / "context" -> handler(context.info.map(i =>
        Response.json(i.toJson))),
      Method.PUT / "assistant" / "context" -> handler((req: Request) =>
        body[ContextUpdate](req)(u =>
          context.update(u.text).fold(apiError, i => Response.json(i.toJson))))
    )

  def status: UIO[AssistantStatus] =
    context.info.map(i =>
      AssistantStatus(
        assistant.isDefined,
        config.model,
        config.effort,
        config.write,
        config.mcp,
        i.source,
        Option.when(assistant.isEmpty)(setupHelp)))

  private def chat(req: Request, ask: ChatRequest): ZIO[Client, Nothing, Response] =
    assistant match
      case None => ZIO.succeed(error(Status.Conflict, s"the assistant is off. $setupHelp"))
      case Some(a) =>
        a.chat(ask, projectOf(ask.project, req)).fold(
          e => error(Status.fromInt(e.status), e.message),
          answer => Response.json(answer.toJson))

  private def confirm(req: Request, c: ConfirmRequest): ZIO[Client, Nothing, Response] =
    if !config.write then
      ZIO.succeed(error(
        Status.Conflict,
        "write mode is off; set ZSTRAWBERRIES_AI_WRITE=on to allow changes"))
    else if !ToolSpecs.write.exists(_.name == c.tool) then
      ZIO.succeed(error(Status.BadRequest, s"'${c.tool}' is not a write tool"))
    else
      c.input.fromJson[Json.Obj] match
        case Left(_) => ZIO.succeed(error(Status.BadRequest, "input must be a JSON object"))
        case Right(args) =>
          val project = projectOf(c.project, req)
          ZIO.logInfo(s"assistant: confirmed ${tools.describe(c.tool, args, project)}") *>
            tools.call(c.tool, args, project).map(out =>
              Response.json(ConfirmResponse(!out.isError, out.summary, out.text).toJson))

object AiRoutes:
  val setupHelp: String =
    "Set ANTHROPIC_API_KEY on the server and restart it to turn the assistant on (see " +
    "docs/ai.md). " +
      "The MCP server at /mcp works without it."

  /** The project a request is for: in the body, else as the API takes it (X-Project header,
    * the dashboard's project cookie), else the built-in one. */
  def projectOf(named: Option[String], req: Request): String =
    named.map(_.trim).filter(_.nonEmpty)
      .orElse(ProjectRoutes.target(req).toOption.map(_._1))
      .getOrElse(Projects.builtInName)

  private def body[A: JsonDecoder](req: Request)(use: A => ZIO[Client, Nothing, Response])
      : ZIO[Client, Nothing, Response] =
    req.body.asString.orElseSucceed("").flatMap { text =>
      text.fromJson[A] match
        case Right(a) => use(a)
        case Left(e)  => ZIO.succeed(error(Status.BadRequest, s"could not read the request: $e"))
    }

  def error(status: Status, message: String): Response = ProjectRoutes.error(status, message)

  private def apiError(e: ApiError): Response =
    e match
      case ApiError.NotFound(m)   => error(Status.NotFound, m)
      case ApiError.Conflict(m, _) => error(Status.Conflict, m)
      case ApiError.BadRequest(m) => error(Status.BadRequest, m)
      case ApiError.Rejected(m)   => error(Status.TooManyRequests, m)
      case ApiError.Invalid(m, _) => error(Status.UnprocessableEntity, m)
