// Puts the AI parts together for Main: the tools on the job system, the MCP server, the
// business context and (with ANTHROPIC_API_KEY) the assistant. The routes it returns go
// behind the API keys like every other API route. The Slack app uses the same parts.
package zstrawberries.ai

import zio.*
import zio.http.*
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.ProjectDirectory

/** What the MCP server, the assistant's routes and the Slack app share. */
final case class AiParts(
    config: AiConfig,
    system: JobSystem,
    tools: AiTools,
    context: BusinessContext,
    assistant: Option[Assistant])

object AiSetup:
  /** `server` answers this node's GET /system, GET|POST /quiet, POST /resume (and GET
    * /cluster in a cluster). `claude` replaces the real Claude client (tests). */
  def routes(
      config: AiConfig,
      projects: ProjectDirectory[Answer],
      server: Routes[Any, Response],
      serverKey: Option[String],
      store: ContextStore,
      version: String,
      claude: Option[Claude] = None
  ): ZIO[Scope, Nothing, Routes[Client, Response]] =
    parts(config, projects, server, serverKey, store, claude).map(routesOf(_, version))

  def parts(
      config: AiConfig,
      projects: ProjectDirectory[Answer],
      server: Routes[Any, Response],
      serverKey: Option[String],
      store: ContextStore,
      claude: Option[Claude] = None
  ): ZIO[Scope, Nothing, AiParts] =
    val system = JobSystem(projects, server, serverKey)
    val tools = AiTools(system, config.write)
    val context = BusinessContext(store, config.contextFile)
    for
      real <-
        ZIO.foreach(claude.fold(config.apiKey)(_ => None))(key => AnthropicClaude.make(config, key))
      model = claude.orElse(real)
      ai = model.map(Assistant(_, tools, context, config))
      _ <- ZIO.logInfo(
        s"assistant: ${
            if ai.isDefined then s"on (${config.model}, effort ${config.effort})"
            else
              "off " +
                "(no ANTHROPIC_API_KEY)"
          }; MCP ${if config.mcp then "on at /mcp" else "off"}; write tools " +
          s"${if config.write then "on (changes need confirmation in the assistant)" else "off"}")
    yield AiParts(config, system, tools, context, ai)

  def routesOf(p: AiParts, version: String): Routes[Client, Response] =
    val mcp = if p.config.mcp then Mcp(p.tools, version).routes else Routes.empty
    mcp ++ AiRoutes(p.config, p.tools, p.context, p.assistant).routes
