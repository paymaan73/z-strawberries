// Puts the AI parts together for Main: the tools on the job system, the MCP server, the
// business context and (with ANTHROPIC_API_KEY) the assistant. The routes it returns go
// behind the API keys like every other API route.
package zstrawberries.ai

import zio.*
import zio.http.*
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.ProjectDirectory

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
    val tools = AiTools(JobSystem(projects, server, serverKey), config.write)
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
    yield
      val mcp = if config.mcp then Mcp(tools, version).routes else Routes.empty
      mcp ++ AiRoutes(config, tools, context, ai).routes
