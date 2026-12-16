// Settings of the MCP server and the built-in assistant, read from environment variables.
// The assistant is off without ANTHROPIC_API_KEY; the MCP server needs no key of its own.
package zstrawberries.ai

final case class AiConfig(
    apiKey: Option[String], // ANTHROPIC_API_KEY: never logged, never sent to clients
    model: String,
    effort: String, // low, medium, high, xhigh or max
    write: Boolean, // write tools (retry, stop, quiet) exist only when on
    mcp: Boolean, // POST /mcp
    contextFile: Option[String], // Markdown with the business context
    maxRounds: Int, // tool rounds per question, so a loop always ends
    maxTokens: Long
):
  def assistantOn: Boolean = apiKey.isDefined

object AiConfig:
  val defaultModel = "claude-opus-5-5"
  val efforts = List("low", "medium", "high", "xhigh", "max")

  def from(env: String => Option[String]): AiConfig =
    def get(name: String): Option[String] = env(name).map(_.trim).filter(_.nonEmpty)
    def flag(name: String, default: Boolean): Boolean =
      get(name).map(_.toLowerCase) match
        case Some("on" | "true" | "yes" | "1")  => true
        case Some("off" | "false" | "no" | "0") => false
        case _                                  => default
    def number(name: String, default: Int, min: Int, max: Int): Int =
      get(name).flatMap(_.toIntOption).map(_.max(min).min(max)).getOrElse(default)
    AiConfig(
      apiKey = get("ANTHROPIC_API_KEY"),
      model = get("ZSTRAWBERRIES_AI_MODEL").getOrElse(defaultModel),
      effort =
        get("ZSTRAWBERRIES_AI_EFFORT").map(_.toLowerCase).filter(efforts.contains).getOrElse("low"),
      write = flag("ZSTRAWBERRIES_AI_WRITE", false),
      mcp = flag("ZSTRAWBERRIES_MCP", true),
      contextFile = get("ZSTRAWBERRIES_AI_CONTEXT_FILE"),
      maxRounds = number("ZSTRAWBERRIES_AI_MAX_ROUNDS", 8, 1, 30),
      maxTokens = number("ZSTRAWBERRIES_AI_MAX_TOKENS", 16000, 1024, 64000).toLong
    )

  def fromEnv: AiConfig = from(sys.env.get)
