// Claude through the official Anthropic Java SDK (beta messages endpoint, for the
// server-side refusal fallback). Settings: adaptive thinking, effort set explicitly, no
// prefill, tool_choice left at auto, prompt caching on the tools + system prefix (an
// explicit breakpoint after the business context) and automatic caching for the growing
// conversation. The SDK call blocks, so it runs on ZIO's blocking pool.
package zstrawberries.ai

import com.anthropic.client.AnthropicClient
import com.anthropic.client.okhttp.AnthropicOkHttpClient
import com.anthropic.core.JsonValue
import com.anthropic.errors.*
import com.anthropic.models.beta.AnthropicBeta
import com.anthropic.models.beta.messages.*
import com.fasterxml.jackson.databind.ObjectMapper
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import zio.*
import zio.json.*
import zio.json.ast.Json

final class AnthropicClaude(client: AnthropicClient, config: AiConfig) extends Claude:
  private val mapper = ObjectMapper()

  def model: String = config.model

  def send(request: ClaudeRequest): IO[ClaudeError, ClaudeReply] =
    ZIO.attemptBlocking(client.beta().messages().create(params(request)))
      .mapBoth(AnthropicClaude.failure, reply)

  private def params(request: ClaudeRequest): MessageCreateParams =
    val cache = BetaCacheControlEphemeral.builder().build()
    val builder = MessageCreateParams.builder()
      .model(config.model)
      .maxTokens(config.maxTokens)
      .thinking(BetaThinkingConfigAdaptive.builder().build())
      .outputConfig(BetaOutputConfig.builder().effort(effort).build())
      .systemOfBetaTextBlockParams(List(
        BetaTextBlockParam.builder().text(request.system).build(),
        BetaTextBlockParam.builder().text(request.context).cacheControl(cache).build()
      ).asJava)
      .cacheControl(cache)
      // A refused request is answered by a fallback model instead of just stopping.
      .addBeta(AnthropicBeta.SERVER_SIDE_FALLBACK_2026_07_01)
      .fallbacksDefault()
    request.tools.foreach(spec => builder.addTool(tool(spec)))
    request.messages.foreach(turn => add(builder, turn))
    builder.build()

  private def effort: BetaOutputConfig.Effort =
    config.effort match
      case "medium" => BetaOutputConfig.Effort.MEDIUM
      case "high"   => BetaOutputConfig.Effort.HIGH
      case "xhigh"  => BetaOutputConfig.Effort.XHIGH
      case "max"    => BetaOutputConfig.Effort.MAX
      case _        => BetaOutputConfig.Effort.LOW

  private def tool(spec: ToolSpec): BetaTool =
    val props =
      spec.schema.get("properties").collect { case o: Json.Obj => o.fields.toList }.getOrElse(Nil)
    val required = spec.schema.get("required").collect { case Json.Arr(v) =>
      v.collect { case Json.Str(s) => s }
    }
    BetaTool.builder()
      .name(spec.name)
      .description(spec.description)
      .inputSchema(BetaTool.InputSchema.builder()
        .properties(BetaTool.InputSchema.Properties.builder()
          .putAllAdditionalProperties(props.map((k, v) => k -> value(v)).toMap.asJava)
          .build())
        .required(required.toList.flatten.asJava)
        .putAdditionalProperty("additionalProperties", JsonValue.from(false))
        .build())
      .build()

  private def value(json: Json): JsonValue = JsonValue.fromJsonNode(mapper.readTree(json.toJson))

  private def add(builder: MessageCreateParams.Builder, turn: Turn): Unit =
    turn match
      case Turn("assistant", _, Some(message: BetaMessage)) => builder.addMessage(message)
      case Turn("assistant", blocks, _) =>
        builder.addAssistantMessage(blocks.collect { case Block.Text(t) => t }.mkString("\n\n"))
      case Turn(_, List(Block.Text(text)), _) => builder.addUserMessage(text)
      case Turn(_, blocks, _) =>
        builder.addUserMessageOfContentBlockParams(blocks.collect {
          case Block.Text(text) =>
            BetaContentBlockParam.ofText(BetaTextBlockParam.builder().text(text).build())
          case Block.ToolResult(id, content, isError) =>
            BetaContentBlockParam.ofToolResult(BetaToolResultBlockParam.builder()
              .toolUseId(id).content(content).isError(isError).build())
        }.asJava)

  private def reply(message: BetaMessage): ClaudeReply =
    val blocks = message.content().asScala.toList.flatMap { block =>
      block.text().toScala.map(t => Block.Text(t.text()))
        .orElse(block.toolUse().toScala.map(u =>
          Block.ToolUse(u.id(), u.name(), input(u._input()))))
    }
    val usage = message.usage()
    ClaudeReply(
      blocks,
      message.stopReason().toScala.map(_.asString()).getOrElse("end_turn"),
      Some(message),
      message.stopDetails().toScala.flatMap(_.explanation().toScala),
      Usage(
        usage.inputTokens(),
        usage.outputTokens(),
        usage.cacheReadInputTokens().orElse(0L),
        usage.cacheCreationInputTokens().orElse(0L))
    )

  private def input(raw: JsonValue): Json.Obj =
    val text = mapper.writeValueAsString(raw.convert(classOf[Object]))
    text.fromJson[Json.Obj].getOrElse(Json.Obj())

object AnthropicClaude:
  /** A client for the key; closed with the scope. */
  def make(config: AiConfig, apiKey: String): ZIO[Scope, Nothing, AnthropicClaude] =
    ZIO.acquireRelease(ZIO.succeed(
      AnthropicOkHttpClient.builder().apiKey(apiKey).timeout(java.time.Duration.ofSeconds(180))
        .maxRetries(2).build()
    ))(c => ZIO.succeed(c.close())).map(AnthropicClaude(_, config))

  /** The SDK's typed errors as messages for people (never with the key in them). */
  def failure(error: Throwable): ClaudeError =
    def said(e: AnthropicServiceException) = e.apiMessage().toScala.map(m => s": $m").getOrElse("")
    error match
      case _: UnauthorizedException =>
        ClaudeError("the Claude API refused the key (401); check ANTHROPIC_API_KEY")
      case _: PermissionDeniedException => ClaudeError("the key may not use this model (403)")
      case e: NotFoundException =>
        ClaudeError(s"not found (404)${said(e)}; check ZSTRAWBERRIES_AI_MODEL")
      case _: RateLimitException =>
        ClaudeError("the Claude API is rate limiting us (429); try again in a minute", 429)
      case _: OverloadedException | _: ServiceUnavailableException | _: InternalServerException =>
        ClaudeError("the Claude API is busy right now; try again in a moment", 503)
      case e: BadRequestException =>
        ClaudeError(s"the Claude API refused the request (400)${said(e)}")
      case e: AnthropicServiceException =>
        ClaudeError(s"the Claude API answered ${e.statusCode()}${said(e)}")
      case _: AnthropicIoException =>
        ClaudeError("can not reach the Claude API; check the network", 503)
      case e => ClaudeError(s"the assistant failed: ${e.getClass.getSimpleName}", 500)
