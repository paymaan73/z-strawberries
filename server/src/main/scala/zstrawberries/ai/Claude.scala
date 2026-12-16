// The one thing the assistant needs from Claude: send a conversation, get the next message.
// A small trait, so the tool loop is tested with a fake and no network (the real one is
// AnthropicClaude). Messages are kept in our own simple shape; an assistant message from
// the real API also carries the SDK's message (`native`), which is sent back unchanged, so
// its thinking blocks stay as the API wants them in a tool loop.
package zstrawberries.ai

import zio.*
import zio.json.ast.Json

enum Block:
  case Text(text: String)
  case ToolUse(id: String, name: String, input: Json.Obj)
  case ToolResult(toolUseId: String, content: String, isError: Boolean)

/** One message: role "user" or "assistant". */
final case class Turn(role: String, blocks: List[Block], native: Option[AnyRef] = None)

object Turn:
  def user(text: String): Turn = Turn("user", List(Block.Text(text)))
  def assistant(text: String): Turn = Turn("assistant", List(Block.Text(text)))

/** `system` is the fixed role text; `context` the business context. Both, with the tools,
  * are the stable prefix that prompt caching keeps. */
final case class ClaudeRequest(
    system: String,
    context: String,
    tools: List[ToolSpec],
    messages: List[Turn])

final case class Usage(input: Long = 0, output: Long = 0, cacheRead: Long = 0, cacheWrite: Long = 0)

final case class ClaudeReply(
    blocks: List[Block],
    stopReason: String, // end_turn, tool_use, max_tokens, refusal, pause_turn, ...
    native: Option[AnyRef] = None,
    refusal: Option[String] = None, // the explanation of a refusal, if the API gave one
    usage: Usage = Usage()
):
  def text: String = blocks.collect { case Block.Text(t) => t }.mkString("\n\n").trim
  def toolUses: List[Block.ToolUse] = blocks.collect { case u: Block.ToolUse => u }
  def turn: Turn = Turn("assistant", blocks, native)

/** A failed call to Claude: the message for people and the HTTP status we answer with. */
final case class ClaudeError(message: String, status: Int = 502)

trait Claude:
  def model: String
  def send(request: ClaudeRequest): IO[ClaudeError, ClaudeReply]
