// The built-in assistant (docs/ai.md): questions about the job system in plain language,
// answered by Claude with the same tools the MCP server offers. The server keeps no chat:
// the client sends the whole conversation (as text turns) with every question.
package zstrawberries.model

import zio.json.*
import zio.schema.*

/** One turn of a chat: role is "user" or "assistant". */
final case class ChatMessage(role: String, text: String) derives JsonCodec, Schema

/** A question with the conversation before it. The last message is the new question. */
final case class ChatRequest(messages: List[ChatMessage], project: Option[String] = None)
    derives JsonCodec, Schema

/** A tool the assistant used to answer, so people can see what it looked at. */
final case class ToolCallInfo(name: String, summary: String, ok: Boolean = true) derives JsonCodec,
      Schema

/** A change the assistant wants to make (write mode only). It runs only after a person
  * confirms it with POST /assistant/confirm. `input` is the tool's arguments as JSON. */
final case class PendingAction(tool: String, input: String, summary: String, project: String)
    derives JsonCodec, Schema

final case class ChatResponse(
    answer: String,
    toolCalls: List[ToolCallInfo] = Nil,
    pending: Option[PendingAction] = None,
    stopReason: String = "end_turn",
    model: String = ""
) derives JsonCodec, Schema

/** Runs a pending action after the person said yes. */
final case class ConfirmRequest(tool: String, input: String, project: Option[String] = None)
    derives JsonCodec, Schema

final case class ConfirmResponse(ok: Boolean, summary: String, result: String) derives JsonCodec,
      Schema

/** Whether the assistant can answer, and how it is set up. `setupHelp` says what is missing. */
final case class AssistantStatus(
    enabled: Boolean,
    model: String,
    effort: String,
    write: Boolean,
    mcp: Boolean,
    contextSource: String, // "dashboard", "file" or "none"
    setupHelp: Option[String] = None
) derives JsonCodec, Schema

/** The business context stored in the log (the default project's), shared by a cluster. */
final case class AssistantContext(text: String, updatedAt: Long) derives JsonCodec, Schema

/** The business context the assistant uses now, and where it comes from. */
final case class AssistantContextInfo(
    text: String,
    source: String, // "dashboard" (stored in the log), "file" or "none"
    updatedAt: Option[Long] = None,
    file: Option[String] = None, // ZSTRAWBERRIES_AI_CONTEXT_FILE, if set
    fileText: String = "" // that file's text, the fallback when nothing is stored
) derives JsonCodec, Schema

/** A new business context; empty text removes the stored one (the file is used again). */
final case class ContextUpdate(text: String) derives JsonCodec, Schema
