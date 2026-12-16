// The assistant's HTTP calls (docs/ai.md). The project goes with every call through the
// dashboard's project cookie, like every other call.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zio.json.*
import zstrawberries.model.*

object AskApi:
  def status: EventStream[Reply[AssistantStatus]] = Http.get("/assistant/status")

  def chat(messages: List[ChatMessage]): EventStream[Reply[ChatResponse]] =
    Http.post("/assistant/chat", ChatRequest(messages, Some(Project.current)).toJson)

  def confirm(action: PendingAction): EventStream[Reply[ConfirmResponse]] =
    Http.post(
      "/assistant/confirm",
      ConfirmRequest(action.tool, action.input, Some(action.project)).toJson)

  def context: EventStream[Reply[AssistantContextInfo]] = Http.get("/assistant/context")

  def saveContext(text: String): EventStream[Reply[AssistantContextInfo]] =
    Http.put("/assistant/context", ContextUpdate(text).toJson)
