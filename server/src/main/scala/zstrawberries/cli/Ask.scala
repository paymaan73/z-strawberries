// `z-strawberries ask "question"`: one question to the built-in assistant (docs/ai.md),
// printed with the tools it used. A change it proposes is only shown: changes are confirmed
// in the dashboard's Ask page.
package zstrawberries.cli

import zio.*
import zio.json.*
import zstrawberries.model.*

object Ask:
  def run(api: CliApi, question: String, json: Boolean): IO[CliError, String] =
    val request = ChatRequest(List(ChatMessage("user", question)), api.projectName)
    api.post("/assistant/chat", request.toJson).flatMap(text =>
      if json then ZIO.succeed(text) else api.as[ChatResponse](text).map(view))

  def view(r: ChatResponse): String =
    val tools = r.toolCalls.map(c => s"  ${if c.ok then "-" else "!"} ${c.name}: ${c.summary}")
    val looked = if tools.isEmpty then Nil else "" :: "Looked at:" :: tools
    val pending = r.pending.toList.flatMap(p =>
      List(
        "",
        s"Proposed change (not done): ${p.summary}.",
        "Confirm it in the dashboard's Ask page."))
    (r.answer :: looked ++ pending).mkString("\n")
