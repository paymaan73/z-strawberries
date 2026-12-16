// Ask: questions about the job system in plain language, answered by the built-in
// assistant (docs/ai.md). Every answer shows the tools it used. A change it proposes (write
// mode only) waits for Confirm here. The conversation lives in this page (the server keeps
// none) until "New chat". Without an API key on the server the page says how to set it up.
package zstrawberries.dashboard

import scala.scalajs.js
import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object AskPage:
  private enum Kind:
    case User, Answer, Note, Problem

  private final case class Msg(
      id: Int,
      kind: Kind,
      text: String,
      tools: List[ToolCallInfo] = Nil,
      pending: Option[PendingAction] = None)

  private val starters = List(
    "Why did payments fail in the last hour?",
    "What is running right now?",
    "Is any queue backed up?",
    "Which cron jobs run today?",
    "Is the server healthy?"
  )

  // Kept while the dashboard is open, so leaving the page and coming back keeps the chat.
  private val messages = Var(List.empty[Msg])
  private val busy = Var(false)
  private var counter = 0

  def view: HtmlElement =
    val status = Var(Option.empty[Reply[AssistantStatus]])
    div(
      cls := "ask-page",
      AskApi.status --> (r => status.set(Some(r))),
      div(
        cls := "page-head",
        div(
          h1("Ask"),
          p(
            cls := "lead",
            "Questions about your jobs in plain language, like in a team chat. The assistant ",
            "looks at queues, jobs, failures, schedules and server health, and shows what it " +
            "looked at."
          )
        )
      ),
      child <-- status.signal.map {
        case None                         => p(cls := "muted", "Loading...")
        case Some(Left(error))            => div(cls := "error-state", role := "alert", error)
        case Some(Right(s)) if !s.enabled => setup(s)
        case Some(Right(s))               => chat(s)
      },
      AskSettings.view
    )

  private def add(
      kind: Kind,
      text: String,
      tools: List[ToolCallInfo] = Nil,
      pending: Option[PendingAction] = None): Unit =
    counter += 1
    messages.update(_ :+ Msg(counter, kind, text, tools, pending))
    js.timers.setTimeout(0)(dom.window.scrollTo(0, dom.document.body.scrollHeight.toInt))

  // What the server gets: the questions, the answers, and what the person confirmed.
  private def history: List[ChatMessage] =
    messages.now().collect {
      case Msg(_, Kind.User | Kind.Note, text, _, _) => ChatMessage("user", text)
      case Msg(_, Kind.Answer, text, _, _)           => ChatMessage("assistant", text)
    }

  private def chat(s: AssistantStatus): HtmlElement =
    val typed = Var("")
    val sends = EventBus[List[ChatMessage]]()
    def ask(question: String): Unit =
      if question.trim.nonEmpty && !busy.now() then
        add(Kind.User, question.trim)
        typed.set("")
        busy.set(true)
        sends.emit(history)
    div(
      cls := "ask-chat",
      p(
        cls := "ask-mode small muted",
        s"Model ${s.model}, effort ${s.effort}. ",
        if s.write then "Write tools are on: every change waits for your Confirm."
        else "Read-only: it looks, it does not change anything."
      ),
      div(
        cls := "ask-log",
        role := "log",
        aria.live := "polite",
        children <-- messages.signal.split(_.id)((_, m, _) => bubble(m))
      ),
      child.maybe <-- busy.signal.map(b =>
        Option.when(b)(
          div(cls := "ask-thinking", role := "status", "Looking at your jobs..."))),
      child.maybe <-- messages.signal.map(ms =>
        Option.when(ms.isEmpty)(
          div(
            cls := "ask-starters",
            span(cls := "small muted", "Try: "),
            starters.map(q =>
              button(typ := "button", cls := "chip", q, onClick --> (_ => ask(q))))))),
      form(
        cls := "ask-form",
        onSubmit.preventDefault --> (_ => ask(typed.now())),
        textArea(
          cls := "ask-input",
          rows := 3,
          aria.label := "Your question",
          placeholder := "Ask about jobs, queues, failures or the server. Enter sends, " +
                         "Shift+Enter adds a line.",
          controlled(value <-- typed.signal, onInput.mapToValue --> typed),
          onKeyDown --> { e =>
            if e.key == "Enter" && !e.shiftKey then { e.preventDefault(); ask(typed.now()) }
          }
        ),
        div(
          cls := "actions",
          button(typ := "submit", cls := "button primary", "Ask", disabled <-- busy.signal),
          button(
            typ := "button",
            cls := "button",
            "New chat",
            disabled <-- busy.signal,
            onClick --> (_ => messages.set(Nil)))
        )
      ),
      sends.events.flatMapSwitch(AskApi.chat) --> { reply =>
        busy.set(false)
        reply match
          case Right(r)    => add(Kind.Answer, r.answer, r.toolCalls, r.pending)
          case Left(error) => add(Kind.Problem, error)
      }
    )

  private def bubble(m: Msg): HtmlElement =
    m.kind match
      case Kind.User    => div(cls := "ask-msg ask-user", div(cls := "ask-who", "You"), p(m.text))
      case Kind.Note    => div(cls := "ask-msg ask-note", m.text)
      case Kind.Problem => div(cls := "ask-msg ask-problem", role := "alert", m.text)
      case Kind.Answer =>
        div(
          cls := "ask-msg ask-answer",
          div(cls := "ask-who", "Assistant"),
          div(cls := "ask-text", Markdown.render(m.text)),
          Option.when(m.tools.nonEmpty)(
            htmlTag("details")(
              cls := "ask-tools",
              htmlTag("summary")(s"Looked at ${Format.plural(m.tools.size, "thing")}"),
              ul(m.tools.map(t =>
                li(cls := (if t.ok then "" else "failed"), code(t.name), " ", t.summary)))
            )),
          m.pending.map(pendingCard)
        )

  // A change waits here for the person: Confirm runs it, Cancel drops it.
  private def pendingCard(action: PendingAction): HtmlElement =
    val decided = Var(Option.empty[String])
    val confirms = EventBus[Unit]()
    div(
      cls := "ask-pending",
      role := "group",
      aria.label := "Proposed change",
      strong("Proposed change: "),
      action.summary,
      child <-- decided.signal.map {
        case Some(result) => p(cls := "small", result)
        case None =>
          div(
            cls := "actions",
            button(
              typ := "button",
              cls := "button primary",
              "Confirm",
              onClick.mapToUnit --> confirms),
            button(
              typ := "button",
              cls := "button",
              "Cancel",
              onClick --> { _ =>
                decided.set(Some("Cancelled. Nothing was changed."))
                add(Kind.Note, s"I did not confirm: ${action.summary}.")
              }
            )
          )
      },
      confirms.events.flatMapSwitch(_ => AskApi.confirm(action)) --> {
        case Right(r) =>
          decided.set(Some(if r.ok then s"Done: ${r.summary}"
          else s"It did not work: ${r.summary}"))
          add(Kind.Note, s"I confirmed: ${action.summary}. Result: ${r.summary}")
        case Left(error) => decided.set(Some(s"It did not work: $error"))
      }
    )

  private def setup(s: AssistantStatus): HtmlElement =
    val origin = dom.window.location.origin
    div(
      cls := "card wide ask-setup",
      h2("The assistant is off"),
      p(s.setupHelp.getOrElse("Set ANTHROPIC_API_KEY on the server and restart it.")),
      pre(
        cls := "md-code",
        "ANTHROPIC_API_KEY=sk-ant-...        # on the server, then restart\n" +
          "ZSTRAWBERRIES_AI_CONTEXT_FILE=/etc/zs/context.md   # optional: your business context"
      ),
      p("Meanwhile you can ask from Claude Code, which uses this server's MCP tools:"),
      pre(
        cls := "md-code",
        s"claude mcp add --transport http z-strawberries $origin/mcp \\\n" +
          "  --header \"Authorization: Bearer KEY\""),
      p(
        cls := "small muted",
        "See docs/ai.md for Claude Desktop, write mode, costs and what is sent to the model.")
    )
