// Settings of the assistant: the business context, the Markdown the organization writes
// about what its projects, queues, handlers and jobs mean, who owns them and which runbook
// applies. Saved in the server's log, so a restart keeps it and every cluster node uses it.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.*

object AskSettings:
  private val example =
    """# Our business
      |## Projects
      |- shop: the web shop. Owner: team checkout (#checkout in Slack).
      |## Queues
      |- payments: card charges. Failures here are urgent: tell the on-call person.
      |- emails: receipts and newsletters. A few failures are fine; they retry.
      |## Handlers
      |- charge_card: charges a card. card_declined is normal (the bank said no).
      |## Runbooks
      |- smtp_down: check the mail provider's status page, then
      |  z-strawberries retry --queue emails --code smtp_down --yes""".stripMargin

  def view: HtmlElement =
    val typed = Var("")
    val info = Var(Option.empty[AssistantContextInfo])
    val saves = EventBus[String]()
    htmlTag("section")(
      cls := "card wide ask-settings",
      h2("Settings: business context"),
      p(
        cls := "small muted",
        "Tell the assistant what your projects, queues, handlers and jobs mean, who owns them " +
        "and which ",
        "runbook applies. It goes with every question (so it costs tokens) and is sent to the " +
        "model ",
        "provider. Do not put secrets here."
      ),
      AskApi.context --> {
        case Right(i)    => info.set(Some(i)); typed.set(i.text)
        case Left(error) => Toast.error(error)
      },
      child.maybe <-- info.signal.map(_.map(source)),
      textArea(
        cls := "ask-context",
        rows := 14,
        aria.label := "Business context (Markdown)",
        placeholder := example,
        spellCheck := true,
        controlled(value <-- typed.signal, onInput.mapToValue --> typed)
      ),
      div(
        cls := "actions",
        button(
          typ := "button",
          cls := "button primary",
          "Save",
          onClick --> (_ => saves.emit(typed.now()))),
        child.maybe <-- info.signal.map(
          _.filter(i => i.file.isDefined && i.source == "dashboard").map(_ =>
            button(
              typ := "button",
              cls := "button",
              "Use the file again",
              onClick --> (_ => saves.emit(""))))),
        span(cls := "small muted", text <-- typed.signal.map(t => s"${t.length} characters"))
      ),
      saves.events.flatMapSwitch(AskApi.saveContext) --> {
        case Right(i) =>
          info.set(Some(i)); typed.set(i.text)
          Toast.ok(if i.source == "dashboard" then "Business context saved"
          else "Using the file again")
        case Left(error) => Toast.error(error)
      }
    )

  private def source(i: AssistantContextInfo): HtmlElement =
    p(
      cls := "small",
      i.source match
        case "dashboard" =>
          val when = i.updatedAt.fold("")(t => s" on ${Format.stamp(t)}")
          s"Saved here$when; stored in the server's log."
        case "file" =>
          val file = i.file.getOrElse("")
          s"From the file $file (ZSTRAWBERRIES_AI_CONTEXT_FILE). Saving here replaces it."
        case _ =>
          "Nothing written yet." + i.file.fold("")(f => s" The file $f is empty or missing.")
    )
