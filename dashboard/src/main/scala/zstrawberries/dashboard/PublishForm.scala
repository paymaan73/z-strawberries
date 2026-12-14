// The form that publishes one event to a hub topic. It starts empty, so nothing is sent
// that the user did not type.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object PublishForm:
  def view(topic: String): HtmlElement =
    val payload = KeyValues.Editor(Nil, "Payload field")
    val sends   = EventBus[Unit]()
    // The last answer, shown under the button until the form changes.
    val answer  = Var(Option.empty[Either[String, String]])
    form(
      cls := "card form add-sub publish",
      onSubmit.preventDefault.mapToUnit --> sends,
      onInput --> (_ => answer.set(None)),
      h2("Publish an event"),
      Field.group("Event payload", payload.view,
        small("every subscriber gets these values, with its own extra values added")),
      div(
        cls := "form-end",
        button(typ := "submit", cls := "button primary", s"Publish to $topic"),
        child.maybe <-- answer.signal.map(_.map {
          case Left(error) => span(cls := "message error", role := "alert", error)
          case Right(text) => span(cls := "message ok", role := "status", text)
        })
      ),
      sends.events.flatMapSwitch(_ => ServerApi.publish(topic, payload.values)) --> {
        case Left(error) => answer.set(Some(Left(error)))
        case Right(sent) =>
          val made =
            if sent.subscribers.isEmpty then "Published. Nobody subscribes, so no job was created."
            else s"Published: ${Format.plural(sent.subscribers.size, "new job")} " +
              s"(${sent.subscribers.mkString(", ")}). They are listed under Recent jobs below."
          answer.set(Some(Right(made)))
          Toast.ok(made)
      }
    )
