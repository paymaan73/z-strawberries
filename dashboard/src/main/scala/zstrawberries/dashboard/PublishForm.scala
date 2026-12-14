// The form that publishes one event to a hub topic.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*

object PublishForm:
  def view(topic: String): HtmlElement =
    val payload = KeyValues.Editor(List("email" -> "sara@example.com", "app_id" -> "shop-7"))
    val sends   = EventBus[Unit]()
    form(
      cls := "publish",
      onSubmit.preventDefault.mapToUnit --> sends,
      div(cls := "field", span(cls := "field-caption", "Event payload"), payload.view),
      button(typ := "submit", cls := "button primary", s"Publish to $topic"),
      sends.events.flatMapSwitch(_ => ServerApi.publish(topic, payload.values)) --> {
        case Left(error)   => Toast.error(error)
        case Right(answer) =>
          Toast.ok(s"Published. New jobs for ${answer.subscribers.mkString(", ")}.")
      }
    )
