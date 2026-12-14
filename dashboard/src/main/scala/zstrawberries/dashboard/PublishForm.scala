// The form that publishes one event to a hub topic.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.PublishResponse

object PublishForm:
  def view(topic: String): HtmlElement =
    val text    = Var("""{"email": "sara@example.com", "app_id": "shop-7"}""")
    val sends   = EventBus[Unit]()
    val answer  = Var[Option[Reply[PublishResponse]]](None)
    form(
      cls := "publish",
      onSubmit.preventDefault.mapToUnit --> sends,
      Field("Event payload", "a JSON object", Field.textBlock(text, 2)),
      button(typ := "submit", cls := "button primary", "Publish"),
      // `sample` takes the text as it is at the moment of the click.
      sends.events.sample(text.signal).flatMapSwitch(publish(topic, _)) --> { reply =>
        answer.set(Some(reply))
      },
      child.maybe <-- answer.signal.map(_.map(show))
    )

  private def publish(topic: String, text: String): EventStream[Reply[PublishResponse]] =
    Payload.parse(text) match
      case Left(error)    => EventStream.fromValue(Left(error))
      case Right(payload) => ServerApi.publish(topic, payload)

  private def show(reply: Reply[PublishResponse]): HtmlElement =
    reply match
      case Left(error)   => p(cls := "message error", error)
      case Right(answer) =>
        p(
          cls := "message ok",
          s"Published. New jobs for: ${answer.subscribers.mkString(", ")}. ",
          Router.link(Page.Jobs, "See them on the Jobs page.")
        )
