// Topics (the hub): every topic with its subscribers, and a form to create a new one.
// One published event goes to every subscriber, and each one enqueues its own job.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{TopicInfo, TopicRequest}

object TopicsPage:
  def view: HtmlElement =
    val reloads = EventBus[Unit]()
    val topics  = Refresh.load(EventStream.merge(EventStream.unit(), reloads.events))(ServerApi.topics)
    div(
      h1("Topics"),
      p(cls := "lead", "Publish one event, and every subscriber of its topic turns it into its own job. Click a topic to change it."),
      createForm,
      child <-- Loaded.view(topics) { all =>
        if all.isEmpty then p(cls := "empty", "No topics yet. Create the first one above.")
        else div(cls := "cards", all.map(card))
      }
    )

  private def card(topic: TopicInfo): HtmlElement =
    Router.link(
      Page.TopicDetail(topic.name),
      cls := "card topic-card",
      div(cls := "card-head", h2(topic.name), span(cls := "pill", Format.plural(topic.subscribers.size, "subscriber"))),
      p(cls := "muted small", if topic.description.isEmpty then "No description." else topic.description),
      if topic.subscribers.isEmpty then p(cls := "muted small", "Nobody subscribes: published events create no jobs.")
      else
        div(cls := "subs", topic.subscribers.map(s =>
          span(cls := "sub", strong(s.name), span(cls := "muted", s" to ${s.queue} / ${s.handler}"))))
    )

  // A new topic needs only a name; subscribers are added on its page.
  private def createForm: HtmlElement =
    val name        = Var("")
    val description = Var("")
    val sends       = EventBus[Unit]()
    val error       = Var(Option.empty[String]) // the server's answer, until the next edit
    form(
      cls := "card inline-form",
      onSubmit.preventDefault.mapToUnit --> sends,
      onInput --> (_ => error.set(None)),
      Field("New topic", "letters, digits, _ . -",
        Field.textBox(name, "for example invoice_sent").amend(
          aria.invalid <-- error.signal.map(e => if e.isDefined then "true" else "false"),
          aria.describedBy <-- error.signal.map(e => if e.isDefined then "new-topic-error" else "")))
        .amend(child.maybe <-- error.signal.map(_.map(text =>
          span(cls := "message error field-error", idAttr := "new-topic-error", role := "alert", text)))),
      Field("Description", "what the event means", Field.textBox(description, "for example an invoice was sent")),
      button(typ := "submit", cls := "button primary", "Create topic"),
      sends.events.flatMapSwitch(_ => ServerApi.createTopic(TopicRequest(name.now().trim, description.now().trim))) --> {
        case Left(problem) => error.set(Some(problem))
        case Right(t) =>
          error.set(None)
          Toast.ok(s"Topic ${t.name} created. Add its subscribers.")
          Router.go(Page.TopicDetail(t.name))
      }
    )
