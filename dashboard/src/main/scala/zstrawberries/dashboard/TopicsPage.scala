// Topics (the hub): every topic with its subscribers, and a form to publish an event.
// One event goes to every subscriber, and each one enqueues its own job (fan-out).
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.TopicInfo

object TopicsPage:
  def view: HtmlElement =
    val topics = Refresh.load(EventStream.unit())(ServerApi.topics)
    div(
      h1("Topics"),
      p(cls := "lead", "Publish one event: every subscriber turns it into its own job."),
      child <-- Loaded.view(topics)(all => div(all.map(topicCard)))
    )

  private def topicCard(topic: TopicInfo): HtmlElement =
    div(
      cls := "card wide",
      div(
        cls := "card-head",
        h2(topic.name),
        span(cls := "pill", s"${topic.subscribers.size} subscribers")
      ),
      table(
        thead(tr(th("Subscriber"), th("Queue"), th("Handler"))),
        tbody(topic.subscribers.map(s => tr(td(s.name), td(s.queue), td(s.handler))))
      ),
      PublishForm.view(topic.name)
    )
