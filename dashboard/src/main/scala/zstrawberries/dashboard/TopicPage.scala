// One topic: its description, its subscribers (add, change, remove), a form to publish an
// event, and the newest jobs its events created. Every change is stored on the server.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zstrawberries.model.*

object TopicPage:
  def view(name: String): HtmlElement =
    val reloads = EventBus[Unit]()
    // The topic is loaded again only after a change made here, so a form being filled in is
    // not redrawn; the list of jobs follows the live events.
    val details = Refresh.load(EventStream.merge(EventStream.unit(), reloads.events))(ServerApi.topic(name))
    val recent  = Refresh.load(Refresh.onAnyChange)(ServerApi.topic(name)).map(_.flatMap(_.toOption))
    val queues  = ServerApi.queueNames.startWith(Nil)
    val handlers = ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
    val ctx     = Ctx(name, reloads.writer, queues, handlers)
    div(
      p(cls := "crumbs", Router.link(Page.Topics, "Topics"), " / ", code(name)),
      child <-- details.map {
        case None              => Loaded.placeholder(160)
        case Some(Right(d))    => body(d, ctx)
        case Some(Left(error)) =>
          Loaded.problem(error,
            title = if error.startsWith("No topic") then "Topic not found" else "This topic can not be shown",
            note = "It may have been deleted, or the address may be mistyped.",
            back = Some(Page.Topics -> "Back to topics"),
            retry = () => ctx.reload.onNext(()))
      },
      child <-- recent.map(_.fold(emptyNode)(d => jobs(d.jobs)))
    )

  private def jobs(list: List[Job]): HtmlElement =
    sectionTag(
      h2(s"Recent jobs from this topic (${list.size})"),
      if list.isEmpty then p(cls := "muted", "None yet. Publish an event to create them.")
      else JobsTable.view(list)
    )

  /** What the parts of the page share: the topic, how to reload, and the drop-down lists. */
  private final case class Ctx(topic: String, reload: Observer[Unit], queues: Signal[List[String]], handlers: Signal[List[String]])

  // Redrawn after each change made on this page (so the add form starts empty again).
  private def body(d: TopicDetails, ctx: Ctx): HtmlElement =
    val t = d.topic
    div(
      div(
        cls := "title-row",
        h1(t.name, " ", span(cls := "pill", Format.plural(t.subscribers.size, "subscriber"))),
        button(cls := "button danger-outline", "Delete topic", onClick --> (_ => deleteTopic(t.name)))
      ),
      DescriptionEditor.view(t, ctx.reload),
      sectionTag(
        h2("Subscribers"),
        p(cls := "muted small", "Each subscriber turns every event into a job in its queue. ",
          "Its extra values are added to the event's payload, together with topic and subscriber."),
        if t.subscribers.isEmpty then p(cls := "empty", "No subscribers: published events create no jobs. Add one below.")
        else
          table(
            cls := "stack-table subs-table",
            thead(tr(th("Name"), th("Queue"), th("Handler"), th("Extra values"), th(span(cls := "sr-only", "Actions")))),
            tbody(t.subscribers.map(s => SubscriberRow.view(s, ctx)))
          ),
        SubscriberForm.view(ctx)
      ),
      sectionTag(PublishForm.view(t.name))
    )

  private def deleteTopic(name: String): Unit =
    if dom.window.confirm(s"Delete topic $name and its subscribers? Jobs it created are kept.") then
      ServerApi.deleteTopic(name).foreach {
        case Left(error) => Toast.error(error)
        case Right(_) =>
          Toast.ok(s"Topic $name deleted.")
          Router.go(Page.Topics)
      }(unsafeWindowOwner)

  /** Shows a reply as a notice and reloads the page after a success. */
  private def report(ctx: Ctx, okText: String)(reply: Reply[?]): Unit =
    reply match
      case Left(error) => Toast.error(error)
      case Right(_) =>
        Toast.ok(okText)
        ctx.reload.onNext(())

  private object DescriptionEditor:
    def view(t: TopicInfo, reload: Observer[Unit]): HtmlElement =
      val editing = Var(false)
      val text    = Var(t.description)
      div(
        cls := "description",
        child <-- editing.signal.map {
          case false =>
            p(
              cls := "lead",
              if t.description.isEmpty then span(cls := "muted", "No description.") else t.description,
              " ",
              button(cls := "button tiny", typ := "button", "Edit", onClick --> (_ => editing.set(true)))
            )
          case true =>
            form(
              cls := "inline-form plain",
              onSubmit.preventDefault --> { _ =>
                ServerApi.describeTopic(t.name, text.now()).foreach { reply =>
                  editing.set(false)
                  reply match
                    case Left(error) => Toast.error(error)
                    case Right(_)    => Toast.ok("Description saved."); reload.onNext(())
                }(unsafeWindowOwner)
              },
              Field.textBox(text, "what the event means").amend(aria.label := "Description"),
              button(typ := "submit", cls := "button primary", "Save"),
              button(typ := "button", cls := "button", "Cancel", onClick --> (_ => editing.set(false)))
            )
        }
      )

  // One subscriber: shown as text, or as a small form while it is being changed.
  private object SubscriberRow:
    def view(s: SubscriberInfo, ctx: Ctx): HtmlElement =
      val editing = Var(false)
      tr(
        children <-- editing.signal.map {
          case false =>
            List(
              td(strong(s.name)),
              td(dataAttr("label") := "Queue", Router.link(Page.Jobs(queue = s.queue), s.queue)),
              td(dataAttr("label") := "Handler", s.handler),
              td(cls := "wrap", dataAttr("label") := "Extra values", if s.extra.isEmpty then span(cls := "muted", "-")
                else span(cls := "payload", s.extra.toList.sortBy(_._1).map((k, v) => span(cls := "kv", code(k), " ", v)))),
              td(div(
                cls := "row-actions",
                button(cls := "button tiny", typ := "button", "Edit", aria.label := s"Edit subscriber ${s.name}",
                  onClick --> (_ => editing.set(true))),
                button(cls := "button tiny danger-outline", typ := "button", "Remove",
                  aria.label := s"Remove subscriber ${s.name}", onClick --> { _ =>
                  if dom.window.confirm(s"Remove subscriber ${s.name}? Jobs it created are kept.") then
                    ServerApi.unsubscribe(ctx.topic, s.name).foreach(report(ctx, s"Subscriber ${s.name} removed."))(unsafeWindowOwner)
                })
              ))
            )
          case true =>
            val queue   = Var(s.queue)
            val handler = Var(s.handler)
            val extra   = KeyValues.Editor(s.extra.toList.sortBy(_._1), "Extra value")
            List(
              td(strong(s.name)),
              td(dataAttr("label") := "Queue", Field.choice(queue, ctx.queues, "queue").amend(aria.label := "Queue")),
              td(dataAttr("label") := "Handler", Field.choice(handler, ctx.handlers, "handler").amend(aria.label := "Handler")),
              td(dataAttr("label") := "Extra values", extra.view),
              td(div(
                cls := "row-actions",
                button(cls := "button tiny primary", typ := "button", "Save", onClick --> { _ =>
                  val changed = SubscriberInfo(s.name, queue.now(), handler.now(), extra.values)
                  ServerApi.resubscribe(ctx.topic, changed).foreach { reply =>
                    if reply.isRight then editing.set(false)
                    report(ctx, s"Subscriber ${s.name} saved.")(reply)
                  }(unsafeWindowOwner)
                }),
                button(cls := "button tiny", typ := "button", "Cancel", onClick --> (_ => editing.set(false)))
              ))
            )
        }
      )

  private object SubscriberForm:
    def view(ctx: Ctx): HtmlElement =
      val name    = Var("")
      val queue   = Var("")
      val handler = Var("")
      val extra   = KeyValues.Editor(Nil, "Extra value")
      val sends   = EventBus[Unit]()
      val error   = Var(Option.empty[String]) // the server's answer, until the next edit
      form(
        cls := "card form add-sub",
        onSubmit.preventDefault.mapToUnit --> sends,
        onInput --> (_ => error.set(None)),
        onChange --> (_ => error.set(None)),
        h2("Add a subscriber"),
        div(
          cls := "three",
          Field("Name", "unique in this topic", Field.textBox(name, "receipt_email")),
          Field("Queue", "where its jobs wait", Field.choice(queue, ctx.queues, "choose a queue")),
          Field("Handler", "the code that runs its jobs", Field.choice(handler, ctx.handlers, "choose a handler"))
        ),
        Field.group("Extra values (optional)", extra.view,
          small("added to every event's payload, for example a webhook url")),
        div(
          cls := "form-end",
          button(typ := "submit", cls := "button primary", "Add subscriber"),
          child.maybe <-- error.signal.map(_.map(text => span(cls := "message error", role := "alert", text)))
        ),
        sends.events.flatMapSwitch { _ =>
          ServerApi.subscribe(ctx.topic, SubscriberInfo(name.now().trim, queue.now(), handler.now(), extra.values))
        } --> {
          case Left(problem) => error.set(Some(problem))
          case ok            => report(ctx, "Subscriber added.")(ok)
        }
      )
