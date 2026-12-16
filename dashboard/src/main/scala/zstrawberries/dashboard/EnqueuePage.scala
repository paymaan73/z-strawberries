// New job: a form that sends one EnqueueRequest (POST /jobs), the same request a Rails
// app, the command line or curl would send. After it, the new job's page opens.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{EnqueueRequest, Job, OnConflict, Priority, RescheduleRequest}
import zstrawberries.model.{UniqueOptions, UniqueScope}

object EnqueuePage:
  def view: HtmlElement =
    val queue   = Var("")
    val handler = Var("")
    val payload = KeyValues.Editor(Nil, "Payload field")
    val key     = Var("")
    val when    = WhenPicker(When.values.toList, When.Now)
    val once    = Var("")
    val level   = Var("")    // "" = the usual priority (5)
    val unique  = Var("")    // a unique key, or ""
    val scope   = Var(UniqueScope.Active.toString)
    val rules   = RetryRulesEditor(queueNames, handlerNames)
    val sends   = EventBus[Unit]()
    // What is wrong, and the part of the form it is about ("queue", "handler", "when",
    // "rules", or "" for an answer of the server). Any change to the form clears it.
    val error   = Var(Option.empty[(String, String)])

    // Reading the Vars with now() is fine here: we want their values at the click.
    def send(): EventStream[Either[(String, String), Job]] =
      val problemAt =
        if queue.now().isEmpty then "queue"
        else if handler.now().isEmpty then "handler"
        else if when.timing.isLeft then "when"
        else "rules"
      request(queue.now(), handler.now(), payload.values, key.now(), when.timing)
        .flatMap(r => rules.rules.map(rs => r.copy(retry = rs,
          idempotencyKey = Option(once.now().trim).filter(_.nonEmpty),
          priority = Option(level.now()).filter(_.nonEmpty).flatMap(_.toIntOption),
          uniqueKey = Option(unique.now().trim).filter(_.nonEmpty),
          unique = Option.when(unique.now().trim.nonEmpty)(UniqueOptions(
            scope = UniqueScope.values.find(_.toString == scope.now())
              .getOrElse(UniqueScope.Active),
            onConflict = OnConflict.Reject))))) match
        case Left(problem) => EventStream.fromValue(Left(problemAt -> problem))
        case Right(req)    => ServerApi.enqueue(req).map(_.left.map("" -> _))

    // The error under the part it is about, linked to it for screen readers.
    def errorFor(part: String): Modifier[HtmlElement] =
      child.maybe <-- error.signal.map(_.collect { case (at, text) if at == part =>
        span(cls := "message error field-error", idAttr := s"new-job-error-$part", text)
      })
    def invalid(part: String): Modifier[HtmlElement] =
      Seq(
        cls("invalid") <-- error.signal.map(_.exists(_._1 == part)),
        aria.invalid <-- error.signal.map(e => if e.exists(_._1 == part) then "true" else "false"),
        aria.describedBy <-- error.signal.map(e => if e.exists(_._1 == part) then s"new-job-error-$part" else "")
      )

    val queueBox   = Field("Queue", "where the job waits for a worker",
      Field.choice(queue, queueNames, "choose a queue").amend(invalid("queue"))).amend(errorFor("queue"))
    val handlerBox = Field("Handler", "the code that runs the job",
      Field.choice(handler, handlerNames, "choose a handler").amend(invalid("handler"))).amend(errorFor("handler"))
    val rulesBox   = Field.group("Retry rules (optional)", cls("invalid") <-- error.signal.map(_.exists(_._1 == "rules")),
      rules.view,
      small("by error code, before the queue's own rules: retry, fail at once, or run a job (create ",
        "the missing user) and then retry. Without a match, the queue's rules apply."),
      errorFor("rules"))
    val whenBox    = Field.group("When", cls("invalid") <-- error.signal.map(_.exists(_._1 == "when")),
      when.view, errorFor("when"))
    val boxes = Map("queue" -> queueBox, "handler" -> handlerBox, "rules" -> rulesBox, "when" -> whenBox)

    div(
      h1("New job"),
      p(cls := "lead", "Puts a job in a queue, like your app does with POST /jobs."),
      p(cls := "enqueue-alt",
        Router.link(Page.Import(), cls := "button", "Many jobs from a CSV or JSON file"),
        Router.link(Page.Migrate, cls := "button", "Copy jobs from Sidekiq, Bull or another system")),
      form(
        cls := "card form",
        onSubmit.preventDefault.mapToUnit --> sends,
        onInput --> (_ => error.set(None)),
        onChange --> (_ => error.set(None)),
        when.when.signal.changes --> (_ => error.set(None)),
        div(cls := "two", queueBox, handlerBox),
        Field.group("Payload", payload.view, small("the job's input; the handler reads these values")),
        div(
          cls := "two",
          Field("Partition key (optional)", "jobs with the same key run one after another, in order",
            Field.textBox(key, "for example shop-7")),
          Field("Idempotency key (optional)", "the same key again returns the same job; nothing new is enqueued",
            Field.textBox(once, "for example order-1001"))
        ),
        div(
          cls := "two",
          Field("Priority", "0 to 9: a higher one starts first in its queue (5 is the usual)",
            Field.choice(level, Val(priorities), "5 (normal)")),
          Field("Unique key (optional)",
            "no second job with this key is enqueued while this one holds it",
            div(cls := "unique-field", Field.textBox(unique, "for example invoice-42"),
              select(aria.label := "How long the key is held", onChange.mapToValue --> scope,
                option(value := UniqueScope.Active.toString, "held until it has ended"),
                option(value := UniqueScope.Queued.toString, "held while it waits"),
                value <-- scope.signal)))
        ),
        rulesBox,
        whenBox,
        div(
          cls := "form-end",
          button(typ := "submit", cls := "button primary", "Enqueue job"),
          errorFor("")
        ),
        sends.events.flatMapSwitch(_ => send()) --> {
          case Left((part, problem)) =>
            error.set(Some(part -> problem))
            // The first wrong field gets the focus, so the user lands where the fix is.
            boxes.get(part).foreach { box =>
              Option(box.ref.querySelector("input, select, textarea"))
                .foreach(_.asInstanceOf[org.scalajs.dom.HTMLElement].focus())
            }
          case Right(job) =>
            Toast.ok(s"Job ${Format.shortId(job.id)} enqueued.")
            Router.go(Page.JobDetail(job.id))
        }
      )
    )

  /** Checks the form and builds the request, or says what is wrong. */
  def request(queue: String, handler: String, payload: Map[String, String], key: String,
      timing: Either[String, RescheduleRequest]): Reply[EnqueueRequest] =
    for
      _ <- Either.cond(queue.nonEmpty, (), "Choose a queue.")
      _ <- Either.cond(handler.nonEmpty, (), "Choose a handler.")
      t <- timing
    yield EnqueueRequest(queue, handler, payload, Option(key.trim).filter(_.nonEmpty),
      delaySeconds = t.delaySeconds, everySeconds = t.everySeconds, cron = t.cron,
      runAtLocal = t.runAtLocal, timeZone = t.timeZone)

  private def queueNames: Signal[List[String]] = ServerApi.queueNames.startWith(Nil)

  // Highest first; 5 is the empty choice.
  private val priorities: List[String] =
    (Priority.highest to Priority.lowest by -1).filterNot(_ == Priority.normal)
      .map(_.toString).toList

  private def handlerNames: Signal[List[String]] =
    ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
