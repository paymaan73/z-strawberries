// New job: a form that sends one EnqueueRequest (POST /jobs), the same request a Rails
// app, the command line or curl would send. After it, the new job's page opens.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{EnqueueRequest, Job, RescheduleRequest}

object EnqueuePage:
  def view: HtmlElement =
    val queue   = Var("")
    val handler = Var("")
    val payload = KeyValues.Editor(List("count" -> "8", "delay_ms" -> "400"))
    val key     = Var("")
    val when    = WhenPicker(When.values.toList, When.Now)
    val once    = Var("")
    val rules   = RetryRulesEditor(queueNames, handlerNames)
    val sends   = EventBus[Unit]()
    val error   = Var(Option.empty[String])

    // Reading the Vars with now() is fine here: we want their values at the click.
    def send(): EventStream[Reply[Job]] =
      request(queue.now(), handler.now(), payload.values, key.now(), when.timing)
        .flatMap(r => rules.rules.map(rs => r.copy(retry = rs,
          idempotencyKey = Option(once.now().trim).filter(_.nonEmpty)))) match
        case Left(problem) => EventStream.fromValue(Left(problem))
        case Right(req)    => ServerApi.enqueue(req)

    div(
      h1("New job"),
      p(cls := "lead", "Puts a job in a queue, like your app does with POST /jobs."),
      form(
        cls := "card form",
        onSubmit.preventDefault.mapToUnit --> sends,
        div(
          cls := "two",
          Field("Queue", "where the job waits for a worker", Field.choice(queue, queueNames, "choose a queue")),
          Field("Handler", "the code that runs the job", Field.choice(handler, handlerNames, "choose a handler"))
        ),
        div(cls := "field", span(cls := "field-caption", "Payload"), payload.view,
          small("the job's input; the handler reads these values")),
        div(
          cls := "two",
          Field("Partition key (optional)", "jobs with the same key run one after another, in order",
            Field.textBox(key, "for example shop-7")),
          Field("Idempotency key (optional)", "the same key again returns the same job; nothing new is enqueued",
            Field.textBox(once, "for example order-1001"))
        ),
        div(cls := "field", span(cls := "field-caption", "Retry rules (optional)"), rules.view,
          small("by error code, before the queue's own rules: retry, fail at once, or run a job (create ",
            "the missing user) and then retry. Without a match, the queue's rules apply.")),
        div(
          cls := "field",
          span(cls := "field-caption", "When"),
          when.view
        ),
        div(
          cls := "form-end",
          button(typ := "submit", cls := "button primary", "Enqueue job"),
          child.maybe <-- error.signal.map(_.map(text => span(cls := "message error", text)))
        ),
        sends.events.flatMapSwitch(_ => send()) --> {
          case Left(problem) => error.set(Some(problem))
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

  private def handlerNames: Signal[List[String]] =
    ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
