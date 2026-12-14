// Enqueue: a form that sends one EnqueueRequest (POST /jobs), the same request a Rails
// app or curl would send.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import zstrawberries.model.{EnqueueRequest, Job}

object EnqueuePage:
  def view: HtmlElement =
    val queue   = Var("")
    val handler = Var("")
    val payload = Var("""{"count": "8", "delay_ms": "400"}""")
    val key     = Var("")
    val delay   = Var("")
    val sends   = EventBus[Unit]()
    val answer  = Var[Option[Reply[Job]]](None)

    // Reading the Vars with now() is fine here: we want their values at the click.
    def send(): EventStream[Reply[Job]] =
      request(queue.now(), handler.now(), payload.now(), key.now(), delay.now()) match
        case Left(error) => EventStream.fromValue(Left(error))
        case Right(req)  => ServerApi.enqueue(req)

    div(
      h1("Enqueue a job"),
      form(
        cls := "card form",
        onSubmit.preventDefault.mapToUnit --> sends,
        Field("Queue", "where the job waits", Field.choice(queue, queueNames, "choose...")),
        Field("Handler", "what the job does", Field.choice(handler, handlerNames, "choose...")),
        Field("Payload", "a JSON object", Field.textBlock(payload, 4)),
        Field("Partition key", "same key = same lane = in order", Field.textBox(key, "shop-7")),
        Field("Delay (seconds)", "empty = run now", Field.textBox(delay, "0")),
        button(typ := "submit", cls := "button primary", "Enqueue"),
        sends.events.flatMapSwitch(_ => send()) --> (reply => answer.set(Some(reply))),
        child.maybe <-- answer.signal.map(_.map(show))
      )
    )

  /** Checks the form and builds the request, or says what is wrong. */
  def request(queue: String, handler: String, payload: String, key: String, delay: String)
      : Reply[EnqueueRequest] =
    for
      _      <- Either.cond(queue.nonEmpty, (), "choose a queue")
      _      <- Either.cond(handler.nonEmpty, (), "choose a handler")
      values <- Payload.parse(payload)
      wait   <- if delay.trim.isEmpty then Right(None)
                else delay.trim.toLongOption.map(Some(_)).toRight("the delay must be a number")
    yield EnqueueRequest(queue, handler, values, Option(key.trim).filter(_.nonEmpty), wait)

  private def show(reply: Reply[Job]): HtmlElement =
    reply match
      case Left(error) => p(cls := "message error", error)
      case Right(job)  =>
        p(
          cls := "message ok",
          s"Job ${Format.shortId(job.id)} is ${job.status}. ",
          Router.link(Page.JobDetail(job.id), "Open it.")
        )

  private def queueNames: Signal[List[String]] = ServerApi.queueNames.startWith(Nil)

  private def handlerNames: Signal[List[String]] =
    ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
