// New job: a form that sends one EnqueueRequest (POST /jobs), the same request a Rails
// app, the command line or curl would send. After it, the new job's page opens.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import scala.scalajs.js
import zstrawberries.model.{EnqueueRequest, Job}

object EnqueuePage:
  enum When:
    case Now, Later, At, Every, Cron

  def view: HtmlElement =
    val queue   = Var("")
    val handler = Var("")
    val payload = KeyValues.Editor(List("count" -> "8", "delay_ms" -> "400"))
    val key     = Var("")
    val when    = Var(When.Now)
    val amount  = Var("") // seconds for Later and Every, a date-time for At, a cron line
    val sends   = EventBus[Unit]()
    val error   = Var(Option.empty[String])

    // Reading the Vars with now() is fine here: we want their values at the click.
    def send(): EventStream[Reply[Job]] =
      request(queue.now(), handler.now(), payload.values, key.now(), when.now(), amount.now()) match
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
        Field("Partition key (optional)", "jobs with the same key run one after another, in order",
          Field.textBox(key, "for example shop-7")),
        div(
          cls := "field",
          span(cls := "field-caption", "When"),
          div(cls := "segmented", When.values.toList.map(w => choice(w, when))),
          child <-- when.signal.map(w => whenInput(w, amount)),
          when.signal.changes --> (_ => amount.set("")) // a new choice starts empty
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

  private def choice(w: When, when: Var[When]): HtmlElement =
    val text = w match
      case When.Now   => "Now"
      case When.Later => "After a delay"
      case When.At    => "At a time"
      case When.Every => "Repeat"
      case When.Cron  => "Cron"
    button(typ := "button", cls := "seg", cls("on") <-- when.signal.map(_ == w), text,
      onClick --> (_ => when.set(w)))

  private def whenInput(w: When, amount: Var[String]): Node =
    w match
      case When.Now   => small("as soon as a worker is free")
      case When.Later => div(Field.number(amount, "seconds, for example 60"), small("seconds from now"))
      case When.At    => div(input(typ := "datetime-local", onInput.mapToValue --> amount), small("your local time"))
      case When.Every => div(Field.number(amount, "seconds, for example 300"), small("runs again every N seconds"))
      case When.Cron  => div(Field.textBox(amount, "0 9 * * 1"), small("minute hour day month weekday, in UTC"))

  /** Checks the form and builds the request, or says what is wrong. */
  def request(queue: String, handler: String, payload: Map[String, String], key: String,
      when: When, amount: String): Reply[EnqueueRequest] =
    val text = amount.trim
    def seconds = text.toLongOption.filter(_ > 0).toRight("type a number of seconds above 0")
    val base = EnqueueRequest(queue, handler, payload, Option(key.trim).filter(_.nonEmpty))
    for
      _   <- Either.cond(queue.nonEmpty, (), "Choose a queue.")
      _   <- Either.cond(handler.nonEmpty, (), "Choose a handler.")
      req <- when match
               case When.Now   => Right(base)
               case When.Later => seconds.map(s => base.copy(delaySeconds = Some(s)))
               case When.Every => seconds.map(s => base.copy(everySeconds = Some(s)))
               case When.Cron  => Either.cond(text.nonEmpty, base.copy(cron = Some(text)), "type a cron line")
               case When.At    =>
                 val millis = js.Date.parse(text)
                 Either.cond(text.nonEmpty && !millis.isNaN, base.copy(runAt = Some(millis.toLong)), "choose a date and time")
    yield req

  private def queueNames: Signal[List[String]] = ServerApi.queueNames.startWith(Nil)

  private def handlerNames: Signal[List[String]] =
    ServerApi.handlers.map(_.getOrElse(Nil)).startWith(Nil)
