// Calls the server with FetchStream and decodes the JSON answers with zio-json.
// Every call is an EventStream that emits one Reply: the value, or an error to show.
package zstrawberries.dashboard

import com.raquo.laminar.api.L.*
import org.scalajs.dom
import zio.json.*

/** What the server answered: Right(value), or Left(a message for the user). */
type Reply[A] = Either[String, A]

object Http:
  private val jsonHeader = "Content-Type" -> "application/json"

  // After an SSO sign-in every change carries the session's CSRF token (from the zs_csrf
  // cookie); the server refuses changes without it.
  private def csrf: Seq[(String, String)] =
    dom.document.cookie.split(';').map(_.trim).collectFirst {
      case c if c.startsWith("zs_csrf=") => "X-CSRF-Token" -> c.drop("zs_csrf=".length)
    }.toSeq

  private def writeHeaders: Seq[(String, String)] = jsonHeader +: csrf

  def get[A: JsonDecoder](url: String): EventStream[Reply[A]] =
    FetchStream.raw.get(url).flatMapSwitch(read[A]).recover(networkError)

  /** The answer as text, not decoded (a backup is saved as it came). */
  def text(url: String): EventStream[Reply[String]] =
    FetchStream.raw.get(url).flatMapSwitch { response =>
      EventStream.fromJsPromise(response.text()).map { body =>
        if response.status == 401 then Auth.needed.set(true)
        if response.ok then Right(body) else Left(problem(response.status, body))
      }
    }.recover(networkError)

  def post[A: JsonDecoder](url: String, body: String): EventStream[Reply[A]] =
    FetchStream.raw.post(url, _.body(body), _.headers(writeHeaders*))
      .flatMapSwitch(read[A]).recover(networkError)

  def put[A: JsonDecoder](url: String, body: String): EventStream[Reply[A]] =
    FetchStream.raw(_.PUT, url, _.body(body), _.headers(writeHeaders*))
      .flatMapSwitch(read[A]).recover(networkError)

  def delete[A: JsonDecoder](url: String): EventStream[Reply[A]] =
    FetchStream.raw(_.DELETE, url, _.headers(csrf*)).flatMapSwitch(read[A]).recover(networkError)

  // FetchStream.raw gives us the whole Response, so we can look at the status code.
  // A 2xx answer is decoded as A; any other answer becomes its error message.
  private def read[A: JsonDecoder](response: dom.Response): EventStream[Reply[A]] =
    EventStream.fromJsPromise(response.text()).map { text =>
      if response.status == 401 then Auth.needed.set(true)
      if response.ok then text.fromJson[A]
      else Left(problem(response.status, text))
    }

  // The API's errors look like {"message":"job 42 is running; stop or interrupt it first"}.
  // A 422 also lists the problems; only the message is shown.
  private def messageOf(text: String): String =
    text.fromJson[zio.json.ast.Json.Obj].toOption.flatMap(_.get("message")).collect {
      case zio.json.ast.Json.Str(m) => m
    }.getOrElse(text)

  /** The message shown when the server can not be reached at all. */
  val offline = "Can not reach the server. Check that it is running, then try again."

  // The server's own words, starting with a capital; a server error says that it is one.
  private def problem(status: Int, text: String): String =
    val message = messageOf(text).trim
    val said    = if message.isEmpty then s"The server answered with code $status." else message.capitalize
    if status >= 500 then s"The server had a problem: $said" else said

  // The server is down or unreachable: show it instead of failing the stream.
  private val networkError: PartialFunction[Throwable, Option[Reply[Nothing]]] =
    case _ => Some(Left(offline))
