// What the Slack app sends to Slack: answers to a command or a button (to its
// response_url) and messages in a channel or thread (chat.postMessage, with the bot token).
// Failures are logged, never thrown: Slack has already got its quick answer by then.
package zstrawberries.slack

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.alerts.{Secrets, Senders}

final class SlackApi(config: SlackConfig):
  def respond(responseUrl: String, body: Json.Obj): URIO[Client, Unit] =
    post(responseUrl, body.toJson, Headers.empty).flatMap {
      case Right(_) => ZIO.unit
      case Left(e)  => ZIO.logWarning(s"slack: answer not delivered: $e")
    }

  def postMessage(channel: String, threadTs: Option[String], body: Json.Obj): URIO[Client, Unit] =
    config.botToken match
      case None => ZIO.logWarning("slack: no ZSTRAWBERRIES_SLACK_BOT_TOKEN, so mentions and " +
          "direct messages can not be answered")
      case Some(token) =>
        val full = Json.Obj((List("channel" -> Json.Str(channel)) ++
          threadTs.map("thread_ts" -> Json.Str(_)) ++ body.fields).toSeq*)
        post(s"${config.api}/chat.postMessage", full.toJson,
          Headers("Authorization" -> s"Bearer $token")).flatMap {
          case Right(text) =>
            Senders.slackOk(text).catchAll(e => ZIO.logWarning(s"slack: ${e.message}"))
          case Left(e) => ZIO.logWarning(s"slack: message not delivered: $e")
        }

  private def post(url: String, body: String, headers: Headers)
      : URIO[Client, Either[String, String]] =
    val secrets = config.botToken.toList
    (for
      u    <- ZIO.fromEither(URL.decode(url)).mapError(_ => RuntimeException("not a URL"))
      // A pooled connection the other side has closed fails at once: try a new one.
      res  <- ZIO.serviceWithZIO[Client](_.batched(Request.post(u, Body.fromString(body))
                .addHeaders(headers ++
                  Headers("Content-Type" -> "application/json; charset=utf-8"))))
                .retry(Schedule.recurs(2) && Schedule.spaced(300.millis))
      text <- res.body.asString
      _    <- ZIO.unless(res.status.isSuccess)(
                ZIO.fail(RuntimeException(s"answered ${res.status.code}: ${text.take(200)}")))
    yield text)
      .timeoutFail(RuntimeException("no answer within 10 s"))(10.seconds)
      .mapError(e => Secrets.redact(Option(e.getMessage).getOrElse(e.toString), secrets))
      .either
