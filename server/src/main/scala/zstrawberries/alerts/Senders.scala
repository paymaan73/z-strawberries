// Sends one message to one channel, once. Retries and bookkeeping are the runner's
// (ProjectAlerts). Error texts are cleaned of the channel's secrets before anyone sees them.
package zstrawberries.alerts

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*

/** Why a send failed. `permanent`: trying again will not help (a wrong URL, 404). */
final case class SendError(message: String, permanent: Boolean = false,
    retryAfter: Option[Duration] = None)

final class Senders(client: Client, config: AlertConfig):
  def send(c: AlertChannel, m: Outgoing, interactive: Boolean): IO[SendError, Unit] =
    val run = c.kind match
      case ChannelKind.Slack   => slack(c, m, interactive)
      case ChannelKind.Webhook => webhook(c, m)
      case ChannelKind.Teams   => teams(c, m)
      case ChannelKind.Email   => email(c, m)
    run.timeoutFail(SendError(s"no answer within ${config.sendTimeout.toSeconds} s"))(
      config.sendTimeout).mapError(e => e.copy(message = Secrets.redact(e.message, Secrets.of(c))))

  private def slack(c: AlertChannel, m: Outgoing, interactive: Boolean): IO[SendError, Unit] =
    val body = Messages.slack(m, interactive, config.writeButtons && interactive)
    (c.url, c.token, c.channel) match
      case (Some(url), _, _) => post(url, body.toJson, Headers.empty).unit
      case (None, Some(token), Some(channel)) =>
        val withChannel = Json.Obj((("channel" -> Json.Str(channel)) +: body.fields).toSeq*)
        post(s"${config.slackApi}/chat.postMessage", withChannel.toJson,
          Headers("Authorization" -> s"Bearer $token")).flatMap(Senders.slackOk)
      case _ => ZIO.fail(SendError("give a webhook URL, or a bot token and a channel", true))

  private def webhook(c: AlertChannel, m: Outgoing): IO[SendError, Unit] =
    c.url match
      case None => ZIO.fail(SendError("no URL", permanent = true))
      case Some(url) =>
        val body = Messages.webhook(m).toJson
        Clock.instant.flatMap { now =>
          val at = now.getEpochSecond
          val signed = c.secret.fold(Headers.empty)(s =>
            Headers("X-ZS-Signature" -> Hmac.webhook(s, at, body)))
          post(url, body, Headers("X-ZS-Delivery" -> m.deliveryId, "X-ZS-Timestamp" -> at.toString,
            "X-ZS-Event" -> s"incident.${m.kind.toString.toLowerCase}") ++ signed).unit
        }

  private def teams(c: AlertChannel, m: Outgoing): IO[SendError, Unit] =
    c.url.fold(ZIO.fail(SendError("no URL", permanent = true)))(url =>
      post(url, Messages.teams(m).toJson, Headers.empty).unit)

  private def email(c: AlertChannel, m: Outgoing): IO[SendError, Unit] =
    config.smtp match
      case None => ZIO.fail(SendError("SMTP is not set up on the server " +
          "(ZSTRAWBERRIES_SMTP_HOST)", permanent = true))
      case Some(smtp) if c.to.isEmpty => ZIO.fail(SendError("no recipients", permanent = true))
      case Some(smtp) =>
        Smtp.send(smtp, c.to, Messages.emailSubject(m), Messages.emailBody(m), config.sendTimeout)
          .mapError(e => SendError(Option(e.getMessage).getOrElse(e.toString),
            permanent = e.isInstanceOf[IllegalArgumentException]))

  /** POSTs JSON; a 2xx answer is the body, 429 says when to try again, other 4xx are
    * permanent (except 408), 5xx and network errors are worth a retry. */
  private def post(url: String, body: String, headers: Headers): IO[SendError, String] =
    ZIO.fromEither(URL.decode(url)).mapError(_ => SendError("not a valid URL", permanent = true))
      .flatMap { u =>
        val request = Request.post(u, Body.fromString(body)).addHeaders(headers ++ Headers(
          "Content-Type" -> "application/json; charset=utf-8", "User-Agent" -> "z-strawberries"))
        client.batched(request)
          .mapError(e => SendError(Option(e.getMessage).getOrElse(e.getClass.getSimpleName)))
          .flatMap { res =>
            res.body.asString.orElseSucceed("").flatMap { text =>
              val code = res.status.code
              if res.status.isSuccess then ZIO.succeed(text)
              else
                val wait = res.rawHeader("Retry-After").flatMap(_.trim.toLongOption)
                  .map(s => Duration.fromSeconds(s.min(300)))
                ZIO.fail(SendError(s"answered $code: ${text.take(200)}",
                  permanent = code >= 400 && code < 500 && code != 429 && code != 408,
                  retryAfter = wait))
            }
          }
      }

object Senders:
  /** Slack's Web API answers 200 with {"ok": false, "error": ...} when it refuses. */
  def slackOk(text: String): IO[SendError, Unit] =
    text.fromJson[Json.Obj].toOption.flatMap(_.get("ok")) match
      case Some(Json.Bool(true)) => ZIO.unit
      case _ =>
        val error = text.fromJson[Json.Obj].toOption.flatMap(_.get("error")).collect {
          case Json.Str(e) => e
        }.getOrElse(text.take(200))
        ZIO.fail(SendError(s"Slack said: $error",
          permanent = !Set("ratelimited", "service_unavailable", "internal_error")(error)))
