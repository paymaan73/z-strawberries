// The Slack app's HTTPS endpoints (docs/slack.md). They are public (Slack can not send our
// API key) and accept only requests signed with the app's signing secret. Slack wants an
// answer within 3 seconds: quick commands answer at once, slower work (the assistant, a
// button's action) runs in the background and answers through Slack.
//   POST /slack/commands      the /zs slash command (form encoded)
//   POST /slack/events        Events API: app mentions and direct messages (JSON)
//   POST /slack/interactions  button clicks (form encoded, a JSON `payload`)
package zstrawberries.slack

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.api.ProjectRoutes
import zstrawberries.ai.AiParts
import zstrawberries.slack.SlackBot.string

object SlackRoutes:
  /** The Slack app on the assistant's parts (same tools, same business context). */
  def make(config: SlackConfig, ai: AiParts, audit: SlackAudit = SlackAudit.none)
      : UIO[Routes[Client, Response]] =
    ZIO.logInfo(if !config.on then "slack: off (no ZSTRAWBERRIES_SLACK_SIGNING_SECRET)"
      else s"slack: on at /slack/commands, /slack/events, /slack/interactions; questions " +
        s"${if ai.assistant.isDefined then "answered by the assistant" else "get setup help"}" +
        s"; changes ${if !ai.tools.write then "off"
          else if config.restricted && config.writeUsers.isEmpty then
            "off (access control is on: set ZSTRAWBERRIES_SLACK_WRITE_USERS)"
          else "on, with Confirm"}" +
        (if config.botToken.isEmpty then "; no bot token (mentions are not answered)" else "")) *>
      routes(config, SlackBot(config, ai, SlackApi(config), audit))

  def routes(config: SlackConfig, bot: SlackBot): UIO[Routes[Client, Response]] =
    Ref.make(Map.empty[String, Long]).map { seen =>
      Routes(
        Method.POST / "slack" / "commands" -> handler((req: Request) =>
          verified(config, req)(body => commands(bot, body))),
        Method.POST / "slack" / "events" -> handler((req: Request) =>
          verified(config, req)(body => events(bot, req, body, seen))),
        Method.POST / "slack" / "interactions" -> handler((req: Request) =>
          verified(config, req)(body => interactions(bot, body)))
      )
    }

  private def verified(config: SlackConfig, req: Request)(
      use: String => URIO[Client, Response]): URIO[Client, Response] =
    config.signingSecret match
      case None => ZIO.succeed(ProjectRoutes.error(Status.NotFound,
          "the Slack app is not set up (ZSTRAWBERRIES_SLACK_SIGNING_SECRET); see docs/slack.md"))
      case Some(secret) =>
        for
          body <- req.body.asString.orElseSucceed("")
          now  <- Clock.instant.map(_.getEpochSecond)
          bad   = SlackSignature.check(secret, req.rawHeader("X-Slack-Request-Timestamp"),
                    req.rawHeader("X-Slack-Signature"), body, now, config.maxSkewSeconds)
          out  <- bad match
                    case Some(why) =>
                      ZIO.logWarning(s"slack: request refused: $why")
                        .as(ProjectRoutes.error(Status.Unauthorized, s"not from Slack: $why"))
                    case None => use(body)
        yield out

  def form(body: String): Map[String, String] =
    body.split('&').toList.filter(_.nonEmpty).map(_.split("=", 2) match
      case Array(k, v) => decode(k) -> decode(v)
      case Array(k)    => decode(k) -> "").toMap

  private def decode(s: String) = URLDecoder.decode(s, UTF_8)

  private def commands(bot: SlackBot, body: String): URIO[Client, Response] =
    val f = form(body)
    bot.command(f.getOrElse("text", ""), f.getOrElse("user_id", ""), f.get("channel_id"),
      f.get("response_url")).flatMap { (reply, later) =>
      ZIO.foreachDiscard(later)(_.forkDaemon).as(Response.json(reply.json.toJson))
    }

  private def events(bot: SlackBot, req: Request, body: String, seen: Ref[Map[String, Long]])
      : URIO[Client, Response] =
    body.fromJson[Json.Obj] match
      case Left(_) => ZIO.succeed(ProjectRoutes.error(Status.BadRequest, "not JSON"))
      case Right(o) if string(o, "type").contains("url_verification") =>
        ZIO.succeed(Response.json(Json.Obj("challenge" ->
          Json.Str(string(o, "challenge").getOrElse(""))).toJson))
      // Slack sends an event again when we were slow; the first one is being answered.
      case Right(_) if req.rawHeader("X-Slack-Retry-Num").isDefined => ZIO.succeed(Response.ok)
      case Right(o) =>
        val id = string(o, "event_id").getOrElse("")
        val event = o.get("event").collect { case e: Json.Obj => e }
        for
          now   <- Clock.instant.map(_.toEpochMilli)
          fresh <- seen.modify(m =>
                     val kept = m.filter((_, at) => now - at < 600000L)
                     (id.isEmpty || !kept.contains(id), kept.updated(id, now)))
          _     <- ZIO.foreachDiscard(event.filter(_ => fresh).flatMap(asked))(
                     (text, user, ch, th) =>
                     bot.mention(text, user, ch, th).forkDaemon)
        yield Response.ok

  /** A mention of the app, or a direct message from a person (not a bot, not an edit). */
  def asked(e: Json.Obj): Option[(String, String, String, Option[String])] =
    val kind = string(e, "type")
    val person = !e.contains("bot_id") && string(e, "subtype").isEmpty
    val direct = kind.contains("message") && string(e, "channel_type").contains("im")
    Option.when(person && (kind.contains("app_mention") || direct))(()).flatMap(_ =>
      for
        text    <- string(e, "text")
        user    <- string(e, "user")
        channel <- string(e, "channel")
      yield (text, user, channel, string(e, "thread_ts").orElse(string(e, "ts"))))

  private def interactions(bot: SlackBot, body: String): URIO[Client, Response] =
    form(body).get("payload").flatMap(_.fromJson[Json.Obj].toOption) match
      case Some(p) if string(p, "type").contains("block_actions") =>
        bot.click(p).forkDaemon.as(Response.ok)
      case Some(_) => ZIO.succeed(Response.ok)
      case None    => ZIO.succeed(ProjectRoutes.error(Status.BadRequest, "no payload"))
