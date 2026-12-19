// The Slack app against a fake Slack (a local HTTP server): signed requests only, slash
// commands, changes behind write mode and a Confirm button, questions answered by the
// assistant (or setup help without a key), mentions answered in a thread, and the alert
// message buttons.
package zstrawberries

import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.AlertTestKit.*
import zstrawberries.ai.*
import zstrawberries.alerts.*
import zstrawberries.api.{ApiRoutes, ProjectRoutes}
import zstrawberries.api.ProjectRoutes.Answer
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.slack.*
import zstrawberries.store.InMemoryStore

object SlackSpec extends ZIOSpecDefault:
  val secret = "8f742231b10e8888abcd99yyyzzz85a5"

  def directory(e: Engine, a: Alerting): ProjectDirectory[Answer] =
    new ProjectDirectory[Answer]:
      def org: UIO[OrgInfo] = e.queues.infos.map(qs => OrgInfo("t", "T", cluster = false,
        List(ProjectInfo("default", "Default", 0L, true, qs.map(_.config), 0, 0, 0))))
      def project(name: String) = org.map(_.projects.head)
      def add(req: NewProject) = ZIO.fail(ApiError.Conflict("no"))
      def change(name: String, c: ProjectChange) = ZIO.fail(ApiError.Conflict("no"))
      def remove(name: String) = ZIO.fail(ApiError.Conflict("no"))
      def find(name: String): UIO[Option[Answer]] = ZIO.succeed(Option.when(name == "default")(
        ProjectRoutes.answer(ApiRoutes.routes(e) ++ AlertRoutes.routes(e, a))))

  final case class Bot(routes: Routes[Client, Response], engine: Engine, fake: Fake)

  /** The Slack routes on an engine with alerting; `claude`: a fake model, else none. */
  def bot(write: Boolean, claude: Option[Claude] = None, users: Set[String] = Set.empty,
      restricted: Boolean = false, audit: SlackAudit = SlackAudit.none)
      : ZIO[Scope & Client, Throwable, Bot] =
    for
      fake    <- fakeHttp
      store   <- InMemoryStore.make()
      pair    <- AlertTestKit.engine(store)
      (e, a)   = pair
      server  <- AiTestKit.serverRoutes(WorkSwitch(), List("default" -> e))
      context <- AiTestKit.memoryContext
      ai       = AiConfig.from(_ => None).copy(write = write,
                   apiKey = claude.map(_ => "test-key"))
      parts   <- AiSetup.parts(ai, directory(e, a), server, None, context, claude)
      config   = SlackConfig(Some(secret), Some("xoxb-bot"), "default", Map("C9" -> "default"),
                   users, fake.url, "http://zs.test", restricted = restricted)
      routes  <- SlackRoutes.routes(config, SlackBot(config, parts, SlackApi(config), audit))
    yield Bot(routes, e, fake)

  def signed(path: String, body: String, form: Boolean = true, ts: Option[Long] = None,
      sig: Option[String] = None): UIO[Request] =
    Clock.instant.map { now =>
      val stamp = ts.getOrElse(now.getEpochSecond).toString
      Request.post(URL.decode(path).toOption.get, Body.fromString(body)).addHeaders(Headers(
        "X-Slack-Request-Timestamp" -> stamp,
        "X-Slack-Signature" -> sig.getOrElse(SlackSignature.sign(secret, stamp, body)),
        "Content-Type" -> (if form then "application/x-www-form-urlencoded"
                           else "application/json")))
    }

  def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8")

  def command(b: Bot, text: String, user: String = "U1"): ZIO[Client, Throwable, (Int, Json.Obj)] =
    val body = s"command=%2Fzs&text=${enc(text)}&user_id=$user&channel_id=C9" +
      s"&response_url=${enc(b.fake.url + "/respond")}"
    signed("/slack/commands", body).flatMap(r => ZIO.scoped(b.routes.runZIO(r)
      .flatMap(res => res.body.asString.map(t => res.status.code ->
        t.fromJson[Json.Obj].getOrElse(Json.Obj()))))).mapError(e => RuntimeException(e.toString))

  def click(b: Bot, actionId: String, value: String, user: String = "U1")
      : ZIO[Client, Throwable, Int] =
    val payload = Json.Obj("type" -> Json.Str("block_actions"),
      "user" -> Json.Obj("id" -> Json.Str(user)),
      "response_url" -> Json.Str(b.fake.url + "/respond"),
      "actions" -> Json.Arr(Json.Obj("action_id" -> Json.Str(actionId),
        "value" -> Json.Str(value)))).toJson
    signed("/slack/interactions", s"payload=${enc(payload)}")
      .flatMap(r => ZIO.scoped(b.routes.runZIO(r).map(_.status.code)))

  def text(o: Json.Obj): String = o.get("text").collect { case Json.Str(s) => s }.getOrElse("")
  def failedJob(e: Engine) = AiTestKit.ran(e, "payments", "boom", JobStatus.Failed)

  def spec = suite("the Slack app")(
    test("requests must carry a valid, fresh Slack signature") {
      for
        b      <- bot(write = false)
        now    <- Clock.instant.map(_.getEpochSecond)
        none   <- ZIO.scoped(b.routes.runZIO(Request.post(URL.decode("/slack/commands")
                    .toOption.get, Body.fromString("text=status"))).map(_.status.code))
        wrong  <- signed("/slack/commands", "text=status", sig = Some("v0=deadbeef"))
                    .flatMap(r => ZIO.scoped(b.routes.runZIO(r).map(_.status.code)))
        old    <- signed("/slack/commands", "text=status", ts = Some(now - 600))
                    .flatMap(r => ZIO.scoped(b.routes.runZIO(r).map(_.status.code)))
        off    <- SlackRoutes.routes(SlackConfig.from(_ => None, "http://x"),
                    SlackBot(SlackConfig.from(_ => None, "http://x"), null, null))
        offCode <- ZIO.scoped(off.runZIO(Request.post(URL.decode("/slack/events").toOption.get,
                    Body.empty)).map(_.status.code))
        // Slack's documented example.
        example = SlackSignature.sign("8f742231b10e8888abcd99yyyzzz85a5", "1531420618",
                    "token=xyzz0WbapA4vBCDEFasx0q6G&team_id=T1DC2JH3J&team_domain=testteamnow&" +
                    "channel_id=G8PSS9T3V&channel_name=foobar&user_id=U2CERLKJA&" +
                    "user_name=roadrunner&command=%2Fwebhook-collect&text=&response_url=" +
                    "https%3A%2F%2Fhooks.slack.com%2Fcommands%2FT1DC2JH3J%2F397700885554%2F" +
                    "96rGlfmibIGlgcZRskXaIFfN&trigger_id=398738663015.47445629121.803a0bc887a" +
                    "14d10d2c447fce8b6703c")
      yield assertTrue(none == 401, wrong == 401, old == 401, offCode == 404,
        example == "v0=a2114d57b48eac39b9ad189dd8316235a7b4a8d21a10bd27519666489c69b503")
    },
    test("/zs status, busy, alerts and help answer at once") {
      for
        b      <- bot(write = false)
        _      <- failedJob(b.engine)
        status <- command(b, "status")
        busy   <- command(b, "busy")
        alerts <- command(b, "alerts default")
        help   <- command(b, "help")
      yield assertTrue(
        status._1 == 200, text(status._2).contains("*Project default*"),
        text(status._2).contains("`payments`: 0 waiting, 0 running, 1 failed"),
        status._2.get("response_type").contains(Json.Str("in_channel")),
        text(busy._2).contains("Nothing runs in default"),
        text(alerts._2).contains("No open incidents"),
        text(help._2).contains("/zs retry")
      )
    },
    test("changes need write mode, an allowed user and a click on Confirm") {
      for
        off     <- bot(write = false)
        job1    <- failedJob(off.engine)
        refused <- command(off, s"retry ${job1.id.take(8)}")
        b       <- bot(write = true, users = Set("U1"))
        job     <- failedJob(b.engine)
        other   <- command(b, s"retry ${job.id}", user = "U2")
        offer   <- command(b, s"retry ${job.id}")
        blocks   = offer._2.toJson
        value    = offer._2.get("blocks").collect { case Json.Arr(bs) => bs }.toList.flatten
                     .flatMap(_.toJson.fromJson[Json.Obj].toOption)
                     .flatMap(_.get("elements").collect { case Json.Arr(es) => es }.toList.flatten)
                     .flatMap(_.toJson.fromJson[Json.Obj].toOption)
                     .find(_.get("action_id").contains(Json.Str("zs_confirm")))
                     .flatMap(_.get("value")).collect { case Json.Str(v) => v }.get
        before  <- b.fake.seen.get.map(_.size)
        _       <- click(b, "zs_confirm", value)
        answers <- b.fake.waitFor(before + 1, "answers")
        again   <- TestKit.waitFor(b.engine, job.id)(_.updatedAt > job.updatedAt)
      yield assertTrue(
        text(refused._2).contains("ZSTRAWBERRIES_AI_WRITE=on"),
        text(other._2).contains("may not make changes"),
        blocks.contains("zs_confirm"), blocks.contains("zs_cancel"),
        answers.last.path == "/respond", answers.last.body.contains("Done by <@U1>"),
        answers.last.body.contains("\"replace_original\":true"),
        again.updatedAt > job.updatedAt
      )
    },
    test("with access control on, changes need the Slack write list; every one is audited") {
      def confirmValue(offer: Json.Obj): String =
        offer.get("blocks").collect { case Json.Arr(bs) => bs }.toList.flatten
          .flatMap(_.toJson.fromJson[Json.Obj].toOption)
          .flatMap(_.get("elements").collect { case Json.Arr(es) => es }.toList.flatten)
          .flatMap(_.toJson.fromJson[Json.Obj].toOption)
          .find(_.get("action_id").contains(Json.Str("zs_confirm")))
          .flatMap(_.get("value")).collect { case Json.Str(v) => v }.get
      for
        seen    <- Ref.make(Vector.empty[(String, String, String)])
        audit    = new SlackAudit:
                     def record(user: String, action: String, target: String, project: String,
                         result: String, detail: String) =
                       seen.update(_ :+ (user, action, result))
        nobody  <- bot(write = true, restricted = true, audit = audit)
        job0    <- failedJob(nobody.engine)
        refused <- command(nobody, s"retry ${job0.id}")
        _       <- click(nobody, "zs_ack", """{"p":"default","i":"x"}""")
        _       <- nobody.fake.waitFor(1, "answers")
        b       <- bot(write = true, users = Set("U1"), restricted = true, audit = audit)
        job     <- failedJob(b.engine)
        offer   <- command(b, s"retry ${job.id}")
        before  <- b.fake.seen.get.map(_.size)
        _       <- click(b, "zs_confirm", confirmValue(offer._2))
        _       <- b.fake.waitFor(before + 1, "answers")
        records <- seen.get
      yield assertTrue(
        text(refused._2).contains("ZSTRAWBERRIES_SLACK_WRITE_USERS"),
        records.contains(("U1", "alerts.ack", "denied")),
        records.contains(("U1", "retry_job", "ok")))
    },
    test("questions: setup help without a key, the assistant's answer with one") {
      for
        off    <- bot(write = false)
        quick  <- command(off, "what failed in payments in the last hour?")
        help   <- off.fake.waitFor(1, "answers")
        claude <- AiTestKit.fake(_ => AiTestKit.text("## Payments\n**1 job failed** with " +
                    "`card_declined`; see [the docs](https://example.com/d)."))
        b      <- bot(write = false, claude = Some(claude))
        _      <- command(b, "what failed in payments in the last hour?")
        reply  <- b.fake.waitFor(1, "answers")
        asked  <- claude.seen.get
        body    = reply.head.body.fromJson[Json.Obj].toOption.get
      yield assertTrue(
        text(quick._2).contains("Looking into it"),
        help.head.body.contains("ANTHROPIC_API_KEY"), help.head.body.contains("/zs status"),
        text(body).contains("*Payments*"), text(body).contains("*1 job failed*"),
        text(body).contains("<https://example.com/d|the docs>"),
        asked.head.messages.last.blocks.toString.contains("what failed in payments")
      )
    },
    test("events: the URL check, a mention answered in its thread, repeats ignored") {
      for
        b      <- bot(write = false)
        check  <- signed("/slack/events", """{"type":"url_verification","challenge":"abc123"}""",
                    form = false).flatMap(r => ZIO.scoped(b.routes.runZIO(r)
                    .flatMap(_.body.asString)))
        event   = """{"type":"event_callback","event_id":"Ev1","event":{"type":"app_mention",""" +
                  """"user":"U1","text":"<@UBOT> status","channel":"C9","ts":"171.5"}}"""
        _      <- signed("/slack/events", event, form = false)
                    .flatMap(r => ZIO.scoped(b.routes.runZIO(r)))
        _      <- signed("/slack/events", event, form = false)
                    .flatMap(r => ZIO.scoped(b.routes.runZIO(r)))
        retry  <- signed("/slack/events", event.replace("Ev1", "Ev2"), form = false)
                    .map(_.addHeader("X-Slack-Retry-Num", "1"))
                    .flatMap(r => ZIO.scoped(b.routes.runZIO(r)))
        posted <- b.fake.waitFor(1, "messages")
        _      <- ZIO.sleep(500.millis)
        all    <- b.fake.seen.get
        bot    <- SlackRoutes.asked(Json.Obj("type" -> Json.Str("message"),
                    "channel_type" -> Json.Str("im"), "bot_id" -> Json.Str("B1"),
                    "text" -> Json.Str("x"), "user" -> Json.Str("U1"),
                    "channel" -> Json.Str("D1"))).fold(ZIO.succeed(true))(_ => ZIO.succeed(false))
      yield assertTrue(
        check.contains("abc123"), retry.status.code == 200,
        all.size == 1, posted.head.path == "/chat.postMessage",
        posted.head.headers.get("authorization").contains("Bearer xoxb-bot"),
        posted.head.body.contains("\"thread_ts\":\"171.5\""),
        posted.head.body.contains("*Project default*"),
        bot // messages from bots are never answered
      )
    },
    test("the Acknowledge button acknowledges the incident") {
      for
        b      <- bot(write = false)
        _      <- save(b.engine.store, AlertChange.RuleSaved(AlertRule("r", "Fails",
                    AlertKind.JobFailed, resolveAfterMinutes = 60)))
        _      <- failedJob(b.engine)
        open   <- incidents(b.engine.store)(_.nonEmpty)
        value   = Json.Obj("p" -> Json.Str("default"), "i" -> Json.Str(open.head.id)).toJson
        _      <- click(b, "zs_ack", value)
        acked  <- incidents(b.engine.store)(_.exists(_.ackedAt.isDefined))
        said   <- b.fake.waitFor(1, "answers")
      yield assertTrue(acked.head.ackedBy.contains("<@U1> in Slack"),
        said.head.body.contains("Acknowledged by <@U1>"))
    },
    test("Markdown becomes Slack text, job ids become links") {
      val id = "1cf0d6ef-1111-2222-3333-444455556666"
      val out = SlackText.fromMarkdown(s"# Title\n- **bold** <b> job $id and `$id`", "http://zs",
        "shop")
      assertTrue(out.contains("*Title*"), out.contains("*bold*"), out.contains("&lt;b&gt;"),
        out.contains(s"<http://zs/#/jobs/$id?project=shop|1cf0d6ef>"), out.contains(s"`$id`"))
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential
