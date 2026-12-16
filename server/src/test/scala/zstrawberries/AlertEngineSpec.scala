// Alerting on a running engine, against local fake receivers: one signed webhook message
// per incident and one when it is resolved, retries with backoff, the Slack, Teams and
// email formats, the API (checks, masked secrets, test messages, acknowledge), and a new
// engine on the same store that sends what the old one did not, once.
package zstrawberries

import java.util.Base64
import zio.*
import zio.http.*
import zio.json.*
import zio.test.*
import zstrawberries.AlertTestKit.*
import zstrawberries.alerts.*
import zstrawberries.model.*
import zstrawberries.store.InMemoryStore

object AlertEngineSpec extends ZIOSpecDefault:
  val failures = AlertRule("r1", "Payment failures", AlertKind.JobFailed, queues = List("payments"),
    resolveAfterMinutes = 0, cooldownMinutes = 30)

  def boom(e: zstrawberries.engine.Engine) =
    TestKit.enqueue(e, TestKit.request("payments", "boom"))

  def call(routes: Routes[Any, Response], method: Method, path: String, body: String = "")
      : Task[(Int, String)] =
    val req = Request(method = method, url = URL.decode(path).toOption.get,
      body = if body.isEmpty then Body.empty else Body.fromString(body))
      .addHeader("Content-Type", "application/json")
    ZIO.scoped(routes.runZIO(req).flatMap(r => r.body.asString.map(r.status.code -> _)))

  def spec = suite("alerting on an engine")(
    test("a failing job sends one signed webhook message, and one when it is resolved") {
      for
        fake   <- fakeHttp
        store  <- InMemoryStore.make()
        _      <- save(store, AlertChange.ChannelSaved(webhook(fake)),
                    AlertChange.RuleSaved(failures))
        pair   <- engine(store)
        (e, _)  = pair
        _      <- ZIO.foreachDiscard(1 to 3)(_ => boom(e))
        seen   <- fake.waitFor(2)
        _      <- ZIO.sleep(600.millis)
        after  <- fake.seen.get
        all    <- store.alerts.map(_.sorted)
        bodies  = after.map(_.body.fromJson[zio.json.ast.Json.Obj].toOption.get)
        events  = bodies.flatMap(_.get("event")).map(_.toString)
        signed  = after.forall(s => s.headers.get("x-zs-signature").contains(
                    Hmac.webhook("s3cret-key", s.headers("x-zs-timestamp").toLong, s.body)))
      yield assertTrue(
        after.size == 2,                    // nothing more came
        events == Vector("\"incident.opened\"", "\"incident.resolved\""),
        signed,
        after.map(_.headers("x-zs-delivery")).distinct.size == 2,
        all.map(_.count).sum == 3,           // three failures counted, one message
        all.forall(!_.open), all.forall(_.pending.isEmpty),
        all.flatMap(_.deliveries).count(_.ok) == 2,
        after.head.body.contains("card_declined"), after.head.path == "/hook"
      )
    },
    test("a failing receiver is tried again with backoff; a 404 is not tried again") {
      for
        good   <- fakeHttp
        bad    <- fakeHttp
        _      <- good.codes.set(List(500, 503))
        _      <- bad.codes.set(List(404, 404, 404))
        store  <- InMemoryStore.make()
        _      <- save(store, AlertChange.ChannelSaved(webhook(good)),
                    AlertChange.ChannelSaved(webhook(bad).copy(name = "broken")),
                    AlertChange.RuleSaved(failures.copy(resolveAfterMinutes = 60)))
        pair   <- engine(store)
        _      <- boom(pair._1)
        tries  <- good.waitFor(3)
        done   <- incidents(store)(_.exists(_.deliveries.size == 2))
        _      <- ZIO.sleep(300.millis)
        once   <- bad.seen.get
        d       = done.head.deliveries
      yield assertTrue(
        tries.size == 3, tries.map(_.headers("x-zs-delivery")).distinct.size == 1,
        once.size == 1,
        d.exists(x => x.channel == "hook" && x.ok && x.attempts == 3),
        d.exists(x => x.channel == "broken" && !x.ok && x.attempts == 1 &&
          x.message.contains("404") && !x.message.contains("/hook"))
      )
    },
    test("Slack (webhook and bot token), Teams and email each get their own format") {
      for
        fake   <- fakeHttp
        smtp   <- fakeSmtp
        store  <- InMemoryStore.make()
        cfg     = config.copy(slackApi = fake.url, smtp = Some(SmtpConfig("127.0.0.1", smtp.port,
                    Some("zs"), Some("pw"), "zs@test.local", "off")))
        _      <- save(store,
                    AlertChange.ChannelSaved(AlertChannel("slack", ChannelKind.Slack,
                      url = Some(s"${fake.url}/slack"))),
                    AlertChange.ChannelSaved(AlertChannel("bot", ChannelKind.Slack,
                      token = Some("xoxb-test-token"), channel = Some("C123"))),
                    AlertChange.ChannelSaved(AlertChannel("teams", ChannelKind.Teams,
                      url = Some(s"${fake.url}/teams"))),
                    AlertChange.ChannelSaved(AlertChannel("mail", ChannelKind.Email,
                      to = List("ops@test.local"))),
                    AlertChange.RuleSaved(failures.copy(resolveAfterMinutes = 60,
                      severity = Severity.Critical)))
        pair   <- engine(store, cfg)
        _      <- boom(pair._1)
        seen   <- fake.waitFor(3)
        mails  <- smtp.messages.get.filterOrFail(_.nonEmpty)(RuntimeException("no mail"))
                    .retry(Schedule.spaced(50.millis) && Schedule.recurs(100))
        byPath  = seen.map(s => s.path -> s).toMap
        slack   = byPath("/slack").body
        bot     = byPath("/chat.postMessage")
        teams   = byPath("/teams").body
        mail    = mails.head
        encoded = mail.split("\n\n", 2)(1).replace("\n", "")
        text    = String(Base64.getDecoder.decode(encoded), "UTF-8")
      yield assertTrue(
        slack.contains("\"blocks\""), slack.contains("[CRITICAL]"), slack.contains("zs_ack"),
        slack.contains("Open in dashboard"), slack.contains("http://zs.test/#/jobs?status=Failed"),
        !slack.contains("zs_retry_failed"), // write buttons are off
        bot.headers.get("authorization").contains("Bearer xoxb-test-token"),
        bot.body.contains("\"channel\":\"C123\""),
        teams.contains("AdaptiveCard"), teams.contains("Open in dashboard"),
        mail.contains("Subject: [z-strawberries] [CRITICAL] Job"),
        mail.contains("To: ops@test.local"),
        text.contains("card_declined"), text.contains("Open in the dashboard")
      )
    },
    test("the API checks rules and channels, masks secrets, keeps them, tests and acknowledges") {
      val secretUrl = "https://hooks.slack.com/services/T000/B000/abcdefSECRET"
      for
        fake   <- fakeHttp
        store  <- InMemoryStore.make()
        pair   <- engine(store)
        (e, a)  = pair
        routes  = AlertRoutes.routes(e, a)
        slack   = AlertChannel("ops", ChannelKind.Slack, url = Some(secretUrl))
        saved  <- call(routes, Method.PUT, "/alerts/channels/ops", slack.toJson)
        masked  = saved._2.fromJson[AlertChannel].toOption.get
        again  <- call(routes, Method.PUT, "/alerts/channels/ops",
                    masked.copy(minSeverity = Severity.Warning).toJson)
        kept   <- store.alerts.map(_.channels("ops"))
        view   <- call(routes, Method.GET, "/alerts")
        badCh  <- call(routes, Method.PUT, "/alerts/channels/x",
                    AlertChannel("x", ChannelKind.Webhook).toJson)
        _      <- call(routes, Method.PUT, "/alerts/channels/hook", webhook(fake).toJson)
        badQ   <- call(routes, Method.POST, "/alerts/rules",
                    AlertRule("", "x", AlertKind.JobFailed, queues = List("nope")).toJson)
        rule   <- call(routes, Method.POST, "/alerts/rules",
                    failures.copy(id = "", channels = List("hook"), resolveAfterMinutes = 60)
                      .toJson)
        id      = rule._2.fromJson[AlertRule].toOption.get.id
        inUse  <- call(routes, Method.DELETE, "/alerts/channels/hook")
        tested <- call(routes, Method.POST, "/alerts/channels/hook/test")
        _      <- fake.codes.set(List(404))
        failed <- call(routes, Method.POST, "/alerts/channels/hook/test")
        _      <- boom(e)
        open   <- incidents(store)(_.exists(_.announcedAt.isDefined))
        acked  <- call(routes, Method.POST, s"/alerts/incidents/${open.head.id}/ack",
                    AckRequest(Some("sara")).toJson)
        list   <- call(routes, Method.GET, "/alerts/incidents?open=true")
        nope   <- call(routes, Method.POST, "/alerts/incidents/nope/ack", "{}")
        gone   <- call(routes, Method.DELETE, s"/alerts/rules/$id")
      yield assertTrue(
        saved._1 == 200, masked.url.contains("https://hooks.slack.com/****"),
        !saved._2.contains("SECRET"), again._1 == 200,
        kept.url.contains(secretUrl), kept.minSeverity == Severity.Warning,
        view._1 == 200, !view._2.contains("SECRET"), !view._2.contains("s3cret-key"),
        badCh._1 == 400, badQ._1 == 400, badQ._2.contains("nope"),
        rule._1 == 200, id.nonEmpty, inUse._1 == 409,
        tested._2.fromJson[AlertTestResult].exists(_.ok),
        failed._2.fromJson[AlertTestResult].exists(r => !r.ok && r.message.contains("404")),
        acked._2.fromJson[Incident].exists(_.ackedBy.contains("sara")),
        list._2.fromJson[List[Incident]].exists(_.size == 1),
        nope._1 == 404, gone._1 == 200
      )
    },
    test("a paused queue alerts after its limit and resolves when it is resumed") {
      for
        fake   <- fakeHttp
        store  <- InMemoryStore.make()
        _      <- save(store, AlertChange.ChannelSaved(webhook(fake)),
                    AlertChange.RuleSaved(AlertRule("p", "Paused", AlertKind.QueuePaused,
                      seconds = Some(1), resolveAfterMinutes = 0)))
        pair   <- engine(store)
        (e, _)  = pair
        _      <- e.queues.pause("emails", on = true).mapError(err => RuntimeException(err.message))
        opened <- fake.waitFor(1)
        _      <- e.queues.pause("emails", on = false)
                    .mapError(err => RuntimeException(err.message))
        both   <- fake.waitFor(2)
      yield assertTrue(opened.head.body.contains("Queue emails has been paused"),
        both(1).body.contains("incident.resolved"))
    },
    test("a new engine on the same log sends what the old one did not, once, and no duplicate") {
      for
        fake   <- fakeHttp
        _      <- fake.codes.set(List.fill(1000)(503))
        store  <- InMemoryStore.make()
        _      <- save(store, AlertChange.ChannelSaved(webhook(fake)),
                    AlertChange.RuleSaved(failures.copy(resolveAfterMinutes = 60)))
        first  <- Scope.make
        pair   <- first.extend[Client](engine(store, config.copy(retries = 1000)))
        _      <- boom(pair._1)
        _      <- fake.waitFor(2)
        _      <- first.close(Exit.unit) // a handover: the old leader's engine stops
        held   <- store.alerts.map(_.open)
        tried  <- fake.seen.get.map(_.size)
        _      <- ZIO.sleep(300.millis)
        still  <- fake.seen.get.map(_.size)
        _      <- fake.codes.set(Nil)
        second <- engine(store)
        _      <- boom(second._1) // the same group fails again on the new engine
        _      <- incidents(store)(_.forall(_.pending.isEmpty))
        _      <- ZIO.sleep(500.millis)
        all    <- fake.seen.get
        ok      = all.drop(tried)
        now    <- store.alerts.map(_.sorted)
      yield assertTrue(
        held.size == 1, held.head.pending.nonEmpty, // stored, not delivered
        still == tried,                             // the old engine sends nothing more
        ok.size == 1, ok.head.headers("x-zs-delivery") == s"${held.head.id}:1",
        now.size == 1, now.head.count == 2           // the new failure joined the incident
      )
    }
  ).provideSome[Scope](Client.default) @@ TestKit.aspects @@ TestAspect.sequential
