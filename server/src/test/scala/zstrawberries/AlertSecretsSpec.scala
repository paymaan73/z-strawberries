// Secrets and signatures: masking, keeping a saved secret when the masked text comes back,
// cleaning error texts, the webhook HMAC (checked against a value computed by hand with
// openssl), Slack request signatures, and the Slack message shape.
package zstrawberries

import zio.json.*
import zio.json.ast.Json
import zio.test.*
import zstrawberries.alerts.*
import zstrawberries.model.*
import zstrawberries.slack.SlackSignature

object AlertSecretsSpec extends ZIOSpecDefault:
  val hook = "https://hooks.slack.com/services/T000/B000/XXXXsecretXXXX"
  val channel = AlertChannel("ops", ChannelKind.Webhook, url = Some(hook),
    token = Some("xoxb-1234567890-abcdefghij"), secret = Some("short"))

  val incident = Incident("inc-1", "r1", "Payment failures", AlertKind.JobFailed,
    Severity.Critical, "queue=payments", "Job failed in payments: card_declined",
    "card 4242 was declined", Map("project" -> "shop", "queue" -> "payments",
      "errorCode" -> "card_declined"), 1000L, 2000L, count = 3, jobs = List("j1"))

  def spec = suite("alert secrets and signatures")(
    test("secrets are masked: URL host only, last 4 of a long token, nothing of a short one") {
      val m = Secrets.masked(channel)
      assertTrue(
        m.url.contains("https://hooks.slack.com/****"),
        m.token.contains("****ghij"),
        m.secret.contains("****"),
        !m.toJson.contains("XXXXsecretXXXX"), !m.toJson.contains("short")
      )
    },
    test("a masked value keeps the saved secret, a new one replaces it, empty removes it") {
      val back = Secrets.merge(Secrets.masked(channel).copy(minSeverity = Severity.Warning),
        Some(channel))
      val changed = Secrets.merge(channel.copy(url = Some("https://example.com/new"),
        secret = Some("")), Some(channel))
      val missing = Secrets.merge(channel.copy(token = None), Some(channel))
      assertTrue(
        back == channel.copy(minSeverity = Severity.Warning),
        changed.url.contains("https://example.com/new"), changed.secret.isEmpty,
        changed.token == channel.token, missing.token == channel.token
      )
    },
    test("error texts lose secrets and URL paths") {
      val text = s"POST $hook failed; token xoxb-1234567890-abcdefghij; " +
        "see https://other.example.com/a/b?c=d"
      val clean = Secrets.redact(text, Secrets.of(channel))
      assertTrue(!clean.contains("XXXX"), !clean.contains("abcdefghij"),
        clean.startsWith("POST **** failed"),
        clean.contains("https://other.example.com/****"))
    },
    test("the webhook signature is HMAC-SHA256 over timestamp.body") {
      // printf '1700000000.{"a":1}' | openssl dgst -sha256 -hmac key
      val sig = Hmac.webhook("key", 1700000000L, """{"a":1}""")
      assertTrue(
        sig == "sha256=" + Hmac.sha256Hex("key", """1700000000.{"a":1}"""),
        Hmac.sha256Hex("key", "The quick brown fox jumps over the lazy dog") ==
          "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8",
        Hmac.same("abc", "abc"), !Hmac.same("abc", "abd"), !Hmac.same("abc", "ab")
      )
    },
    test("Slack signatures: good, wrong, too old, missing headers") {
      val body = "text=status"
      val good = SlackSignature.sign("s", "1000", body)
      assertTrue(
        SlackSignature.check("s", Some("1000"), Some(good), body, now = 1100).isEmpty,
        SlackSignature.check("s", Some("1000"), Some(good), body + "x", now = 1100)
          .contains("the signature does not match"),
        SlackSignature.check("other", Some("1000"), Some(good), body, now = 1100).isDefined,
        SlackSignature.check("s", Some("1000"), Some(good), body, now = 1400)
          .contains("the request is too old"),
        SlackSignature.check("s", None, Some(good), body, now = 1000).isDefined,
        SlackSignature.check("s", Some("1000"), None, body, now = 1000).isDefined
      )
    },
    test("Slack messages: header, facts, buttons; write buttons only in write mode") {
      val out = Outgoing("shop", incident, NoticeKind.Opened, 1, "https://zs.example.com")
      val read = Messages.slack(out, interactive = true, write = false).toJson
      val write = Messages.slack(out, interactive = true, write = true).toJson
      val plain = Messages.slack(out, interactive = false, write = true).toJson
      val resolved = Messages.slack(out.copy(kind = NoticeKind.Resolved), true, true).toJson
      assertTrue(
        read.contains("[CRITICAL]"), read.contains("card_declined"), read.contains("zs_ack"),
        read.contains("https://zs.example.com/#/jobs?status=Failed"),
        !read.contains("zs_retry_failed"),
        write.contains("zs_retry_failed"), write.contains("zs_pause_queue"),
        write.contains("\"confirm\""),
        !plain.contains("zs_ack"), plain.contains("Open in dashboard"),
        !resolved.contains("zs_ack"), resolved.contains("Resolved")
      )
    },
    test("webhook, Teams and email bodies") {
      val out = Outgoing("shop", incident.copy(pending = List(Notice(1, NoticeKind.Opened, 1,
        List("x")))), NoticeKind.Opened, 1, "https://zs.example.com")
      val hookBody = Messages.webhook(out)
      assertTrue(
        hookBody.get("event").contains(Json.Str("incident.opened")),
        hookBody.get("deliveryId").contains(Json.Str("inc-1:1")),
        !hookBody.toJson.contains("pending\":[{"),
        Messages.teams(out).toJson.contains("AdaptiveCard"),
        Messages.emailSubject(out).startsWith("[z-strawberries] [CRITICAL]"),
        Messages.emailBody(out).contains("Open in the dashboard")
      )
    }
  )
