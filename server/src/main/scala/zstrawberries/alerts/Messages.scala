// What an incident message looks like on each channel: Slack blocks (with buttons when the
// Slack app is set up), a signed JSON document for webhooks, an Adaptive Card for Microsoft
// Teams, and plain text for email. Pure; Senders sends them.
package zstrawberries.alerts

import java.time.Instant
import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.*

/** One message to send: the incident as stored with the notice, and where links go. */
final case class Outgoing(project: String, incident: Incident, kind: NoticeKind, seq: Int,
    publicUrl: String):
  def deliveryId: String = s"${incident.id}:$seq"

  def headline: String = kind match
    case NoticeKind.Resolved => s"Resolved: ${incident.title}"
    case NoticeKind.Reminder => s"Still open: ${incident.title}"
    case NoticeKind.Opened   => incident.title

  def severityTag: String = incident.severity.toString.toUpperCase

  /** The dashboard page that shows the problem. */
  def link: String =
    val l = incident.labels
    val p = if project == "default" then "" else s"project=${enc(project)}"
    def page(path: String, query: List[String]) =
      val all = query ++ Option.when(p.nonEmpty)(p)
      s"$publicUrl/#/$path" + (if all.isEmpty then "" else all.mkString("?", "&", ""))
    incident.kind match
      case AlertKind.JobFailed | AlertKind.FailureRate =>
        page("jobs", List("status=Failed") ++ l.get("queue").map(q => s"queue=${enc(q)}"))
      case AlertKind.JobStuck =>
        l.get("job").fold(page("busy", Nil))(id => page(s"jobs/$id", Nil))
      case AlertKind.NodeNotReady | AlertKind.ProjectLeaderless => page("cluster", Nil)
      case AlertKind.QueueBacklog | AlertKind.QueuePaused => page("", Nil)
      case AlertKind.CircuitOpen => page("circuits", Nil)
      case AlertKind.SchemaDrift =>
        l.get("handler").fold(page("schemas", Nil))(h => page(s"schemas/${enc(h)}", Nil))
      case AlertKind.NewError | AlertKind.ErrorSpike =>
        l.get("error").fold(page("errors", Nil))(id => page(s"errors/${enc(id)}", Nil))

  def facts: List[(String, String)] =
    val l = incident.labels
    List("Project" -> project) ++
      List("queue" -> "Queue", "handler" -> "Handler", "errorCode" -> "Error code",
        "node" -> "Node", "host" -> "Host", "field" -> "Field", "error" -> "Error group")
        .flatMap((k, name) => l.get(k).filter(_.nonEmpty).map(name -> _)) ++
      Option.when(incident.count > 1)("Count" -> incident.count.toString) ++
      List("Rule" -> incident.ruleName, "Opened" -> Messages.stamp(incident.openedAt)) ++
      incident.resolvedAt.map(r => "Resolved" ->
        s"${Messages.stamp(r)}, after ${Rules.duration((r - incident.openedAt) / 1000)}") ++
      incident.ackedBy.map("Acknowledged by" -> _)

  private def enc(s: String) = java.net.URLEncoder.encode(s, "UTF-8").replace("+", "%20")

object Messages:
  def stamp(at: Long): String =
    Instant.ofEpochMilli(at).toString.take(16).replace('T', ' ') + " UTC"

  // ---- Slack ----

  /** The Slack message. `interactive`: the Slack app is set up, so buttons work;
    * `write`: Retry and Pause buttons too (ZSTRAWBERRIES_AI_WRITE=on). */
  def slack(m: Outgoing, interactive: Boolean, write: Boolean): Json.Obj =
    val i = m.incident
    val header = s"[${m.severityTag}] ${m.headline}".take(150)
    val facts = m.facts.map((k, v) => s"*$k:* ${escape(v)}").mkString("  |  ")
    val detail = if m.kind == NoticeKind.Resolved then "The problem is gone." else i.detail
    val ref = Json.Obj("p" -> Json.Str(m.project), "i" -> Json.Str(i.id)).toJson
    def button(text: String, id: String, value: String, style: Option[String] = None,
        confirm: Option[String] = None) =
      Json.Obj((List("type" -> Json.Str("button"), "action_id" -> Json.Str(id),
        "text" -> plain(text), "value" -> Json.Str(value)) ++
        style.map("style" -> Json.Str(_)) ++ confirm.map(c => "confirm" -> Json.Obj(
          "title" -> plain("Are you sure?"), "text" -> plain(c), "confirm" -> plain("Yes"),
          "deny" -> plain("Cancel")))).toSeq*)
    val open = Json.Obj("type" -> Json.Str("button"), "action_id" -> Json.Str("zs_open"),
      "text" -> plain("Open in dashboard"), "url" -> Json.Str(m.link))
    val queue = i.labels.get("queue")
    val failures = i.kind == AlertKind.JobFailed || i.kind == AlertKind.FailureRate
    val buttons =
      if m.kind == NoticeKind.Resolved then Nil
      else if !interactive then List(open)
      else List(open) ++
        Option.when(i.ackedAt.isEmpty)(button("Acknowledge", "zs_ack", ref, Some("primary"))) ++
        Option.when(write && failures && queue.isDefined)(
          button("Retry failed", "zs_retry_failed", ref,
          confirm = Some("Run the failed jobs of this incident again?"))) ++
        Option.when(write && queue.isDefined)(button("Pause queue", "zs_pause_queue", ref,
          Some("danger"), Some(s"Pause queue ${queue.getOrElse("")}: none of its jobs starts?")))
    val blocks = List(
      Json.Obj("type" -> Json.Str("header"), "text" -> plain(header)),
      Json.Obj("type" -> Json.Str("section"), "text" -> mrkdwn(escape(detail).take(2900))),
      Json.Obj("type" -> Json.Str("context"), "elements" -> Json.Arr(mrkdwn(facts.take(2900))))
    ) ++ Option.when(buttons.nonEmpty)(Json.Obj("type" -> Json.Str("actions"),
      "block_id" -> Json.Str(s"zs_alert_${i.id}"), "elements" -> Json.Arr(buttons*)))
    Json.Obj("text" -> Json.Str(s"[${m.severityTag}] ${m.headline} (${m.project})"),
      "blocks" -> Json.Arr(blocks*))

  def plain(text: String): Json.Obj =
    Json.Obj("type" -> Json.Str("plain_text"), "text" -> Json.Str(text),
      "emoji" -> Json.Bool(false))

  def mrkdwn(text: String): Json.Obj =
    Json.Obj("type" -> Json.Str("mrkdwn"), "text" -> Json.Str(text))

  /** Slack's three special characters. */
  def escape(text: String): String =
    text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

  // ---- webhook ----

  /** The webhook body. `deliveryId` stays the same when a message is sent again (after a
    * failover, for example), so a receiver can drop repeats. */
  def webhook(m: Outgoing): Json.Obj =
    val i = m.incident.copy(pending = Nil, deliveries = Nil)
    Json.Obj(
      "event" -> Json.Str(s"incident.${m.kind.toString.toLowerCase}"),
      "deliveryId" -> Json.Str(m.deliveryId),
      "project" -> Json.Str(m.project),
      "title" -> Json.Str(m.headline),
      "severity" -> Json.Str(i.severity.toString),
      "url" -> Json.Str(m.link),
      "incident" -> i.toJsonAST.getOrElse(Json.Null)
    )

  // ---- Microsoft Teams ----

  /** An Adaptive Card, as a Teams Workflows ("When a Teams webhook request is received")
    * or incoming webhook expects it. */
  def teams(m: Outgoing): Json.Obj =
    val color = m.kind match
      case NoticeKind.Resolved => "Good"
      case _ => if m.incident.severity == Severity.Critical then "Attention" else "Warning"
    val detail = if m.kind == NoticeKind.Resolved then "The problem is gone." else m.incident.detail
    val card = Json.Obj(
      "type" -> Json.Str("AdaptiveCard"),
      "$schema" -> Json.Str("http://adaptivecards.io/schemas/adaptive-card.json"),
      "version" -> Json.Str("1.4"),
      "body" -> Json.Arr(
        Json.Obj("type" -> Json.Str("TextBlock"), "size" -> Json.Str("Medium"),
          "weight" -> Json.Str("Bolder"), "color" -> Json.Str(color), "wrap" -> Json.Bool(true),
          "text" -> Json.Str(s"[${m.severityTag}] ${m.headline}")),
        Json.Obj("type" -> Json.Str("TextBlock"), "wrap" -> Json.Bool(true),
          "text" -> Json.Str(detail)),
        Json.Obj("type" -> Json.Str("FactSet"), "facts" -> Json.Arr(m.facts.map((k, v) =>
          Json.Obj("title" -> Json.Str(k), "value" -> Json.Str(v)))*))
      ),
      "actions" -> Json.Arr(Json.Obj("type" -> Json.Str("Action.OpenUrl"),
        "title" -> Json.Str("Open in dashboard"), "url" -> Json.Str(m.link)))
    )
    Json.Obj("type" -> Json.Str("message"), "attachments" -> Json.Arr(Json.Obj(
      "contentType" -> Json.Str("application/vnd.microsoft.card.adaptive"),
      "content" -> card)))

  // ---- email ----

  def emailSubject(m: Outgoing): String =
    s"[z-strawberries] [${m.severityTag}] ${m.headline}".replaceAll("[\r\n]+", " ").take(200)

  def emailBody(m: Outgoing): String =
    val detail = if m.kind == NoticeKind.Resolved then "The problem is gone." else m.incident.detail
    (List(m.headline, "", detail, "") ++ m.facts.map((k, v) => s"$k: $v") ++
      List("", s"Open in the dashboard: ${m.link}", "",
        s"Sent by z-strawberries (incident ${m.incident.id}, message ${m.seq}).")).mkString("\n")

  /** A test message: an incident that is not real, so every channel shows its layout. */
  def test(project: String, channel: String, publicUrl: String, now: Long): Outgoing =
    Outgoing(project, Incident("test-" + now, "test", "Test", AlertKind.JobFailed, Severity.Info,
      "test", s"Test message for channel $channel",
      "This is a test from z-strawberries. If you can read it, the channel works.",
      Map("project" -> project), now, now), NoticeKind.Opened, 0, publicUrl)
