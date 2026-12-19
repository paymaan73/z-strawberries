// Changes made from Slack in the audit log (docs/security.md). The Slack routes are outside
// the access check (Slack signs its requests instead of sending an API key), so the Slack
// app records its own changes: a confirmed tool, an alert button, an acknowledgement, and
// every refused one, with the Slack user as actor ("slack:U123").
package zstrawberries.slack

import java.util.concurrent.TimeUnit.MILLISECONDS
import zio.*
import zstrawberries.model.AuditRecord
import zstrawberries.security.Security

trait SlackAudit:
  /** `result`: ok, denied or error. */
  def record(user: String, action: String, target: String, project: String, result: String,
      detail: String): UIO[Unit]

object SlackAudit:
  val none: SlackAudit = (_, _, _, _, _, _) => ZIO.unit

  /** Records into the server's audit log. */
  def to(sec: Security): SlackAudit = (user, action, target, project, result, detail) =>
    Clock.currentTime(MILLISECONDS).flatMap(now =>
      sec.audit.record(AuditRecord(
        seq = 0, at = now,
        actor = s"slack:${user.take(64)}",
        actorKind = "slack",
        role = "",
        action = s"slack.$action",
        method = "POST",
        path = "/slack/interactions",
        target = target.take(200),
        project = project,
        result = result,
        status = result match
          case "ok"     => 200
          case "denied" => 403
          case _        => 500,
        ip = "",
        requestId = java.util.UUID.randomUUID.toString,
        node = sec.config.node,
        detail = detail.take(300))))
