// Alerts and notifications (docs/alerts.md): rules that watch a project, the channels that
// carry the messages (Slack, a webhook, email, Microsoft Teams), and the incidents the
// rules open and resolve. One incident sends one message, and one when it is resolved.
package zstrawberries.model

import zio.json.*
import zio.schema.*
import zio.schema.annotation.simpleEnum

/** What a rule watches. */
@simpleEnum
enum AlertKind derives JsonCodec, Schema:
  case JobFailed         // a job attempt failed (or, with lastAttemptOnly, a job gave up)
  case FailureRate       // failed share of the jobs that ended in the last windowMinutes
  case QueueBacklog      // the oldest waiting job waits longer than `seconds`, or saturated
  case JobStuck          // a job runs longer than `seconds` (or says nothing for idleSeconds)
  case QueuePaused       // a queue has been paused longer than `seconds`
  case NodeNotReady      // cluster: a node is unreachable or not ready longer than `seconds`
  case ProjectLeaderless // cluster: a project has had no leader longer than `seconds`
  case CircuitOpen       // a host's circuit breaker is open (or half-open) over `seconds`
  case SchemaDrift       // a handler's payloads break its learned schema (docs/schemas.md)
  case NewError          // an error group is seen for the first time, or regressed (docs/errors.md)
  case ErrorSpike        // an error group failed minFailures times in windowMinutes

@simpleEnum
enum Severity derives JsonCodec, Schema:
  case Info, Warning, Critical

/** No message is sent from `from` to `to` (HH:mm, wall clock in `timeZone`); a window may
  * span midnight. An incident still open when the window ends is announced then. */
final case class QuietHours(from: String, to: String, timeZone: String = "UTC")
    derives JsonCodec, Schema

/** One alert rule of a project. Which fields matter depends on `kind` (docs/alerts.md). */
final case class AlertRule(
    id: String = "",                 // given by the server when empty
    name: String,
    kind: AlertKind,
    enabled: Boolean = true,
    severity: Severity = Severity.Warning,
    queues: List[String] = Nil,      // only these queues (empty: all)
    handlers: List[String] = Nil,    // only these handlers (empty: all)
    hosts: List[String] = Nil,       // CircuitOpen: only these hosts (empty: all)
    errorCodes: List[String] = Nil,  // JobFailed: only these error codes (empty: all)
    lastAttemptOnly: Boolean = false, // JobFailed: only when a job gave up (status Failed)
    percent: Double = 20,            // FailureRate: fire at this failed share or more
    windowMinutes: Int = 15,         // FailureRate: jobs that ended in this window; ErrorSpike
    minJobs: Int = 10,               // FailureRate, SchemaDrift: at least this many jobs
    lastJobs: Int = 200,             // SchemaDrift: the share is of this many newest jobs
    seconds: Option[Long] = None,    // the time limit of the duration rules
    saturated: Boolean = false,      // QueueBacklog: also fire on a saturation hint
    idleSeconds: Option[Long] = None, // JobStuck: also fire when its newest line is this old
    groupBy: List[String] = Nil,     // labels that make one incident (empty: the kind's own)
    cooldownMinutes: Int = 30,       // at most one message per group in this time
    resolveAfterMinutes: Int = 5,    // resolved after the condition is gone this long
    remindEveryMinutes: Option[Int] = None, // repeat the message while open (default: never)
    channels: List[String] = Nil,    // channel names (empty: every enabled channel)
    quietHours: Option[QuietHours] = None,
    minFailures: Int = 10            // ErrorSpike: failures of one error group in windowMinutes
) derives JsonCodec, Schema

@simpleEnum
enum ChannelKind derives JsonCodec, Schema:
  case Slack, Webhook, Email, Teams

/** Where messages go. `url`, `token` and `secret` are secrets: answers show them masked
  * (with "****"), and a masked or missing value in a change keeps the stored one. */
final case class AlertChannel(
    name: String,
    kind: ChannelKind,
    enabled: Boolean = true,
    url: Option[String] = None,     // Slack incoming webhook, webhook URL, Teams webhook
    token: Option[String] = None,   // Slack bot token (xoxb-...), used with `channel`
    channel: Option[String] = None, // Slack channel id or name, for the bot token
    secret: Option[String] = None,  // webhook: HMAC-SHA256 key for X-ZS-Signature
    to: List[String] = Nil,         // email: recipients
    minSeverity: Severity = Severity.Info
) derives JsonCodec, Schema

@simpleEnum
enum NoticeKind derives JsonCodec, Schema:
  case Opened, Reminder, Resolved

/** A message about an incident that is stored but not delivered to every channel yet. */
final case class Notice(seq: Int, kind: NoticeKind, at: Long, channels: List[String])
    derives JsonCodec, Schema

/** How sending one message to one channel went. */
final case class Delivery(
    seq: Int,
    kind: NoticeKind,
    channel: String,
    ok: Boolean,
    at: Long,
    attempts: Int,
    message: String = ""
) derives JsonCodec, Schema

/** One problem a rule found, from the first sign until it is gone. */
final case class Incident(
    id: String,
    ruleId: String,
    ruleName: String,
    kind: AlertKind,
    severity: Severity,
    group: String,                   // what makes it one incident, like queue=emails
    title: String,
    detail: String,
    labels: Map[String, String] = Map.empty, // project, queue, handler, errorCode, job, node, field
    openedAt: Long,
    lastSeenAt: Long,
    count: Int = 1,                  // JobFailed: failures counted
    jobs: List[String] = Nil,        // a few job ids, newest first
    resolvedAt: Option[Long] = None,
    ackedAt: Option[Long] = None,
    ackedBy: Option[String] = None,
    announcedAt: Option[Long] = None, // when the first message was stored for sending
    lastNotifiedAt: Option[Long] = None,
    resolvedNotified: Boolean = false, // the Resolved message was stored for sending
    nextSeq: Int = 1,
    pending: List[Notice] = Nil,
    deliveries: List[Delivery] = Nil // the newest results, newest first
) derives JsonCodec, Schema:
  def open: Boolean = resolvedAt.isEmpty

/** GET /alerts: everything the settings page shows. Channel secrets are masked. */
final case class AlertOverview(
    rules: List[AlertRule],
    channels: List[AlertChannel],
    incidents: List[Incident],
    emailReady: Boolean,      // SMTP is set up on the server (ZSTRAWBERRIES_SMTP_HOST)
    slackInteractive: Boolean, // the Slack app is set up: alert messages get buttons
    cluster: Boolean
) derives JsonCodec, Schema

/** What sending a test message answered. */
final case class AlertTestResult(ok: Boolean, message: String) derives JsonCodec, Schema

/** Who acknowledged an incident (shown in its messages). */
final case class AckRequest(by: Option[String] = None) derives JsonCodec, Schema
