// Server settings of alerting, from environment variables. Rules and channels are per
// project and live in the project's log; only what is the server's (SMTP, the public
// address for links, how often rules run) is here.
package zstrawberries.alerts

import zio.*

/** SMTP for the email channel. `tls`: "starttls" (default), "ssl" or "off". */
final case class SmtpConfig(
    host: String,
    port: Int,
    user: Option[String],
    password: Option[String], // never logged
    from: String,
    tls: String
)

final case class AlertConfig(
    on: Boolean,
    every: Duration,             // how often each project's rules run
    publicUrl: String,           // where people open the dashboard, for links in messages
    smtp: Option[SmtpConfig],
    slackApi: String,            // Slack's Web API (a fake one in tests)
    slackInteractive: Boolean,   // the Slack app is set up: messages get buttons
    writeButtons: Boolean,       // and write actions are on: Retry and Pause buttons too
    retries: Int = 5,            // tries per message and channel
    retryBase: Duration = 1.second, // wait before the 2nd try, doubled each time
    sendTimeout: Duration = 10.seconds
)

object AlertConfig:
  def from(env: String => Option[String], baseUrl: String): AlertConfig =
    def get(name: String) = env(name).map(_.trim).filter(_.nonEmpty)
    def flag(name: String, default: Boolean) = get(name).map(_.toLowerCase) match
      case Some("on" | "true" | "yes" | "1")  => true
      case Some("off" | "false" | "no" | "0") => false
      case _                                  => default
    val smtp = get("ZSTRAWBERRIES_SMTP_HOST").map { host =>
      val tls = get("ZSTRAWBERRIES_SMTP_TLS").map(_.toLowerCase)
        .filter(Set("starttls", "ssl", "off"))
        .getOrElse("starttls")
      val port = get("ZSTRAWBERRIES_SMTP_PORT").flatMap(_.toIntOption)
        .getOrElse(if tls == "ssl" then 465 else if tls == "off" then 25 else 587)
      SmtpConfig(host, port, get("ZSTRAWBERRIES_SMTP_USER"), get("ZSTRAWBERRIES_SMTP_PASSWORD"),
        get("ZSTRAWBERRIES_SMTP_FROM").getOrElse(s"z-strawberries@$host"), tls)
    }
    val interactive = get("ZSTRAWBERRIES_SLACK_SIGNING_SECRET").isDefined
    AlertConfig(
      on = flag("ZSTRAWBERRIES_ALERTS", true),
      every = Duration.fromSeconds(
        get("ZSTRAWBERRIES_ALERTS_EVERY_SECONDS").flatMap(_.toLongOption).getOrElse(10L)
          .max(1L).min(300L)),
      publicUrl = get("ZSTRAWBERRIES_PUBLIC_URL").getOrElse(baseUrl).stripSuffix("/"),
      smtp = smtp,
      slackApi = get("ZSTRAWBERRIES_SLACK_API_URL").getOrElse("https://slack.com/api")
        .stripSuffix("/"),
      slackInteractive = interactive,
      writeButtons = interactive && flag("ZSTRAWBERRIES_AI_WRITE", false)
    )

  def fromEnv(baseUrl: String): AlertConfig = from(sys.env.get, baseUrl)
