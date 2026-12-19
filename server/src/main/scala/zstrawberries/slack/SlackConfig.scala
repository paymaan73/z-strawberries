// Settings of the Slack app (docs/slack.md), from environment variables. Without a signing
// secret the Slack routes answer 404: nothing from outside is accepted unverified.
package zstrawberries.slack

final case class SlackConfig(
    signingSecret: Option[String],    // ZSTRAWBERRIES_SLACK_SIGNING_SECRET: never logged
    botToken: Option[String],         // ZSTRAWBERRIES_SLACK_BOT_TOKEN: answers to mentions, DMs
    project: String,                  // the project questions are about by default
    channels: Map[String, String],    // Slack channel id -> project
    writeUsers: Set[String],          // Slack user ids that may confirm changes (empty: all,
                                      // or nobody when `restricted`)
    api: String,                      // Slack's Web API (a fake one in tests)
    publicUrl: String,                // the dashboard, for links
    maxSkewSeconds: Long = 300,       // requests older than this are refused (replays)
    // Access control is on (API keys or SSO): an empty writeUsers then lets nobody change
    // anything from Slack, instead of everybody (docs/security.md).
    restricted: Boolean = false
):
  def on: Boolean = signingSecret.isDefined

  def projectFor(channel: Option[String]): String =
    channel.flatMap(channels.get).getOrElse(project)

  def mayWrite(user: String): Boolean =
    if writeUsers.isEmpty then !restricted else writeUsers.contains(user)

object SlackConfig:
  def from(env: String => Option[String], baseUrl: String): SlackConfig =
    def get(name: String) = env(name).map(_.trim).filter(_.nonEmpty)
    def list(name: String) = get(name).toList.flatMap(_.split(',').map(_.trim)).filter(_.nonEmpty)
    SlackConfig(
      signingSecret = get("ZSTRAWBERRIES_SLACK_SIGNING_SECRET"),
      botToken = get("ZSTRAWBERRIES_SLACK_BOT_TOKEN"),
      project = get("ZSTRAWBERRIES_SLACK_PROJECT").getOrElse("default"),
      channels = list("ZSTRAWBERRIES_SLACK_CHANNELS").flatMap(_.split('=') match
        case Array(c, p) if c.trim.nonEmpty && p.trim.nonEmpty => Some(c.trim -> p.trim)
        case _                                                 => None).toMap,
      writeUsers = list("ZSTRAWBERRIES_SLACK_WRITE_USERS").toSet,
      api = get("ZSTRAWBERRIES_SLACK_API_URL").getOrElse("https://slack.com/api").stripSuffix("/"),
      publicUrl = get("ZSTRAWBERRIES_PUBLIC_URL").getOrElse(baseUrl).stripSuffix("/")
    )

  def fromEnv(baseUrl: String): SlackConfig = from(sys.env.get, baseUrl)
