// Checks alert rules and channels before they are stored, with messages that say what to
// fix. A rule names existing queues and channels; a channel has what its kind needs.
package zstrawberries.alerts

import java.time.{LocalTime, ZoneId}
import scala.util.Try
import zstrawberries.model.*

object Validate:
  private val channelName = "[a-z0-9][a-z0-9_-]{0,39}".r
  private val email = "[^\\s<>@,;:\"]+@[^\\s<>@,;:\"]+".r

  def rule(r: AlertRule, queues: Set[String], channels: Set[String]): Either[String, AlertRule] =
    val name = r.name.trim
    def check(ok: Boolean, problem: => String): Either[String, Unit] =
      if ok then Right(()) else Left(problem)
    val unknownQueues = r.queues.filterNot(queues)
    val unknownChannels = r.channels.filterNot(channels)
    val badLabels = r.groupBy.filterNot(Rules.labelNames.contains)
    for
      _ <- check(name.nonEmpty && name.length <= 100,
             "a rule needs a name (at most 100 characters)")
      _ <- check(unknownQueues.isEmpty, s"no queue named ${unknownQueues.mkString(", ")}")
      _ <- check(unknownChannels.isEmpty,
             s"no channel named ${unknownChannels.mkString(", ")}; add the channel first")
      _ <- check(badLabels.isEmpty,
             s"groupBy takes ${Rules.labelNames.mkString(", ")}, not ${badLabels.mkString(", ")}")
      _ <- check(r.percent > 0 && r.percent <= 100, "percent must be above 0 and at most 100")
      _ <- check(r.windowMinutes >= 1 && r.windowMinutes <= 1440, "windowMinutes must be 1 to 1440")
      _ <- check(r.minJobs >= 1, "minJobs must be at least 1")
      _ <- check(r.minFailures >= 1 && r.minFailures <= zstrawberries.engine.ErrorBook.keepRecent,
             s"minFailures must be 1 to ${zstrawberries.engine.ErrorBook.keepRecent}")
      _ <- check(r.lastJobs >= 1 && r.lastJobs <= zstrawberries.schemas.Learner.driftKeep,
             s"lastJobs must be 1 to ${zstrawberries.schemas.Learner.driftKeep}")
      _ <- check(r.seconds.forall(_ >= 1), "seconds must be at least 1")
      _ <- check(r.idleSeconds.forall(_ >= 1), "idleSeconds must be at least 1")
      _ <- check(r.cooldownMinutes >= 0 && r.cooldownMinutes <= 10080,
             "cooldownMinutes must be 0 to 10080 (a week)")
      _ <- check(r.resolveAfterMinutes >= 0 && r.resolveAfterMinutes <= 1440,
             "resolveAfterMinutes must be 0 to 1440")
      _ <- check(r.remindEveryMinutes.forall(m => m >= 5 && m <= 10080),
             "remindEveryMinutes must be 5 to 10080")
      _ <- check(r.kind != AlertKind.QueueBacklog || r.seconds.isDefined || r.saturated,
             "a QueueBacklog rule needs seconds (the longest wait) or saturated: true")
      _ <- check(r.hosts.forall(h => zstrawberries.engine.HostNames.normal(h).isDefined),
             s"hosts are host names like api.stripe.com, not ${r.hosts.mkString(", ")}")
      _ <- r.quietHours.fold(Right(()))(quiet)
    yield r.copy(name = name, queues = r.queues.distinct, handlers = r.handlers.map(_.trim)
      .filter(_.nonEmpty).distinct,
      errorCodes = r.errorCodes.map(_.trim).filter(_.nonEmpty).distinct,
      channels = r.channels.distinct, groupBy = r.groupBy.distinct,
      hosts = r.hosts.flatMap(zstrawberries.engine.HostNames.normal).distinct)

  def quiet(q: QuietHours): Either[String, Unit] =
    val times = List(q.from, q.to).forall(t => t.matches("\\d\\d:\\d\\d") &&
      Try(LocalTime.parse(t)).isSuccess)
    if !times then Left("quiet hours are HH:mm, like 22:00 and 07:00")
    else if Try(ZoneId.of(q.timeZone)).isFailure then Left(s"unknown time zone '${q.timeZone}'")
    else Right(())

  /** A channel after its secrets were merged with the stored ones. */
  def channel(c: AlertChannel): Either[String, AlertChannel] =
    def url(u: Option[String], what: String): Either[String, Unit] =
      u match
        case None => Left(s"a ${c.kind} channel needs $what")
        case Some(v) if !v.startsWith("https://") && !v.startsWith("http://") =>
          Left(s"$what must start with https://")
        case Some(_) => Right(())
    val name = c.name.trim
    val checked = c.kind match
      case ChannelKind.Slack =>
        if c.url.isDefined then url(c.url, "an incoming webhook URL")
        else if c.token.isDefined && c.channel.exists(_.trim.nonEmpty) then Right(())
        else Left("a Slack channel needs an incoming webhook URL, or a bot token and a channel")
      case ChannelKind.Webhook => url(c.url, "a URL")
      case ChannelKind.Teams   => url(c.url, "a webhook URL")
      case ChannelKind.Email =>
        val bad = c.to.map(_.trim).filterNot(email.matches)
        if c.to.isEmpty then Left("an email channel needs at least one address in `to`")
        else if bad.nonEmpty then Left(s"not an email address: ${bad.mkString(", ")}")
        else Right(())
    if !channelName.matches(name) then
      Left(s"channel name '$name': use 1 to 40 lowercase letters, digits, '_' and '-'")
    else checked.map(_ =>
      c.copy(name = name, to = c.to.map(_.trim), channel = c.channel.map(_.trim)))
