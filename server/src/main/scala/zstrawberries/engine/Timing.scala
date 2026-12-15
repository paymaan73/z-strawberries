// When does a scheduled job run? delay / runAt / runAtLocal in a time zone / every N
// seconds / cron in a time zone. Cron and wall-clock times follow the zone's daylight
// saving changes: "0 9 * * *" in Europe/Berlin is 09:00 Berlin time in summer and winter.
package zstrawberries.engine

import java.time.{Instant, LocalDateTime, ZoneId, ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import scala.util.Try
import com.cronutils.model.CronType
import com.cronutils.model.definition.CronDefinitionBuilder
import com.cronutils.model.time.ExecutionTime
import com.cronutils.parser.CronParser
import zstrawberries.model.*

object Timing:
  private val parser = CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX))

  /** A job's timing: its next run, and how it repeats (if it does). */
  final case class Plan(runAt: Long, everySeconds: Option[Long], cron: Option[String], timeZone: Option[String])

  /** Checks a unix cron expression like "0 9 * * 1" (9:00 on Mondays). Left = the problem. */
  def checkCron(expression: String): Either[String, Unit] =
    Try(parser.parse(expression).validate()).toEither.left.map(_.getMessage).map(_ => ())

  /** The zone with this IANA name, or UTC when none is given. */
  def zone(name: Option[String]): Either[String, ZoneId] =
    name.map(_.trim).filter(_.nonEmpty) match
      case None    => Right(ZoneOffset.UTC)
      case Some(n) => Try(ZoneId.of(n)).toEither.left.map(_ => s"unknown time zone '$n' (use a name like Europe/Berlin)")

  /** Builds the timing from the request's fields; at most one may be set. Right(None) = run now. */
  def plan(delaySeconds: Option[Long], runAt: Option[Long], runAtLocal: Option[String],
      everySeconds: Option[Long], cron: Option[String], timeZone: Option[String], now: Long)
      : Either[String, Option[Plan]] =
    val count = List(delaySeconds, runAt, runAtLocal, everySeconds, cron).count(_.isDefined)
    val tz    = timeZone.map(_.trim).filter(_.nonEmpty)
    for
      z   <- zone(tz)
      _   <- Either.cond(count <= 1, (),
               "give only one of delaySeconds, runAt, runAtLocal, everySeconds and cron")
      _   <- Either.cond(delaySeconds.forall(_ >= 0), (), "delaySeconds can not be negative")
      _   <- Either.cond(everySeconds.forall(_ > 0), (), "everySeconds must be above 0")
      _   <- cron.fold[Either[String, Unit]](Right(()))(c => checkCron(c).left.map(e => s"bad cron: $e"))
      loc <- runAtLocal.fold[Either[String, Option[Long]]](Right(None))(text => wallClock(text, z).map(Some(_)))
      // A time in the past is most likely a typo (a wrong year): a job meant for later would
      // run at once. A minute of grace covers clocks and slow clients.
      at   = runAt.orElse(loc)
      _   <- at.filter(_ < now - pastGraceMillis).fold[Either[String, Unit]](Right(()))(t =>
               Left(s"the time ${shown.format(Instant.ofEpochMilli(t).atZone(z))} ${tz.getOrElse("UTC")} is in " +
                 "the past; to run the job now, use delaySeconds 0 (run-now)"))
    yield
      if count == 0 then None
      else
        val first = at
          .orElse(delaySeconds.map(s => now + s * 1000))
          .orElse(everySeconds.map(s => now + s * 1000))
          .getOrElse(nextCron(cron.get, now, z))
        Some(Plan(first, everySeconds, cron, tz))

  /** How far in the past a run time may be before it is refused. */
  val pastGraceMillis: Long = 60000

  /** "2026-12-31T09:30" (or with a space) in the zone, as epoch millis. */
  private def wallClock(text: String, z: ZoneId): Either[String, Long] =
    Try(LocalDateTime.parse(text.trim.replace(' ', 'T'))).toEither
      .left.map(_ => s"runAtLocal '$text' should look like 2026-12-31T09:30")
      .map(_.atZone(z).toInstant.toEpochMilli)

  /** The first run time of a new job, or None if it should run now. */
  def firstRun(req: EnqueueRequest, now: Long): Either[String, Option[Plan]] =
    plan(req.delaySeconds, req.runAt, req.runAtLocal, req.everySeconds, req.cron, req.timeZone, now)

  /** The next run of a recurring job after it ran at `last`. */
  def nextRun(job: Job, last: Long, now: Long): Long =
    job.everySeconds match
      case Some(seconds) => (last + seconds * 1000).max(now) // no catch-up storm after downtime
      case None =>
        nextCron(job.cron.getOrElse("* * * * *"), now, zone(job.timeZone).getOrElse(ZoneOffset.UTC))

  private def nextCron(expression: String, now: Long, z: ZoneId): Long =
    val from = ZonedDateTime.ofInstant(Instant.ofEpochMilli(now), z)
    val next = ExecutionTime.forCron(parser.parse(expression)).nextExecution(from)
    next.map(_.toInstant.toEpochMilli).orElse(now + 60000)

  private val shown = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")

  /** "once at 2026-12-31 09:30 Asia/Tehran", "every 300 s", "cron 0 9 * * 1 in Asia/Tehran". */
  def describe(job: Job): String =
    val z    = zone(job.timeZone).getOrElse(ZoneOffset.UTC)
    val name = job.timeZone.getOrElse("UTC")
    val at   = job.runAt.map(t => s"${shown.format(Instant.ofEpochMilli(t).atZone(z))} $name").getOrElse("-")
    (job.everySeconds, job.cron) match
      case (Some(s), _) => s"every $s s, next at $at"
      case (_, Some(c)) => s"cron $c in $name, next at $at"
      case _            => s"once at $at"
