// When does a scheduled job run? delay / runAt / every N seconds / cron.
package zstrawberries.engine

import java.time.{Instant, ZoneOffset, ZonedDateTime}
import scala.util.Try
import com.cronutils.model.CronType
import com.cronutils.model.definition.CronDefinitionBuilder
import com.cronutils.model.time.ExecutionTime
import com.cronutils.parser.CronParser
import zstrawberries.model.*

object Timing:
  private val parser = CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.UNIX))

  /** Checks a unix cron expression like "0 9 * * 1" (9:00 on Mondays). Left = the problem. */
  def checkCron(expression: String): Either[String, Unit] =
    Try(parser.parse(expression).validate()).toEither.left.map(_.getMessage).map(_ => ())

  /** The first run time of a new job, or None if it should run now. */
  def firstRun(req: EnqueueRequest, now: Long): Option[Long] =
    req.runAt
      .orElse(req.delaySeconds.map(s => now + s * 1000))
      .orElse(req.everySeconds.map(s => now + s * 1000))
      .orElse(req.cron.map(c => nextCron(c, now)))

  /** The next run of a recurring job after it ran at `last`. */
  def nextRun(job: Job, last: Long, now: Long): Long =
    job.everySeconds match
      case Some(seconds) => (last + seconds * 1000).max(now) // no catch-up storm after downtime
      case None          => nextCron(job.cron.getOrElse("* * * * *"), now)

  private def nextCron(expression: String, now: Long): Long =
    val from = ZonedDateTime.ofInstant(Instant.ofEpochMilli(now), ZoneOffset.UTC)
    val next = ExecutionTime.forCron(parser.parse(expression)).nextExecution(from)
    next.map(_.toInstant.toEpochMilli).orElse(now + 60000)
