// Unique jobs and job priority: what a request asks for, what a job keeps, and the rules
// both the server and the dashboard use (which job holds a key, what a priority is called).
package zstrawberries.model

import zio.Chunk
import zio.json.*
import zio.json.ast.Json
import zio.schema.*
import zio.schema.annotation.simpleEnum

/** How long a unique job holds its key, so that no second job with the key is enqueued. */
@simpleEnum
enum UniqueScope derives JsonCodec, Schema:
  case Queued // while it waits (scheduled, enqueued, or a flow parent waiting)
  case Active // while it waits or runs: until it has ended
  case Window // for windowSeconds after it was enqueued, whatever its status

/** What an enqueue of a key that another job holds gets. */
@simpleEnum
enum OnConflict derives JsonCodec, Schema:
  case Reject         // 409, with the id of the job that holds the key
  case ReturnExisting // 200 with the job that holds the key; nothing new is enqueued

/** The uniqueness a request asks for. The key is `uniqueKey` of the request, or else made of
  * the handler and these payload fields (all of the payload when `fields` is empty). */
final case class UniqueOptions(
    fields: List[String] = Nil,
    scope: UniqueScope = UniqueScope.Active,
    windowSeconds: Option[Long] = None, // for scope Window
    onConflict: OnConflict = OnConflict.Reject
) derives JsonCodec, Schema

/** The key a unique job holds, and for how long. */
final case class JobUnique(key: String, scope: UniqueScope, windowSeconds: Option[Long] = None)
    derives JsonCodec, Schema:
  def describe: String = scope match
    case UniqueScope.Queued => "while it waits"
    case UniqueScope.Active => "until it has ended"
    case UniqueScope.Window => s"for ${windowSeconds.getOrElse(0L)} s after it was enqueued"

object Unique:
  val maxKeyLength = 500

  /** Whether `job` holds its unique key at `now` (epoch millis). */
  def holds(job: Job, now: Long): Boolean =
    job.unique.exists { u =>
      u.scope match
        case UniqueScope.Queued => waits(job.status)
        case UniqueScope.Active => !job.status.isFinished
        case UniqueScope.Window => u.windowSeconds.exists(s => now < job.createdAt + s * 1000)
    }

  private def waits(status: JobStatus): Boolean =
    status == JobStatus.Scheduled || status == JobStatus.Enqueued || status == JobStatus.Waiting

  /** The key and scope a request asks for: None when it asks for no uniqueness. */
  def of(req: EnqueueRequest): Either[String, Option[JobUnique]] =
    val explicit = req.uniqueKey.map(_.trim).filter(_.nonEmpty)
    val options = req.unique.getOrElse(UniqueOptions())
    if explicit.isEmpty && req.unique.isEmpty then Right(None)
    else
      for
        _   <- Either.cond(explicit.isEmpty || options.fields.isEmpty, (),
                 "give uniqueKey or unique.fields, not both")
        _   <- window(options)
        key <- explicit.fold(derived(req.handler, req.payload, options.fields))(Right(_))
        _   <- Either.cond(key.length <= maxKeyLength, (),
                 s"the unique key is ${key.length} characters long; at most $maxKeyLength")
      yield Some(JobUnique(key, options.scope,
        options.windowSeconds.filter(_ => options.scope == UniqueScope.Window)))

  private def window(o: UniqueOptions): Either[String, Unit] =
    (o.scope, o.windowSeconds) match
      case (UniqueScope.Window, Some(s)) if s >= 1 => Right(())
      case (UniqueScope.Window, _)  => Left("unique scope Window needs windowSeconds of 1 or more")
      case (_, Some(_))             => Left("unique.windowSeconds goes with scope Window only")
      case _                        => Right(())

  /** The handler and the chosen payload fields, as `handler:{"field":"value",...}` with the
    * fields in name order, so the same values always make the same key. */
  def derived(handler: String, payload: Map[String, String], fields: List[String])
      : Either[String, String] =
    val names   = if fields.isEmpty then payload.keys.toList else fields.map(_.trim).distinct
    val missing = names.filterNot(payload.contains)
    if missing.nonEmpty then
      Left(s"unique field '${missing.head}' is not in the payload")
    else
      val pairs = names.sorted.map(n => n -> Json.Str(payload(n)))
      Right(s"$handler:${Json.Obj(Chunk.fromIterable(pairs)).toJson}")

/** Job priority: 0 (lowest) to 9 (highest); higher runs first. */
object Priority:
  val lowest  = 0
  val highest = 9
  val normal  = 5

  /** The names the command line and the dashboard accept besides the numbers. */
  val named: List[(String, Int)] = List("low" -> 0, "normal" -> 5, "high" -> 7, "critical" -> 9)

  /** "high", "HIGH" or "7". */
  def parse(text: String): Either[String, Int] =
    val t = text.trim.toLowerCase
    named.collectFirst { case (n, p) if n == t => p }
      .orElse(t.toIntOption)
      .toRight(s"priority '$text': use 0 to 9, or ${named.map(_._1).mkString(", ")}")
      .flatMap(check)

  def check(p: Int): Either[String, Int] =
    Either.cond(p >= lowest && p <= highest, p, s"priority $p: use $lowest to $highest")

  /** "7 (high)", or just "3". */
  def describe(p: Int): String =
    named.collectFirst { case (n, v) if v == p => s"$p ($n)" }.getOrElse(p.toString)
