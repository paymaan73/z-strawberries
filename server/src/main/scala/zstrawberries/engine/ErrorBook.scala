// The error groups of one project as a value (docs/errors.md), kept in the project's own log
// so a restart and, in a cluster, the next leader keep them:
//   - every failed attempt is one AttemptFailed entry; applying it counts the attempt in its
//     group (and keeps it with its job), the same way on every node;
//   - status changes by hand (resolve, ignore, reopen) are ErrorChanged entries;
//   - a snapshot writes every group whole (Restored) and the failures kept with jobs
//     (FailureKept), which count nothing again.
// Written from cluster version 11 (see cluster/Protocol). Pure.
package zstrawberries.engine

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import zio.json.*
import zstrawberries.model.*

/** Failed attempts in one hour (the hour's start, epoch millis). */
final case class HourCount(at: Long, n: Int) derives JsonCodec

/** One error group as kept in the log. `recent`: the times of its newest failures, for the
  * ErrorSpike alert rule. `latest`: its newest failure, with the backtrace. */
final case class GroupRecord(
    id: String,
    project: String,
    jobKind: String,
    errorClass: String,
    message: String,
    normalized: String,
    count: Long,
    jobs: Long,
    firstSeen: Long,
    lastSeen: Long,
    lastJobId: String,
    recentJobs: List[String],
    status: String,
    hours: Vector[HourCount] = Vector.empty,
    recent: Vector[Long] = Vector.empty,
    queue: String = "",
    handler: String = "",
    service: Option[String] = None,
    statusAt: Option[Long] = None,
    statusBy: Option[String] = None,
    regressedAt: Option[Long] = None,
    regressions: Int = 0,
    latest: Option[AttemptFailure] = None
) derives JsonCodec:
  /** The group as the API shows it, with its 24 hourly counts up to `now`. */
  def view(now: Long): ErrorGroup =
    val current = ErrorBook.hourOf(now)
    val counts  = hours.map(h => h.at -> h.n).toMap
    val hourly  = (23 to 0 by -1).map(i => counts.getOrElse(current - i * ErrorBook.hourMs, 0)).toList
    ErrorGroup(id, project, jobKind, errorClass, message, normalized, count, jobs, firstSeen,
      lastSeen, lastJobId, recentJobs, status, hourly, queue, handler, service, statusAt,
      statusBy, regressedAt, regressions)

  /** Failures in the `minutes` before `now` (at most `ErrorBook.keepRecent` are known). */
  def failuresSince(now: Long, minutes: Int): Int =
    val from = now - minutes.toLong * 60000L
    recent.count(_ > from)

enum ErrorChange derives JsonCodec:
  // Set by hand: resolved, ignored, or open again.
  case StatusSet(id: String, status: String, at: Long, by: Option[String])
  // A whole group, as a snapshot writes it.
  case Restored(group: GroupRecord)

final case class ErrorBook(groups: Map[String, GroupRecord] = Map.empty):
  import ErrorBook.*

  /** One failed attempt counted in its group. `newJob`: the job has not failed in this
    * group before (it counts once in `jobs`). A resolved group opens again (regressed); an
    * ignored one stays ignored and keeps counting. */
  def failed(f: AttemptFailure, newJob: Boolean): ErrorBook =
    val hour = hourOf(f.at)
    val next = groups.get(f.group) match
      case None =>
        GroupRecord(f.group, f.project, f.jobKind, f.errorClass, f.message, f.normalized, 1, 1,
          f.at, f.at, f.jobId, List(f.jobId), ErrorStatus.open, Vector(HourCount(hour, 1)),
          Vector(f.at), f.queue, f.handler, f.service, latest = Some(f))
      case Some(g) =>
        val regressed = g.status == ErrorStatus.resolved
        val newest    = f.at >= g.lastSeen
        val hours     = (g.hours.find(_.at == hour) match
          case Some(h) => g.hours.map(x => if x.at == hour then x.copy(n = x.n + 1) else x)
          case None    => (g.hours :+ HourCount(hour, 1)).sortBy(_.at)
        ).filter(_.at > hour - keepHours * hourMs)
        g.copy(
          count = g.count + 1,
          jobs = if newJob then g.jobs + 1 else g.jobs,
          firstSeen = g.firstSeen.min(f.at),
          lastSeen = g.lastSeen.max(f.at),
          message = if newest then f.message else g.message,
          lastJobId = if newest then f.jobId else g.lastJobId,
          queue = if newest then f.queue else g.queue,
          handler = if newest then f.handler else g.handler,
          service = if newest then f.service.orElse(g.service) else g.service,
          latest = if newest then Some(f) else g.latest,
          recentJobs = (f.jobId :: g.recentJobs.filterNot(_ == f.jobId)).take(keepJobs),
          hours = hours,
          recent = (g.recent :+ f.at).sorted.takeRight(keepRecent),
          status = if regressed then ErrorStatus.open else g.status,
          regressedAt = if regressed then Some(f.at) else g.regressedAt,
          regressions = if regressed then g.regressions + 1 else g.regressions)
    trimmed(groups.updated(f.group, next))

  def applied(change: ErrorChange): ErrorBook = change match
    case ErrorChange.StatusSet(id, status, at, by) =>
      groups.get(id).fold(this)(g =>
        copy(groups = groups.updated(id, g.copy(status = status, statusAt = Some(at),
          statusBy = by))))
    case ErrorChange.Restored(g) => trimmed(groups.updated(g.id, g))

  /** The book as changes, for a snapshot. */
  def changes: Iterator[ErrorChange] = groups.valuesIterator.map(ErrorChange.Restored(_))

  // At most maxGroups: resolved and ignored groups seen longest ago go first, then open ones.
  private def trimmed(all: Map[String, GroupRecord]): ErrorBook =
    if all.size <= maxGroups then ErrorBook(all)
    else
      val order = all.values.toList.sortBy(g => (g.status == ErrorStatus.open, g.lastSeen, g.id))
      ErrorBook(all -- order.take(all.size - maxGroups).map(_.id))

object ErrorBook:
  val hourMs: Long  = 3600000L
  val keepHours     = 24
  val keepJobs      = 20
  val keepRecent    = 200
  val maxGroups     = 2000

  /** Failed attempts kept with each job (the newest). */
  val keepPerJob    = 10

  def hourOf(at: Long): Long = at - Math.floorMod(at, hourMs)

/** How failures are grouped (docs/errors.md, "Grouping"). */
object ErrorGrouping:
  private val address = "#<([A-Za-z0-9_:]+):0x[0-9a-fA-F]+[^>]*>".r
  private val query   = "((?:https?://|/)[^\\s?#\"'<>]*)\\?[^\\s#\"'<>]*".r
  private val email   = "[A-Za-z0-9._%+\\-]+@[A-Za-z0-9.\\-]+\\.[A-Za-z]{2,}".r
  private val uuid    = "\\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\b".r
  private val quoted  = "\"[^\"]*\"|(?<![\\w`])'[^']*'(?!\\w)".r
  // At least 8 hex characters with at least one digit and one letter (an id, not a word or
  // a number), with or without 0x.
  private val hex     = "\\b(?:0x)?(?=[0-9a-fA-F]*[a-fA-F])(?=[0-9a-fA-F]*[0-9])[0-9a-fA-F]{8,}\\b".r
  private val hexNum  = "\\b0x[0-9a-fA-F]+\\b".r
  private val number  = "\\b\\d+(?:\\.\\d+)?\\b".r

  val maxNormalized = 500

  /** The message with what changes from failure to failure replaced: object addresses
    * (#<Foo:0x...> to #<Foo>), URL query strings (?<q>), emails, UUIDs, quoted strings, hex
    * ids and numbers. */
  def normalize(message: String): String =
    val steps: List[String => String] = List(
      t => address.replaceAllIn(t, m => java.util.regex.Matcher.quoteReplacement(s"#<${m.group(1)}>")),
      t => query.replaceAllIn(t, m => java.util.regex.Matcher.quoteReplacement(m.group(1) + "?<q>")),
      t => email.replaceAllIn(t, "<email>"),
      t => uuid.replaceAllIn(t, "<uuid>"),
      t => quoted.replaceAllIn(t, "<str>"),
      t => hex.replaceAllIn(t, "<hex>"),
      t => hexNum.replaceAllIn(t, "<hex>"),
      t => number.replaceAllIn(t, "<n>"),
      t => t.replaceAll("\\s+", " ").trim)
    steps.foldLeft(message)((t, f) => f(t)).take(maxNormalized)

  /** The job kind of a job: its payload's job_class, else its handler. */
  def jobKind(job: Job): String =
    job.payload.get("job_class").map(_.trim).filter(_.nonEmpty).getOrElse(job.handler)

  /** The stable id of a group: a hash of what makes it one. */
  def groupId(project: String, jobKind: String, errorClass: String, normalized: String): String =
    val digest = MessageDigest.getInstance("SHA-256")
      .digest(s"$project\u0000$jobKind\u0000$errorClass\u0000$normalized".getBytes(UTF_8))
    digest.take(8).map(b => f"${b & 0xff}%02x").mkString

  /** The class and the message (without the class) of a failed attempt's error. */
  def classAndMessage(error: Throwable): (String, String) =
    error match
      case a: AppError => (a.errorClass, a.bareMessage)
      case other =>
        val code    = RetryPolicy.codeOf(other)
        val message = Option(other.getMessage).getOrElse(other.toString)
        // "LeaseExpired: the lease ...": the class is not part of the message.
        (code, if message.startsWith(s"$code: ") then message.drop(code.length + 2) else message)

  /** A failed attempt as it is stored and grouped. */
  def failure(job: Job, project: String, attempt: Int, at: Long, errorClass: String,
      message: String, backtrace: List[String] = Nil, service: Option[String] = None,
      retry: Boolean = true): AttemptFailure =
    val kind  = jobKind(job)
    val text  = Redact.text(message).take(AppFailure.maxError)
    val norm  = normalize(text)
    val clean = errorClass.trim.take(AppFailure.maxClass)
    AttemptFailure(job.id, attempt, at, project, job.queue, job.handler, kind, clean, text, norm,
      groupId(project, kind, clean, norm), backtrace, service, retry)

  /** A failed attempt from the error it failed with. */
  def fromError(job: Job, project: String, attempt: Int, at: Long, error: Throwable)
      : AttemptFailure =
    val (cls, message) = classAndMessage(error)
    error match
      case a: AppError =>
        failure(job, project, attempt, at, cls, message, a.failure.backtrace,
          a.failure.service, a.failure.retry)
      case _ => failure(job, project, attempt, at, cls, message)
