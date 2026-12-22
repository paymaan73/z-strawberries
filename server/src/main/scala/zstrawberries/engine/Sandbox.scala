// The tools a replay runs with (see Rehearsals): every HTTP call and SQL statement is
// answered from the job's recorded calls (CallMatcher) instead of reaching the real service
// or database. A call no recording matches fails with the error code replay_blocked, or,
// when live calls are allowed, really runs with the server's own tools (not recorded on
// the job). Every call becomes a step of the replay's result.
package zstrawberries.engine

import zio.*
import zstrawberries.model.*

final class Sandbox private (
    matcher: Ref[CallMatcher],
    steps: Ref[Vector[RehearsalStep]],
    live: Option[Tools]
):
  import CallRecording.*

  /** The tools of the replay: `tools` with HTTP and the app database answered here. */
  def wrap(tools: Tools): Tools =
    tools.copy(http = SandboxHttp(this), appDb = SandboxDb(this))

  def realHttp: Option[HttpCalls] = live.map(_.http)
  def realDb: Option[AppDb]       = live.map(_.appDb)

  /** The calls made so far, in order. */
  def made: UIO[List[RehearsalStep]] = steps.get.map(_.toList)

  /** The recorded calls of the last attempt that no call of the replay used. */
  def missing: UIO[List[RecordedCall]] = matcher.get.map(_.missing)

  /** Answers one call: from its recording, live, or blocked. `show` and `read` turn the
    * answer into the recorded text and back. */
  def answer[A](kind: String, method: String, target: String, body: String)(
      real: Option[Task[A]])(show: A => String, read: String => Either[String, A]): Task[A] =
    // Recorded URLs are redacted (CallRecording): match on the redacted URL too.
    val url  = cut(if kind == "http" then Redact.text(target) else target, maxRequestChars)._1
    val text = cut(body, maxRequestChars)._1
    val key  = RecordedCall.key(kind, method, url, text)
    for
      start  <- Time.now
      inside <- effect.get
      found  <- matcher.modify(_.take(key))
      near   <- if found.isDefined then ZIO.none
                else matcher.get.map(_.nearest(kind, method, url))
      plan    = found match
                  case Some((rc, how)) if rc.truncated =>
                    blockedOr(real, how, Some(rc), "the recording of this call was cut " +
                      "(it was over the recording limits), so it can not answer")
                  case Some((rc, how)) =>
                    if rc.ok then
                      val back = ZIO.fromEither(read(rc.response.getOrElse("")))
                        .mapError(e => RuntimeException(s"the recorded answer can not be read: $e"))
                      (back, how, Some(rc), None)
                    else
                      // A recorded non-2xx answer fails as it did (HttpStatusError, same
                      // message). The replay feeds no circuit breaker (docs/replay.md).
                      val message = rc.error.getOrElse("failed")
                      val failure: Throwable = rc.status.fold(RuntimeException(message))(
                        code => HttpStatusError(code, message, Sandbox.answerOf(message)))
                      (ZIO.fail(failure), how, Some(rc), None)
                  case None => blockedOr(real, CallMatch.Blocked, None, "")
      (run, how, rc, note) = plan
      exit   <- run.exit
      end    <- Time.now
      shown   = exit match
                  case Exit.Success(a) => Some(cut(show(a), maxResponseChars)._1)
                  case _               => None
      _      <- steps.update(all => all :+ RehearsalStep(all.size + 1, kind, method, url, text,
                  how, rc, shown,
                  exit.isSuccess, exit.causeOption.flatMap(_.failureOption).map(errorOf), start,
                  end - start, inside, note, near))
      value  <- exit
    yield value

  // No usable recording: a live call when allowed, else blocked.
  private def blockedOr[A](real: Option[Task[A]], how: CallMatch, rc: Option[RecordedCall],
      why: String): (Task[A], CallMatch, Option[RecordedCall], Option[String]) =
    real match
      case Some(call) =>
        (call, CallMatch.Live, rc, Some(if why.isEmpty then "no recording matched: run live"
          else s"$why: run live"))
      case None =>
        val text = if why.nonEmpty then why else "no recorded call matches it"
        (ZIO.fail(JobError(Sandbox.blockedCode, s"blocked by the replay: $text")),
          CallMatch.Blocked, rc, Option.when(why.nonEmpty)(why))

object Sandbox:
  /** The error code of a call the replay blocked. */
  val blockedCode = "replay_blocked"

  private val statusLine = "^POST \\S+ -> \\d+: ".r

  /** The answer's body in a recorded HTTP error ("POST <url> -> 500: <body>"), so a replay
    * reads the app's failure (error class, retry: false) as the original run did. */
  def answerOf(message: String): String =
    statusLine.findFirstMatchIn(message).fold("")(m => message.drop(m.end))

  /** `live`: the server's real tools, for allowed live calls. */
  def make(calls: List[RecordedCall], live: Option[Tools]): UIO[Sandbox] =
    for
      matcher <- Ref.make(CallMatcher.of(calls))
      steps   <- Ref.make(Vector.empty[RehearsalStep])
    yield Sandbox(matcher, steps, live)

final class SandboxHttp(box: Sandbox) extends HttpCalls:
  def post(url: String, body: String): Task[String] =
    box.answer("http", "POST", url, body)(box.realHttp.map(_.post(url, body)))(identity,
      Right(_))

  // A recorded answer has its body only: status 200, no headers.
  override def send(url: String, body: String, headers: List[(String, String)]): Task[HttpReply] =
    box.answer("http", "POST", url, body)(box.realHttp.map(_.send(url, body, headers)))(_.body,
      t => Right(HttpReply(200, t)))

final class SandboxDb(box: Sandbox) extends AppDb:
  import CallRecording.*

  def execute(sql: String, args: Any*): Task[Int] =
    box.answer("sql", "execute", statement(sql), params(args))(
      box.realDb.map(_.execute(sql, args*)))(_.toString,
      t => t.toIntOption.toRight(s"'$t' is not a row count"))

  def strings(sql: String, args: Any*): Task[List[String]] =
    box.answer("sql", "query", statement(sql), params(args))(
      box.realDb.map(_.strings(sql, args*)))(rows, readRows)
