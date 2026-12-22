// Records the outside calls of a running job: every HTTP call and SQL statement a handler
// makes through ctx.tools, with its answer, is kept with the job (RecordedCall, in the log
// and so encrypted at rest when encryption is on). A replay answers its calls from these
// recordings (see Rehearsals, docs/replay.md). Recording never changes what the call does
// or returns; a call over the limits is still made, only not kept.
package zstrawberries.engine

import zio.*
import zio.json.*
import zstrawberries.cluster.Protocol
import zstrawberries.model.*
import zstrawberries.store.JobStore

object CallRecording:
  /** The side effect (ctx.http or ctx.sql) the fiber is in, by its number. */
  val effect: FiberRef[Option[Int]] =
    Unsafe.unsafe(implicit u => FiberRef.unsafe.make(Option.empty[Int]))

  /** True while an undo runs: its calls are kept, but a replay never answers from them. */
  val undoing: FiberRef[Boolean] = Unsafe.unsafe(implicit u => FiberRef.unsafe.make(false))

  /** True inside a replay: spans of side effects say so (zs.replay). */
  val replaying: FiberRef[Boolean] = Unsafe.unsafe(implicit u => FiberRef.unsafe.make(false))

  /** Limits per attempt, so a chatty job does not fill memory and the log. */
  val maxCalls: Int         = 200
  val maxRequestChars: Int  = 16 * 1024
  val maxResponseChars: Int = 64 * 1024
  val maxCharsPerAttempt: Long = 1024L * 1024L

  /** An SQL statement as recorded and matched: white space collapsed, trimmed. */
  def statement(sql: String): String = sql.trim.replaceAll("\\s+", " ")

  /** SQL parameters as recorded and matched: a JSON array of their texts. */
  def params(args: Seq[Any]): String = args.map(a => String.valueOf(a)).toList.toJson

  /** The rows of a query as recorded: a JSON array. */
  def rows(list: List[String]): String = list.toJson

  def readRows(text: String): Either[String, List[String]] = text.fromJson[List[String]]

  /** Cuts a text to `max` characters; true when it was cut. */
  def cut(text: String, max: Int): (String, Boolean) =
    if text.length <= max then (text, false) else (text.take(max), true)

  def errorOf(t: Throwable): String = Option(t.getMessage).getOrElse(t.toString)

  /** The HTTP status of a call that failed with a non-2xx answer (HttpStatusError). */
  def statusOf(exit: Exit[Throwable, ?]): Option[Int] =
    exit.causeOption.flatMap(_.failureOption).collect { case h: HttpStatusError => h.status }

/** The recorder of one run of one job. `base` is the highest attempt number recorded
  * before this run, so attempts count on over runs. */
final class CallLog private (
    job: Job,
    store: JobStore,
    recorder: Recorder,
    tools: Tools,
    attempt: Ref[Int],
    base: Int,
    state: Ref[CallLog.State]
):
  import CallRecording.*

  /** The handler started attempt `n` of this run: the limits start again. */
  def startAttempt(n: Int): UIO[Unit] =
    attempt.set(base + n) *> state.update(s => CallLog.State(s.last, 0, 0L))

  private def on: Boolean = tools.recordCalls && tools.clusterVersion() >= Protocol.replay

  /** Runs the call and keeps it with its answer (`show` turns the answer into text). */
  def around[A](kind: String, method: String, rawTarget: String, body: String)(call: Task[A])(
      show: A => String): Task[A] =
    // A URL is kept with its secrets redacted; a replay redacts the same way to match it.
    val target = if kind == "http" then Redact.text(rawTarget) else rawTarget
    if !on then call
    else
      for
        start <- Time.now
        exit  <- call.exit
        end   <- Time.now
        _     <- keep(kind, method, target, body, exit.mapExit(show), start, end - start)
        value <- exit
      yield value

  private def keep(kind: String, method: String, target: String, body: String,
      exit: Exit[Throwable, String], start: Long, millis: Long): UIO[Unit] =
    for
      inEffect <- effect.get
      inUndo   <- undoing.get
      n        <- attempt.get
      (req, c1) = cut(body, maxRequestChars)
      (url, c2) = cut(target, maxRequestChars)
      answer    = exit match
                    case Exit.Success(text) => cut(text, maxResponseChars)
                    case _                  => ("", false)
      size      = (req.length + url.length + answer._1.length).toLong
      next     <- state.modify { s =>
                    val fits = s.count < maxCalls && s.chars + size <= maxCharsPerAttempt
                    if fits then (Some(s.last + 1), s.copy(s.last + 1, s.count + 1, s.chars + size))
                    else (None, s)
                  }
      _        <- next match
                    case Some(seq) =>
                      val failed = exit.causeOption.map(c => Redact.text(c.failureOption.map(errorOf)
                        .getOrElse(c.prettyPrint.linesIterator.nextOption.getOrElse("died"))))
                      store.recordCall(RecordedCall(job.id, seq, n, kind, method, url, req,
                        Option.when(exit.isSuccess)(answer._1), exit.isSuccess, failed, start,
                        millis, inEffect, inUndo, c1 || c2 || answer._2, statusOf(exit)))
                    case None =>
                      // Say it once per attempt: its later calls are not kept.
                      state.modify(s => (!s.told, s.copy(told = true))).flatMap(first =>
                        ZIO.when(first)(recorder.note(job.id, EventKind.Log,
                          s"call recording stopped: more than $maxCalls calls or " +
                            s"${maxCharsPerAttempt / 1024} KB of calls in this attempt; a " +
                            "replay can not answer the calls after this one")).unit)
    yield ()

  /** The tools of this run: the same, with every call recorded. */
  def wrap(tools: Tools): Tools =
    tools.copy(http = RecordingHttp(tools.http, this), appDb = RecordingDb(tools.appDb, this))

object CallLog:
  final case class State(last: Int, count: Int, chars: Long, told: Boolean = false)

  def make(job: Job, store: JobStore, recorder: Recorder, tools: Tools): UIO[CallLog] =
    for
      old     <- store.recordedCalls(job.id)
      base     = old.map(_.attempt).maxOption.getOrElse(0)
      attempt <- Ref.make(base + 1)
      state   <- Ref.make(State(old.map(_.n).maxOption.getOrElse(0), 0, 0L))
    yield CallLog(job, store, recorder, tools, attempt, base, state)

/** HTTP calls that are recorded. */
final class RecordingHttp(inner: HttpCalls, log: CallLog) extends HttpCalls:
  def post(url: String, body: String): Task[String] =
    log.around("http", "POST", url, body)(inner.post(url, body))(identity)

  // The headers are not recorded: a replay matches by method, URL and body only.
  override def send(url: String, body: String, headers: List[(String, String)]): Task[HttpReply] =
    log.around("http", "POST", url, body)(inner.send(url, body, headers))(_.body)

  // A file read is not recorded: it is too large to keep, and a replay can not answer it.
  override def download[A](url: String)(use: (Option[Long], java.io.InputStream) => Task[A]): Task[A] =
    inner.download(url)(use)

/** Database calls that are recorded. */
final class RecordingDb(inner: AppDb, log: CallLog) extends AppDb:
  import CallRecording.*

  def execute(sql: String, args: Any*): Task[Int] =
    log.around("sql", "execute", statement(sql), params(args))(inner.execute(sql, args*))(
      _.toString)

  def strings(sql: String, args: Any*): Task[List[String]] =
    log.around("sql", "query", statement(sql), params(args))(inner.strings(sql, args*))(rows)
