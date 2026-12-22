// stream_import: one job reads a large CSV or JSON Lines file chunk by chunk and POSTs each
// chunk of rows to the app (docs/stream-imports.md). The file is an upload (POST /files,
// source "upload:<id>") or a URL read with a streaming GET (a presigned S3 URL works).
//
// Every chunk is one side effect, signed like a webhook call, with its undo (undo_url): a
// Stop sends every chunk sent in this run to undo_url, newest first. After each chunk the
// rows done, chunks, rejected rows and bytes read are saved, so a retry (or a run after a
// crash) skips the rows already done and goes on with the next chunk. chunk_key in the body
// lets the app ignore a chunk it already has: after a crash between its answer and the save,
// that chunk is sent again.
//
// Rows the app answers as rejected, and rows that can not be read (a wrong number of fields,
// a quote that never ends), are rejected rows, not failures: all are counted, the first 1000
// are kept in the checkpoint "rejects" (GET /jobs/{id}/rejects gives them as CSV).
package zstrawberries.examples

import java.nio.file.Files
import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.engine.*
import zstrawberries.model.{RejectedRow, StreamImports}

object StreamImport:
  val name = StreamImports.handler

  /** Rejected rows kept with the job, and the characters kept of each error and row. The
    * kept rows are saved with the job's progress (replicated in a cluster), so they also
    * stop at about `maxRejectBytes` of text, whichever comes first. */
  val maxRejects  = 1000
  val maxRejectBytes = 256 * 1024
  val maxError    = 300
  val maxRows     = 10000
  val defaultRows = 500

  /** The payload, checked. */
  final case class Settings(source: String, url: String, undoUrl: Option[String],
      format: RowReader.Format, header: Boolean, delimiter: Char, chunkRows: Int,
      rowsPerSecond: Option[Double])

  def settings(payload: Map[String, String]): Either[String, Settings] =
    def need(key: String) =
      payload.get(key).map(_.trim).filter(_.nonEmpty).toRight(s"payload needs '$key'")
    for
      source <- need("source")
      _      <- Either.cond(source.startsWith("upload:") || isUrl(source), (),
                  s"source '$source' is not upload:<id> or an http(s) URL")
      url    <- need("url")
      _      <- Either.cond(isUrl(url), (), "url must be an http(s) URL")
      undo    = payload.get("undo_url").map(_.trim).filter(_.nonEmpty)
      _      <- Either.cond(undo.forall(isUrl), (), "undo_url must be an http(s) URL")
      format <- RowReader.format(payload.getOrElse("format", "csv"))
      header <- payload.get("header").map(_.trim.toLowerCase) match
                  case None | Some("") | Some("true") | Some("yes") => Right(true)
                  case Some("false") | Some("no")                  => Right(false)
                  case Some(other) => Left(s"header '$other' is not true or false")
      delim  <- RowReader.delimiter(payload.get("delimiter"))
      rows   <- payload.get("chunk_rows").map(_.trim).filter(_.nonEmpty) match
                  case None => Right(defaultRows)
                  case Some(t) => t.toIntOption.filter(n => n >= 1 && n <= maxRows)
                                    .toRight(s"chunk_rows must be 1 to $maxRows, not '$t'")
      rate   <- payload.get("rows_per_second").map(_.trim).filter(_.nonEmpty) match
                  case None => Right(None)
                  case Some(t) => t.toDoubleOption.filter(_ > 0).map(Some(_))
                                    .toRight(s"rows_per_second must be a number above 0, not '$t'")
    yield Settings(source, url, undo, format, header, delim, rows, rate)

  private def isUrl(text: String) =
    val lower = text.toLowerCase
    lower.startsWith("http://") || lower.startsWith("https://")

  val handler = JobHandler(name, ctx =>
    for
      s <- ZIO.fromEither(settings(ctx.job.payload)).catchAll(ctx.failPermanently("bad_payload", _))
      _ <- read(ctx, s)
    yield ()
  )

  // Opens the source and imports it. A source that can not be opened fails the attempt
  // (source_unreadable: it may work later); an upload that is not there fails the job.
  private def read(ctx: JobContext, s: Settings): Task[Unit] =
    if s.source.startsWith("upload:") then
      val id = s.source.stripPrefix("upload:").trim
      ctx.tools.uploads.find(ctx.tools.project, id).flatMap {
        case None =>
          val cluster = ctx.tools.node != Tools.singleNode
          ctx.failPermanently("source_missing", s"no uploaded file $id in project " +
            s"${ctx.tools.project}" + (if cluster then s" on node ${ctx.tools.node}: in a cluster " +
              "a file lives on the node that received it, so use a URL as the source (a presigned " +
              "object storage URL)" else " (deleted, or never uploaded)"))
        case Some((path, info)) =>
          ZIO.scoped(
            ZIO.fromAutoCloseable(ZIO.attemptBlocking(Files.newInputStream(path)))
              .mapError(e => unreadable(s"upload $id", e))
              .flatMap(in => run(ctx, s, Some(info.bytes), in)))
      }
    else
      // Failures of the import itself (the app's answers) pass through unchanged.
      ctx.tools.http.download(s.source)((size, in) => run(ctx, s, size, in).either)
        .mapError(e => unreadable(Redact.text(s.source), e))
        .flatMap(ZIO.fromEither(_))

  private def unreadable(what: String, e: Throwable): JobError =
    JobError("source_unreadable",
      s"could not read $what: ${Redact.text(Option(e.getMessage).getOrElse(e.toString))}")

  /** What is saved after every chunk. */
  final case class Done(rows: Long, chunks: Long, rejected: Long, kept: Vector[RejectedRow])

  private def run(ctx: JobContext, s: Settings, size: Option[Long], in: java.io.InputStream)
      : Task[Unit] =
    for
      saved   <- ctx.checkpoints
      start    = Done(long(saved, StreamImports.rowsDone), long(saved, StreamImports.chunksDone),
                   long(saved, StreamImports.rowsRejected), StreamImports.rejected(saved).toVector)
      _       <- ZIO.foreachDiscard(size)(n => ZIO.when(!saved.contains(StreamImports.bytesTotal))(
                   ctx.checkpoint(StreamImports.bytesTotal, n.toString)))
      reader  <- blocking(RowReader.open(in, s.format, s.header, s.delimiter))
      _       <- blocking(reader.columns)
      _       <- ZIO.when(start.rows > 0)(skip(ctx, reader, start.rows) *>
                   ctx.log(s"resuming after ${start.rows} rows (${start.chunks} chunks) done before"))
      began   <- Clock.nanoTime
      percent <- Ref.make(-1)
      told    <- Ref.make(began)
      done    <- chunks(ctx, s, reader, size, start, began, percent, told)
      _       <- ZIO.when(size.isDefined)(ctx.progress(100))
      _       <- ctx.log(s"imported ${done.rows} rows in ${done.chunks} chunks, ${done.rejected} rejected")
    yield ()

  // Reading blocks; a stop interrupts it. A read that fails means the source broke off.
  private def blocking[A](what: => A): Task[A] =
    ZIO.attemptBlockingInterrupt(what).mapError {
      case j: JobError => j
      case e           => unreadable("the source", e)
    }

  // Rows done before are read again and passed over: no Range request is needed.
  private def skip(ctx: JobContext, reader: RowReader, rows: Long): Task[Unit] =
    def go(left: Long): Task[Unit] =
      if left <= 0 then ZIO.unit
      else
        val n = left.min(10000L).toInt
        blocking((1 to n).iterator.map(_ => reader.next()).takeWhile(_.isDefined).size)
          .flatMap(read => ctx.heartbeat *> (if read < n then ZIO.unit else go(left - n)))
    go(rows)

  private def chunks(ctx: JobContext, s: Settings, reader: RowReader, size: Option[Long],
      first: Done, began: Long, percent: Ref[Int], told: Ref[Long]): Task[Done] =
    def loop(done: Done): Task[Done] =
      blocking((1 to s.chunkRows).iterator.map(_ => reader.next()).takeWhile(_.isDefined).flatten.toList)
        .flatMap { rows =>
          if rows.isEmpty then ZIO.succeed(done)
          else
            for
              next <- chunk(ctx, s, reader, done, rows)
              _    <- report(ctx, size, reader.bytesRead, next, percent, told)
              _    <- ctx.heartbeat
              _    <- throttle(s, began, next.rows - first.rows)
              out  <- if rows.size < s.chunkRows then ZIO.succeed(next) else loop(next)
            yield out
        }
    loop(first)

  // One chunk: rows that could not be read are rejected here; the others go to the app in
  // one call. What the app rejects is added; then the progress is saved.
  private def chunk(ctx: JobContext, s: Settings, reader: RowReader, done: Done,
      rows: List[SourceRow]): Task[Done] =
    val n         = done.chunks + 1
    val good      = rows.collect { case SourceRow(no, Right(values), raw) => (no, values, raw) }
    val malformed = rows.collect { case SourceRow(no, Left(problem), raw) => RejectedRow(no, problem, raw) }
    for
      attempt  <- ctx.attempt.map(_.max(1))
      answered <- if good.isEmpty then ZIO.succeed(Nil)
                  else
                    val body = chunkBody(ctx, s, attempt, n, rows.head.number, reader.columns, good)
                    ctx.http(s"POST ${s.url} chunk $n")(Webhook.call(ctx, s.url, body, attempt)) { _ =>
                      ZIO.foreachDiscard(s.undoUrl)(undo => Webhook.call(ctx, undo, body, attempt))
                    }.map(reply => rejectedBy(reply.body, good.map((no, _, raw) => no -> raw).toMap))
      rejected  = (malformed ++ answered).sortBy(_.row)
      next      = Done(done.rows + rows.size, n, done.rejected + rejected.size,
                    keep(done.kept, rejected.map(cut)))
      _        <- ctx.checkpointAll(Map(
                    StreamImports.rowsDone     -> next.rows.toString,
                    StreamImports.chunksDone   -> next.chunks.toString,
                    StreamImports.rowsRejected -> next.rejected.toString,
                    StreamImports.bytesRead    -> reader.bytesRead.toString) ++
                    Option.when(next.kept != done.kept)(StreamImports.rejects -> next.kept.toList.toJson))
    yield next

  /** The body of one chunk: the payload's other fields, job_id, attempt and queue (as a
    * webhook call), and the chunk. `row_numbers` gives each row's number in the file. */
  def chunkBody(ctx: JobContext, s: Settings, attempt: Int, n: Long, firstRow: Long,
      columns: List[String], rows: List[(Long, List[(String, Json)], String)]): String =
    val names = if columns.nonEmpty then columns else rows.flatMap(_._2.map(_._1)).distinct
    val chunk = List(
      "chunk"       -> Json.Num(n),
      "first_row"   -> Json.Num(firstRow),
      "chunk_key"   -> Json.Str(ctx.idempotencyKey(s"chunk:$n")),
      "columns"     -> Json.Arr(names.map(Json.Str(_))*),
      "rows"        -> Json.Arr(rows.map((_, values, _) => Json.Obj(values*))*),
      "row_numbers" -> Json.Arr(rows.map((no, _, _) => Json.Num(no))*))
    Json.Obj((Webhook.fields(ctx.job, attempt, Set("url", "undo_url", "source")) ++ chunk)*).toJson

  /** Adds rejected rows to the kept ones while both limits allow it. */
  def keep(kept: Vector[RejectedRow], more: Seq[RejectedRow]): Vector[RejectedRow] =
    def size(r: RejectedRow) = r.error.length + r.data.length + 32
    var used = kept.map(size).sum
    kept ++ more.iterator.takeWhile { r =>
      used += size(r)
      used <= maxRejectBytes
    }.take((maxRejects - kept.size).max(0)).toVector

  /** The rows a 2xx answer rejects: {"rejected": [{"row": n, "error": "..."}]}. Rows not in
    * the chunk are ignored. */
  def rejectedBy(answer: String, rows: Map[Long, String]): List[RejectedRow] =
    answer.trim match
      case text if text.startsWith("{") =>
        text.fromJson[Json].toOption.toList.flatMap {
          case Json.Obj(fields) =>
            fields.collectFirst { case ("rejected", Json.Arr(items)) => items.toList }.getOrElse(Nil)
              .collect { case Json.Obj(item) => item.toMap }
              .flatMap { item =>
                val row = item.get("row").collect {
                  case Json.Num(v)                         => v.longValue
                  case Json.Str(v) if v.trim.toLongOption.isDefined => v.trim.toLong
                }
                row.filter(rows.contains).map(r => RejectedRow(r,
                  item.get("error").map(RowReader.text).filter(_.nonEmpty).getOrElse("rejected by the app"),
                  rows(r)))
              }.distinctBy(_.row)
          case _ => Nil
        }
      case _ => Nil

  private def cut(r: RejectedRow): RejectedRow =
    RejectedRow(r.row, r.error.take(maxError), r.data.take(RowReader.maxRaw))

  // Progress: a percent of the file read when its size is known (only when it changes), else
  // a timeline line with the rows so far, at most every 10 seconds.
  private def report(ctx: JobContext, size: Option[Long], read: Long, done: Done,
      percent: Ref[Int], told: Ref[Long]): UIO[Unit] =
    size.filter(_ > 0) match
      case Some(total) =>
        val now = ((read * 100) / total).min(99L).toInt
        ZIO.whenZIO(percent.getAndSet(now).map(_ != now))(ctx.progress(now)).unit
      case None =>
        Clock.nanoTime.flatMap { now =>
          ZIO.whenZIO(told.modify(last =>
            if now - last >= 10_000_000_000L then (true, now) else (false, last)))(
            ctx.log(s"${done.rows} rows so far (${done.chunks} chunks, ${done.rejected} rejected)")).unit
        }

  // rows_per_second: the rows of this run take at least rows / rate seconds.
  private def throttle(s: Settings, began: Long, rows: Long): UIO[Unit] =
    ZIO.foreachDiscard(s.rowsPerSecond) { rate =>
      Clock.nanoTime.flatMap { now =>
        val due = began + (rows / rate * 1e9).toLong
        ZIO.when(due > now)(ZIO.sleep(Duration.fromNanos(due - now))).unit
      }
    }

  private def long(saved: Map[String, String], key: String): Long =
    saved.get(key).flatMap(_.trim.toLongOption).getOrElse(0L)
