// z-strawberries tail FILE: follows a file another program appends to (like tail -f) and
// enqueues one job per new line (JSON Lines) or row (CSV, the header line names the fields),
// with POST /jobs/bulk in batches of up to 500 lines or 1 second.
//
// After each batch the offset is saved in FILE.zs-offset, and every line's job has the
// idempotency key tail:<hash of the absolute path>:<generation>:<byte offset of the line>, so
// a restart (or --from-start) never enqueues a line twice. When the file shrinks or is
// replaced (log rotation), the next file is read from its start, as a new generation.
// Lines are read as they are: in CSV a quoted field can not hold a line break here.
package zstrawberries.cli

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.nio.file.attribute.BasicFileAttributes
import java.security.MessageDigest
import zio.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.engine.RowReader
import zstrawberries.model.{BulkEnqueue, BulkResult}

object Tail:
  val usage: String =
    """  tail FILE --queue Q --handler H [--format csv|jsonl] [--from-start]
      |                                              follow a file that grows (like tail -f):
      |                                              one job per new line or CSV row, the
      |                                              offset kept in FILE.zs-offset; a restart
      |                                              goes on from there and never enqueues a
      |                                              line twice; --from-start reads the file
      |                                              from its start again (lines already
      |                                              enqueued are not enqueued again)""".stripMargin

  /** Lines per POST /jobs/bulk, and the longest a line waits for its batch. */
  val maxBatch   = 500
  val maxWait    = 1.second
  val pollEvery  = 200.millis

  /** What FILE.zs-offset holds: where the next line starts, which file that was (its file
    * key) and its generation (one more after every rotation or truncation). */
  final case class Saved(offset: Long, fileKey: String, generation: Long) derives JsonCodec

  /** One complete line and where it starts in the file. */
  final case class Line(offset: Long, end: Long, text: String)

  final case class Settings(file: Path, queue: String, handler: String, jsonl: Boolean,
      fromStart: Boolean)

  def settings(file: String, o: Map[String, String], flags: Set[String]): IO[CliError, Settings] =
    for
      queue   <- ZIO.fromOption(o.get("queue")).orElseFail(CliError("give the queue with --queue Q", 2))
      handler <- ZIO.fromOption(o.get("handler")).orElseFail(CliError("give the handler with --handler H", 2))
      path     = Path.of(file).toAbsolutePath.normalize
      format   = o.get("format").map(_.trim.toLowerCase).getOrElse(
                   if path.toString.toLowerCase.endsWith(".csv") then "csv" else "jsonl")
      jsonl   <- format match
                   case "csv"                       => ZIO.succeed(false)
                   case "jsonl" | "ndjson" | "json" => ZIO.succeed(true)
                   case other => ZIO.fail(CliError(s"--format is csv or jsonl, not '$other'", 2))
    yield Settings(path, queue, handler, jsonl, flags.contains("from-start"))

  /** Follows the file until interrupted (Ctrl-C); the offset is saved after every batch. */
  def run(api: CliApi, s: Settings, say: String => UIO[Unit]): IO[CliError, Nothing] =
    val state = offsetFile(s.file)
    val tag   = s"tail:${hash(s.file.toString)}"
    for
      saved <- load(state)
      first <- fileKey(s.file)
      // --from-start keeps the generation, so the lines enqueued before keep their keys.
      start  = saved.map(x => if s.fromStart then x.copy(offset = 0L) else x)
                 .getOrElse(Saved(0L, first.getOrElse(""), 0L))
      _     <- say(s"following ${s.file} from byte ${start.offset}" +
                 (if saved.isDefined && !s.fromStart then " (saved offset)" else "") + "; Ctrl-C stops")
      done  <- Ref.make(start)
      out   <- loop(api, s, tag, start, Vector.empty, None, None, done, say)
                 .onInterrupt(done.get.flatMap(d => save(state, d).ignore *>
                   say(s"stopped; the next run goes on from byte ${d.offset}")))
    yield out

  // `at`: where reading goes on (after the pending lines); `done`: after the last line sent.
  private def loop(api: CliApi, s: Settings, tag: String, before: Saved, pending: Vector[Line],
      since: Option[Long], header: Option[List[String]], done: Ref[Saved],
      say: String => UIO[Unit]): IO[CliError, Nothing] =
    for
      now   <- Clock.nanoTime
      key   <- fileKey(s.file)
      size  <- ZIO.attemptBlocking(if Files.exists(s.file) then Files.size(s.file) else -1L)
                 .orElseSucceed(-1L)
      // The file did not exist yet when the offset was saved: this is it.
      at     = if before.fileKey.isEmpty then before.copy(fileKey = key.getOrElse("")) else before
      // A new file under the name, or the file shrank: start over at 0 as a new generation.
      // The lines read from the old file but not sent yet are sent first.
      turned = key.exists(_ != at.fileKey) || (size >= 0 && size < at.offset)
      out   <-
        if turned then
          val fresh = Saved(0L, key.getOrElse(""), at.generation + 1)
          flush(api, s, tag, at, pending, header, done, say) *>
            say(s"${s.file.getFileName} was rotated or truncated: reading it from its start") *>
            save(offsetFile(s.file), fresh).ignore *> done.set(fresh) *>
            loop(api, s, tag, fresh, Vector.empty, None, None, done, say)
        else
          for
            head  <- if s.jsonl || header.isDefined || size <= 0 then ZIO.succeed(header)
                     else readHeader(s.file)
            read  <- if size < 0 || pending.size >= maxBatch then ZIO.succeed((Vector.empty[Line], at.offset))
                     else readLines(s.file, at.offset, maxBatch - pending.size)
            (lines, end) = read
            // In CSV the header line is not a row.
            rows   = if s.jsonl then lines else lines.filterNot(_.offset == 0)
            all    = pending ++ rows
            moved  = at.copy(offset = end)
            first  = since.orElse(Option.when(all.nonEmpty)(now))
            due    = all.size >= maxBatch || first.exists(t => now - t >= maxWait.toNanos)
            _     <- if due && all.nonEmpty then flush(api, s, tag, moved, all, head, done, say)
                     else if all.isEmpty && moved != at then
                       save(offsetFile(s.file), moved).ignore *> done.set(moved)
                     else ZIO.unit
            _     <- ZIO.when(!due || all.isEmpty)(ZIO.sleep(pollEvery))
            sent   = due || all.isEmpty
            out   <- loop(api, s, tag, moved, if sent then Vector.empty else all,
                       if sent then None else first, head, done, say)
          yield out
    yield out

  // Sends the lines as one bulk enqueue, then saves `upTo` as the offset.
  private def flush(api: CliApi, s: Settings, tag: String, upTo: Saved, lines: Vector[Line],
      header: Option[List[String]], done: Ref[Saved], say: String => UIO[Unit]): IO[CliError, Unit] =
    val parsed = lines.map(l => l -> payload(s, header, l))
    val bad    = parsed.collect { case (l, Left(problem)) => l -> problem }
    val good   = parsed.collect { case (l, Right(p)) => l -> p }
    for
      _ <- ZIO.foreachDiscard(bad)((l, problem) =>
             say(s"skipped the line at byte ${l.offset}: $problem"))
      _ <- ZIO.when(good.nonEmpty) {
             val req = BulkEnqueue(s.queue, s.handler, good.map(_._2).toList,
               batchName = Some(s"tail ${s.file.getFileName}"),
               idempotencyKeys = good.map((l, _) => s"$tag:${upTo.generation}:${l.offset}").toList)
             api.post("/jobs/bulk", req.toJson).flatMap(api.as[BulkResult]).flatMap(r =>
               say(s"enqueued ${r.enqueued} job(s)" +
                 (if r.existing > 0 then s", ${r.existing} enqueued before" else "") +
                 s"; offset ${upTo.offset}"))
           }
      _ <- save(offsetFile(s.file), upTo).mapError(e => CliError(s"could not save the offset: $e"))
      _ <- done.set(upTo)
    yield ()

  /** A line as a payload: CSV fields named by the header, or a JSON object's fields. */
  def payload(s: Settings, header: Option[List[String]], line: Line): Either[String, Map[String, String]] =
    if s.jsonl then
      line.text.fromJson[Json] match
        case Right(Json.Obj(fields)) => Right(fields.toList.map((k, v) => k -> RowReader.text(v)).toMap)
        case Right(_)                => Left("not a JSON object")
        case Left(e)                 => Left(s"not valid JSON: ${e.take(200)}")
    else
      val names = header.getOrElse(Nil)
      RowReader.csvLine(line.text).flatMap(fields =>
        if fields.size == names.size then Right(names.zip(fields).toMap)
        else Left(s"expected ${names.size} fields, found ${fields.size}"))

  /** Up to `max` complete lines from `offset`, and the offset after the last of them (a
    * line without its line break yet waits). Blank lines only move the offset. */
  def readLines(file: Path, offset: Long, max: Int): IO[CliError, (Vector[Line], Long)] =
    ZIO.attemptBlocking {
      val raf = RandomAccessFile(file.toFile, "r")
      try
        raf.seek(offset)
        val buffer = new Array[Byte](256 * 1024)
        val out    = Vector.newBuilder[Line]
        val line   = java.io.ByteArrayOutputStream()
        var pos    = offset
        var start  = offset
        var end    = offset
        var count  = 0
        var n      = raf.read(buffer)
        while n > 0 && count < max do
          var i = 0
          while i < n && count < max do
            val b = buffer(i)
            pos += 1
            if b == '\n' then
              val text = String(line.toByteArray, UTF_8).stripSuffix("\r")
              if text.trim.nonEmpty then
                out += Line(start, pos, if start == 0 then text.dropWhile(_ == '\uFEFF') else text)
                count += 1
              line.reset()
              start = pos
              end = pos
            else line.write(b)
            i += 1
          if count < max then n = raf.read(buffer)
        (out.result(), end)
      finally raf.close()
    }.mapError(e => CliError(s"could not read $file: ${e.getMessage}"))

  private def readHeader(file: Path): IO[CliError, Option[List[String]]] =
    readLines(file, 0, 1).flatMap((lines, _) =>
      ZIO.foreach(lines.headOption.filter(_.offset == 0))(l =>
        ZIO.fromEither(RowReader.csvLine(l.text)).mapError(e => CliError(s"the header of $file: $e"))
          .map(_.map(_.trim))))

  def offsetFile(file: Path): Path = file.resolveSibling(s"${file.getFileName}.zs-offset")

  private def load(state: Path): IO[CliError, Option[Saved]] =
    ZIO.attemptBlocking(if Files.exists(state) then Some(Files.readString(state)) else None)
      .mapError(e => CliError(s"could not read $state: ${e.getMessage}"))
      .flatMap(ZIO.foreach(_)(t => ZIO.fromEither(t.fromJson[Saved])
        .mapError(e => CliError(s"$state is not an offset file: $e", 2))))

  // Written next to the old file and moved over it, so a crash never leaves half a file.
  private def save(state: Path, saved: Saved): IO[Throwable, Unit] =
    ZIO.attemptBlocking {
      val part = state.resolveSibling(s"${state.getFileName}.part")
      Files.writeString(part, saved.toJson)
      Files.move(part, state, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
        java.nio.file.StandardCopyOption.ATOMIC_MOVE)
    }.unit

  /** What tells one file from another under the same name (the inode on Unix). */
  private def fileKey(file: Path): UIO[Option[String]] =
    ZIO.attemptBlocking(Option(Files.readAttributes(file, classOf[BasicFileAttributes]).fileKey())
      .map(_.toString)).orElseSucceed(None)

  private def hash(text: String): String =
    MessageDigest.getInstance("SHA-256").digest(text.getBytes(UTF_8)).take(8).map(b => f"${b & 0xff}%02x").mkString
