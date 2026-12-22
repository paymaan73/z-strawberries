// Reads the rows of a CSV or JSON Lines file one at a time from a stream, so a file of any
// size is read with little memory (stream_import, the tail command). CSV follows RFC 4180:
// fields in double quotes may hold the delimiter, line breaks and "" for a quote. A row that
// can not be read (a wrong number of fields, a quote that never ends, a line that is not a
// JSON object) comes back with its problem instead of its values, so the caller can reject
// that row and go on. Blank lines are skipped and not counted.
package zstrawberries.engine

import java.io.{FilterInputStream, InputStream, InputStreamReader, PushbackReader, Reader}
import java.nio.charset.StandardCharsets.UTF_8
import zio.json.*
import zio.json.ast.Json

/** One data row: its number (1 for the first row after the header), its values or why it
  * could not be read, and its text as in the file (cut to `RowReader.maxRaw` characters). */
final case class SourceRow(number: Long, values: Either[String, List[(String, Json)]], raw: String)

/** The bytes read from a stream so far. */
final class CountingStream(in: InputStream) extends FilterInputStream(in):
  @volatile var count: Long = 0L

  override def read(): Int =
    val b = super.read()
    if b >= 0 then count += 1
    b

  override def read(buffer: Array[Byte], offset: Int, length: Int): Int =
    val n = super.read(buffer, offset, length)
    if n > 0 then count += n
    n

  override def skip(n: Long): Long =
    val skipped = super.skip(n)
    count += skipped
    skipped

/** Blocking: call it from ZIO.attemptBlocking. */
trait RowReader:
  /** The column names: the CSV header (or c1, c2, ...); empty for JSON Lines. */
  def columns: List[String]

  /** The next row, None at the end of the file. */
  def next(): Option[SourceRow]

  /** Bytes read from the stream so far (a little ahead of the rows, because of buffering). */
  def bytesRead: Long

object RowReader:
  /** Characters of a row's text kept for a rejected row. */
  val maxRaw = 2000

  enum Format:
    case Csv, JsonLines

  def format(text: String): Either[String, Format] =
    text.trim.toLowerCase match
      case "" | "csv"                   => Right(Format.Csv)
      case "jsonl" | "ndjson" | "jsonlines" => Right(Format.JsonLines)
      case other => Left(s"format '$other' is not csv or jsonl")

  /** The delimiter from a payload value: "," (default), ";", "\t" (also "tab" or "\\t"), "|". */
  def delimiter(text: Option[String]): Either[String, Char] =
    text match
      case None | Some("") | Some(",") => Right(',')
      case Some(";")                   => Right(';')
      case Some("|")                   => Right('|')
      case Some("\t") | Some("\\t") | Some("tab") => Right('\t')
      case Some(other) => Left(s"delimiter '$other' is not one of , ; | or tab")

  def open(in: InputStream, format: Format, header: Boolean = true, delimiter: Char = ','): RowReader =
    val counted = CountingStream(in)
    val reader  = PushbackReader(java.io.BufferedReader(InputStreamReader(counted, UTF_8), 64 * 1024), 2)
    format match
      case Format.Csv       => CsvReader(reader, counted, header, delimiter)
      case Format.JsonLines => JsonLinesReader(reader, counted)

  /** One CSV line (no line breaks inside it), split into fields: for the tail command, which
    * reads a growing file line by line. Left when a quote does not end. */
  def csvLine(line: String, delimiter: Char = ','): Either[String, List[String]] =
    val reader = CsvReader(PushbackReader(java.io.StringReader(line), 2),
      CountingStream(java.io.ByteArrayInputStream(Array.emptyByteArray)), header = false, delimiter)
    reader.record() match
      case None                        => Right(Nil)
      case Some((fields, _, None))     => Right(fields)
      case Some((_, _, Some(problem))) => Left(problem)

  /** A JSON value as one payload string: strings as they are, other values as JSON. */
  def text(value: Json): String = value match
    case Json.Str(s)  => s
    case Json.Null    => ""
    case Json.Num(n)  => n.stripTrailingZeros.toPlainString
    case Json.Bool(b) => b.toString
    case other        => other.toJson

private final class CsvReader(in: PushbackReader, counted: CountingStream, header: Boolean,
    delimiter: Char) extends RowReader:
  private var number = 0L
  private var names: List[String] = Nil
  private var waiting: Option[(List[String], String, Option[String])] = None
  private var started = false

  def bytesRead: Long = counted.count

  def columns: List[String] =
    start()
    names

  // The header (or, without one, the first row: it names the columns c1, c2, ... and is
  // kept to be the first data row).
  private def start(): Unit =
    if !started then
      started = true
      val first = record()
      if header then
        names = first.map(_._1).getOrElse(Nil).zipWithIndex.map((n, i) =>
          if n.trim.isEmpty then s"c${i + 1}" else n.trim)
      else
        names = first.map(_._1).getOrElse(Nil).indices.map(i => s"c${i + 1}").toList
        waiting = first

  def next(): Option[SourceRow] =
    start()
    val found = waiting.orElse(record())
    waiting = None
    found.map { (fields, raw, problem) =>
      number += 1
      val values = problem match
        case Some(p) => Left(p)
        case None if fields.size != names.size =>
          Left(s"expected ${names.size} fields, found ${fields.size}")
        case None => Right(names.zip(fields.map(f => Json.Str(f): Json)))
      SourceRow(number, values, raw)
    }

  /** The next record that is not a blank line: its fields, its text and its problem. */
  def record(): Option[(List[String], String, Option[String])] =
    var found = readRecord()
    while found.exists((fields, raw, problem) => problem.isEmpty && raw.isEmpty && fields == List("")) do
      found = readRecord()
    found

  private def readRecord(): Option[(List[String], String, Option[String])] =
    var c = in.read()
    if c == 0xFEFF && number == 0 then c = in.read() // a byte order mark from Excel
    if c < 0 then None
    else
      val fields  = List.newBuilder[String]
      val field   = StringBuilder()
      val raw     = StringBuilder()
      var quoted  = false
      var fresh   = true // nothing in this field yet: a quote here opens a quoted field
      var done    = false
      var problem = Option.empty[String]
      def keep(ch: Int): Unit = if raw.length < RowReader.maxRaw then raw.append(ch.toChar)
      while !done do
        if c < 0 then
          if quoted then problem = Some("a quoted field is not closed before the end of the file")
          done = true
        else if quoted then
          keep(c)
          if c == '"' then
            val after = in.read()
            if after == '"' then { field.append('"'); keep(after) }
            else
              quoted = false
              if after >= 0 then in.unread(after)
          else field.append(c.toChar)
        else if c == delimiter then
          keep(c); fields += field.result(); field.clear(); fresh = true
        else if c == '\n' then done = true
        else if c == '\r' then
          val after = in.read()
          if after >= 0 && after != '\n' then in.unread(after)
          done = true
        else if c == '"' && fresh then
          keep(c); quoted = true; fresh = false
        else
          keep(c); field.append(c.toChar); fresh = false
        if !done then c = in.read()
      fields += field.result()
      Some((fields.result(), raw.result(), problem))

private final class JsonLinesReader(in: PushbackReader, counted: CountingStream) extends RowReader:
  private var number = 0L
  private val buffered = java.io.BufferedReader(in)

  def columns: List[String] = Nil
  def bytesRead: Long       = counted.count

  def next(): Option[SourceRow] =
    var line = buffered.readLine()
    while line != null && line.trim.isEmpty do line = buffered.readLine()
    Option(line).map { text =>
      number += 1
      val clean = if number == 1 then text.dropWhile(_ == '\uFEFF') else text
      val values = clean.fromJson[Json] match
        case Right(Json.Obj(fields)) => Right(fields.toList)
        case Right(_)                => Left("not a JSON object")
        case Left(e)                 => Left(s"not valid JSON: ${e.take(200)}")
      SourceRow(number, values, clean.take(RowReader.maxRaw))
    }
