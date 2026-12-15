// Reads a file of job payloads (CSV with a header row, or a JSON array of objects) and
// describes it before anything is enqueued: the dashboard and the command line use the same
// code, so both show the same overview.
package zstrawberries.model

import zio.json.*
import zio.json.ast.Json

/** One column of the file: how full it is and what is in it. */
final case class PayloadColumn(name: String, filled: Int, distinct: Int, samples: List[String])

/** What a payload file holds, and what may be wrong with it. */
final case class PayloadOverview(
    format: String,              // "CSV" or "JSON"
    rows: Int,
    columns: List[PayloadColumn],
    duplicates: Int,             // rows equal to an earlier row
    problems: List[String]       // lines a person should read before enqueueing
)

object PayloadFile:
  val maxRows = 100000

  /** CSV if the name ends in .csv, JSON if it ends in .json, else by the first character. */
  def parse(name: String, text: String): Either[String, List[Map[String, String]]] =
    val lower = name.toLowerCase
    val body  = text.dropWhile(_ == 0xFEFF.toChar) // a byte order mark from Excel
    if lower.endsWith(".json") then json(body)
    else if lower.endsWith(".csv") then csv(body)
    else if body.trim.startsWith("[") then json(body)
    else csv(body)

  def format(name: String, text: String): String =
    val lower = name.toLowerCase
    if lower.endsWith(".json") || (!lower.endsWith(".csv") && text.trim.startsWith("[")) then "JSON" else "CSV"

  /** A JSON array of flat objects; numbers and booleans become strings. */
  def json(text: String): Either[String, List[Map[String, String]]] =
    text.fromJson[Json] match
      case Left(e) => Left(s"not valid JSON: $e")
      case Right(Json.Arr(items)) =>
        val rows = items.toList.zipWithIndex.map {
          case (Json.Obj(fields), _) =>
            Right(fields.toList.map((k, v) => k -> flat(v)).toMap)
          case (_, i) => Left(s"item ${i + 1} is not an object")
        }
        rows.collectFirst { case Left(e) => e } match
          case Some(e) => Left(e)
          case None    => checked(rows.collect { case Right(r) => r })
      case Right(_) => Left("the JSON must be an array of objects, like [{\"to\": \"a@b.c\"}]")

  private def flat(v: Json): String = v match
    case Json.Str(s)  => s
    case Json.Null    => ""
    case Json.Num(n)  => n.stripTrailingZeros.toPlainString
    case Json.Bool(b) => b.toString
    case other        => other.toJson

  /** CSV with a header row: commas, double quotes around fields, "" for a quote inside. */
  def csv(text: String): Either[String, List[Map[String, String]]] =
    records(text).flatMap {
      case Nil => Left("the file is empty")
      case header :: rest =>
        val names = header.map(_.trim)
        if names.exists(_.isEmpty) then Left("every column in the header row needs a name")
        else if names.distinct.size != names.size then Left("two columns in the header row have the same name")
        else
          val rows = rest.filterNot(r => r.forall(_.trim.isEmpty))
          val wide = rows.indexWhere(_.size > names.size)
          if wide >= 0 then Left(s"row ${wide + 1} has more fields than the header (${names.size})")
          else checked(rows.map(r => names.zip(r.padTo(names.size, "")).toMap))
    }

  private def checked(rows: List[Map[String, String]]): Either[String, List[Map[String, String]]] =
    if rows.isEmpty then Left("the file has no rows")
    else if rows.size > maxRows then Left(s"the file has ${rows.size} rows; at most $maxRows at a time")
    else Right(rows)

  private def records(text: String): Either[String, List[List[String]]] =
    val out    = List.newBuilder[List[String]]
    var row    = Vector.empty[String]
    val field  = new StringBuilder
    var quoted = false
    var i      = 0
    var line   = 1
    var openedAt = 0
    while i < text.length do
      val c = text.charAt(i)
      if quoted then
        if c == '"' then
          if i + 1 < text.length && text.charAt(i + 1) == '"' then { field += '"'; i += 1 }
          else quoted = false
        else
          if c == '\n' then line += 1
          field += c
      else c match
        case '"' if field.isEmpty => quoted = true; openedAt = line
        case ','                  => row :+= field.toString; field.clear()
        case '\r'                 => ()
        case '\n'                 => row :+= field.toString; field.clear(); out += row.toList; row = Vector.empty; line += 1
        case other                => field += other
      i += 1
    if quoted then Left(s"a quote opened on line $openedAt is never closed")
    else
      if field.nonEmpty || row.nonEmpty then out += (row :+ field.toString).toList
      Right(out.result())

  def overview(format: String, rows: List[Map[String, String]]): PayloadOverview =
    val names = rows.flatMap(_.keys).distinct
    val columns = names.map { n =>
      val values = rows.map(_.getOrElse(n, ""))
      val full   = values.filter(_.trim.nonEmpty)
      PayloadColumn(n, full.size, full.distinct.size, full.distinct.take(3))
    }
    val duplicates = rows.size - rows.distinct.size
    val problems =
      columns.filter(c => c.filled < rows.size).map(c => s"${Words.count(rows.size - c.filled, "row")} ${Words.verb(rows.size - c.filled, "has", "have")} no ${c.name}") ++
        Option.when(duplicates > 0)(s"${Words.count(duplicates, "row")} ${Words.verb(duplicates, "is", "are")} the same as an earlier row") ++
        columns.filter(c => looksLikeEmail(c.name)).flatMap { c =>
          val bad = rows.map(_.getOrElse(c.name, "")).count(v => v.nonEmpty && !v.matches("[^@\\s]+@[^@\\s]+\\.[^@\\s]+"))
          Option.when(bad > 0)(s"${Words.count(bad, "value")} in ${c.name} ${Words.verb(bad, "does", "do")} not look like an email address")
        }
    PayloadOverview(format, rows.size, columns, duplicates, problems)

  private def looksLikeEmail(name: String): Boolean =
    val n = name.toLowerCase
    n == "to" || n.contains("email") || n.contains("mail")
