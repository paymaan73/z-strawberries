// What a stream_import job saves as it goes (docs/stream-imports.md), read the same way by
// the server (GET /jobs/{id}/rejects) and the dashboard (the job page's summary card).
package zstrawberries.model

import zio.json.*

/** One row that was not imported: its number in the file (1 for the first data row), why,
  * and the row as text (both cut short). */
final case class RejectedRow(row: Long, error: String, data: String) derives JsonCodec

/** How far a stream_import job is, from its checkpoints. */
final case class StreamImportProgress(rowsDone: Long, chunksDone: Long, rowsRejected: Long,
    bytesRead: Option[Long], bytesTotal: Option[Long]):
  /** Percent of the file read, when its size is known. */
  def percent: Option[Int] =
    for
      read  <- bytesRead
      total <- bytesTotal if total > 0
    yield ((read * 100) / total).min(100L).toInt

object StreamImports:
  val handler = "stream_import"

  // Checkpoint keys.
  val rowsDone     = "rows_done"
  val chunksDone   = "chunks_done"
  val rowsRejected = "rows_rejected"
  val bytesRead    = "bytes_read"
  val bytesTotal   = "bytes_total"
  val rejects      = "rejects"

  def progress(checkpoints: Map[String, String]): StreamImportProgress =
    def long(key: String) = checkpoints.get(key).flatMap(_.trim.toLongOption)
    StreamImportProgress(long(rowsDone).getOrElse(0L), long(chunksDone).getOrElse(0L),
      long(rowsRejected).getOrElse(0L), long(bytesRead), long(bytesTotal))

  /** The rejected rows kept in the checkpoints (the first 1000). */
  def rejected(checkpoints: Map[String, String]): List[RejectedRow] =
    checkpoints.get(rejects).flatMap(_.fromJson[List[RejectedRow]].toOption).getOrElse(Nil)

  /** The rejected rows as CSV: row,error,data with a header line (RFC 4180 quoting). */
  def csv(rows: List[RejectedRow]): String =
    def field(text: String): String =
      if text.exists(c => c == ',' || c == '"' || c == '\n' || c == '\r') then
        "\"" + text.replace("\"", "\"\"") + "\""
      else text
    ("row,error,data" :: rows.map(r => s"${r.row},${field(r.error)},${field(r.data)}"))
      .mkString("", "\r\n", "\r\n")
