// The audit log's hash chain. Every record's hash covers its own fields and the hash of the
// record before it, so changing, removing or reordering one record breaks every hash after
// it. Old records dropped by retention leave an anchor: the hash of the last dropped one.
// A rewrite of the whole chain is only visible against a head hash kept somewhere else, so
// operators export `head` (GET /audit/verify) to their own systems from time to time.
package zstrawberries.security

import zio.json.*
import zio.json.ast.Json
import zstrawberries.model.{AuditRecord, AuditVerification}

object AuditChain:
  /** The hash before the very first record. */
  val genesis: String = "0" * 64

  /** The hash of a record: SHA-256 over the previous hash and its fields in a fixed order. */
  def hashOf(r: AuditRecord, prev: String): String =
    val fields = Json.Arr(
      Json.Num(r.seq), Json.Num(r.at), Json.Str(r.actor), Json.Str(r.actorKind),
      Json.Str(r.role), Json.Str(r.action), Json.Str(r.method), Json.Str(r.path),
      Json.Str(r.target), Json.Str(r.project), Json.Str(r.result), Json.Num(r.status),
      Json.Str(r.ip), Json.Str(r.requestId), Json.Str(r.node), Json.Str(r.detail))
    Crypto.sha256Hex(prev + "|" + fields.toJson)

  /** The record linked after `prev`, with its sequence number. */
  def link(r: AuditRecord, seq: Long, prev: String): AuditRecord =
    val numbered = r.copy(seq = seq, prevHash = prev, hash = "")
    numbered.copy(hash = hashOf(numbered, prev))

  /** Why `r` does not follow `prev`, if it does not. */
  def problemWith(r: AuditRecord, prev: String, seq: Long): Option[String] =
    if r.seq != seq then Some(s"record ${r.seq}: expected sequence number $seq")
    else if r.prevHash != prev then Some(s"record ${r.seq}: its previous hash does not match")
    else if r.hash != hashOf(r, prev) then Some(s"record ${r.seq}: its hash does not match " +
      "its contents (changed after it was written)")
    else None

  /** Checks a run of records that starts after `anchor`. */
  def verify(records: Seq[AuditRecord], anchor: String): AuditVerification =
    val first = records.headOption.map(_.seq).getOrElse(0L)
    val (problem, head, checked) =
      records.foldLeft((Option.empty[String], anchor, 0L)) {
        case (done @ (Some(_), _, _), _) => done
        case ((None, prev, n), r) =>
          problemWith(r, prev, first + n) match
            case Some(p) => (Some(p), prev, n)
            case None    => (None, r.hash, n + 1)
      }
    AuditVerification(problem.isEmpty, checked, first,
      records.lastOption.map(_.seq).getOrElse(0L), anchor, head, problem)

  /** Verifies a JSON lines export (one AuditRecord per line), the first line's previous
    * hash taken as the anchor. */
  def verifyExport(lines: Iterator[String]): AuditVerification =
    val records = lines.map(_.trim).filter(_.nonEmpty).map(_.fromJson[AuditRecord]).toVector
    records.collectFirst { case Left(e) => e } match
      case Some(e) => AuditVerification(false, 0, 0, 0, "", "", Some(s"unreadable line: $e"))
      case None =>
        val rs = records.collect { case Right(r) => r }
        verify(rs, rs.headOption.map(_.prevHash).getOrElse(genesis))
