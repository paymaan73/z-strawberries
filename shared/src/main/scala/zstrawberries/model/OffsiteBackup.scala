// Off-site backups: copies of the data directory (snapshots and log segments) in an S3
// bucket, made on a schedule or on demand, restored with `z-strawberries backups restore`.
package zstrawberries.model

import zio.json.*
import zio.schema.*

/** One backup in the bucket. `complete` is false while it uploads, or if its upload failed
  * (such leftovers are deleted by the retention). */
final case class OffsiteBackup(
    id: String,      // 20261216T101500Z-3f2a: its time (UTC) and a random tail
    node: String,    // "single", or the cluster node that made it
    createdAt: Long, // epoch millis
    files: Int,
    bytes: Long,
    complete: Boolean
) derives JsonCodec, Schema

/** What GET /backups answers: the settings (never the credentials), the last outcome and
  * the backups this node made, newest first. */
final case class OffsiteStatus(
    enabled: Boolean,
    target: Option[String] = None, // s3://bucket/prefix at host
    everyMinutes: Int = 0,         // 0: only on demand
    keep: Int = 0,
    keepDays: Int = 0,
    encrypted: Boolean = false, // new log lines are encrypted (docs/encryption.md)
    running: Boolean = false,
    lastSuccess: Option[Long] = None,
    lastError: Option[String] = None,
    backups: List[OffsiteBackup] = Nil
) derives JsonCodec, Schema

/** Why POST /backups made no backup: refused (409: not configured, or one is running) or
  * failed (502: the bucket could not be written). */
sealed trait OffsiteFailure:
  def message: String

object OffsiteFailure:
  final case class Refused(message: String) extends OffsiteFailure derives JsonCodec, Schema
  final case class Failed(message: String)  extends OffsiteFailure derives JsonCodec, Schema
