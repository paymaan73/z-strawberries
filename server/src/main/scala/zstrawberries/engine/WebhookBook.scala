// The secrets that sign a project's webhook calls (docs/rails.md, "Webhook v2"), kept in the
// project's own log (WebhookChanged entries, from cluster version 11), so they are encrypted
// at rest with the rest of the log when encryption is on (docs/encryption.md). A project
// holds at most two: while a secret is rotated, every call carries a signature with each, so
// the app can move from the old one to the new one without a gap. No answer shows a secret
// in full except the one that creates it.
package zstrawberries.engine

import zio.json.*
import zstrawberries.alerts.Hmac
import zstrawberries.model.*

final case class WebhookSecret(id: String, secret: String, createdAt: Long) derives JsonCodec

enum WebhookChange derives JsonCodec:
  case SecretAdded(secret: WebhookSecret)
  case SecretRemoved(id: String, at: Long)

final case class WebhookBook(secrets: List[WebhookSecret] = Nil):
  /** The active secrets, newest first. */
  def active: List[WebhookSecret] = secrets.sortBy(s => (-s.createdAt, s.id))

  def applied(change: WebhookChange): WebhookBook = change match
    case WebhookChange.SecretAdded(s) =>
      WebhookBook((s :: secrets.filterNot(_.id == s.id)).sortBy(x => (-x.createdAt, x.id))
        .take(WebhookBook.max))
    case WebhookChange.SecretRemoved(id, _) => WebhookBook(secrets.filterNot(_.id == id))

  def changes: Iterator[WebhookChange] = secrets.iterator.map(WebhookChange.SecretAdded(_))

object WebhookBook:
  /** Secrets a project holds at most: the current one and the next. */
  val max = 2

  /** The shortest secret accepted. */
  val minLength = 16

  def info(s: WebhookSecret, primary: Boolean): WebhookSecretInfo =
    WebhookSecretInfo(s.id, s.secret.takeRight(4), s.createdAt, primary)

/** The headers of a webhook call (docs/rails.md, "Request"). */
object WebhookSigning:
  val signatureHeader = "X-ZS-Signature"
  val timestampHeader = "X-ZS-Timestamp"

  /** "v1=<hex>" per secret, newest first, joined with commas: HMAC-SHA256 of
    * "<timestamp>.<raw body>". */
  def signature(secrets: List[String], timestamp: Long, body: String): String =
    secrets.map(s => "v1=" + Hmac.sha256Hex(s, s"$timestamp.$body")).mkString(",")

  /** Every header of one call. No secret: no X-ZS-Signature (as before 0.15). */
  def headers(version: String, jobId: String, attempt: Int, project: String, timestamp: Long,
      body: String, secrets: List[String]): List[(String, String)] =
    List(
      "Content-Type" -> ZioHttpCalls.json,
      "User-Agent" -> s"z-strawberries/$version",
      "X-ZS-Job-Id" -> jobId,
      "X-ZS-Attempt" -> attempt.toString,
      "X-ZS-Project" -> project,
      timestampHeader -> timestamp.toString) ++
      Option.when(secrets.nonEmpty)(signatureHeader -> signature(secrets, timestamp, body))

  /** True when `header` carries a valid v1 signature of the body for any of `secrets`, and
    * the timestamp is at most `toleranceSeconds` old (what a receiver checks). */
  def verify(header: String, secrets: List[String], timestamp: Long, body: String,
      nowSeconds: Long, toleranceSeconds: Long = 300): Boolean =
    val sent = header.split(',').toList.map(_.trim).collect {
      case v if v.startsWith("v1=") => v.drop(3)
    }
    math.abs(nowSeconds - timestamp) <= toleranceSeconds &&
      secrets.exists(s => sent.exists(g => Hmac.same(g, Hmac.sha256Hex(s, s"$timestamp.$body"))))
