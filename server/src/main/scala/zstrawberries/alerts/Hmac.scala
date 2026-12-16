// HMAC-SHA256 signatures: the webhook channel signs what it sends, and the Slack app checks
// what Slack sends (its signing secret). Compared in constant time.
package zstrawberries.alerts

import java.nio.charset.StandardCharsets.UTF_8
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

object Hmac:
  def sha256Hex(key: String, text: String): String =
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(SecretKeySpec(key.getBytes(UTF_8), "HmacSHA256"))
    mac.doFinal(text.getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString

  def same(a: String, b: String): Boolean =
    java.security.MessageDigest.isEqual(a.getBytes(UTF_8), b.getBytes(UTF_8))

  /** The webhook signature: over "<timestamp>.<body>", so an old body can not be replayed
    * with a new time. Sent as X-ZS-Signature: sha256=<hex>. */
  def webhook(secret: String, timestamp: Long, body: String): String =
    "sha256=" + sha256Hex(secret, s"$timestamp.$body")
