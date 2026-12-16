// Slack signs every request with the app's signing secret:
//   X-Slack-Signature: v0=hex(HMAC-SHA256(secret, "v0:" + X-Slack-Request-Timestamp + ":" + body))
// A request with a wrong signature, or older than five minutes (a replay), is refused.
package zstrawberries.slack

import zstrawberries.alerts.Hmac

object SlackSignature:
  def sign(secret: String, timestamp: String, body: String): String =
    "v0=" + Hmac.sha256Hex(secret, s"v0:$timestamp:$body")

  /** None when the request is genuine, else why not. `now` in epoch seconds. */
  def check(secret: String, timestamp: Option[String], signature: Option[String], body: String,
      now: Long, maxSkew: Long = 300): Option[String] =
    (timestamp.flatMap(_.trim.toLongOption), signature.map(_.trim)) match
      case (None, _) => Some("no X-Slack-Request-Timestamp")
      case (_, None) => Some("no X-Slack-Signature")
      case (Some(ts), _) if math.abs(now - ts) > maxSkew => Some("the request is too old")
      case (Some(ts), Some(sig)) =>
        if Hmac.same(sign(secret, ts.toString, body), sig) then None
        else Some("the signature does not match")
