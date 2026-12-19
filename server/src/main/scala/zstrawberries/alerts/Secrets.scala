// Channel secrets (webhook URLs with tokens, bot tokens, HMAC keys) never leave the server
// after they are saved: answers show them masked, a change that sends the masked text back
// keeps the stored value, and error texts are cleaned of them before they are logged.
package zstrawberries.alerts

import zstrawberries.model.*

object Secrets:
  val mark = "****"

  /** A secret as people may see it: the URL's scheme and host, or the last 4 characters
    * of a long token, after the mark. */
  def mask(value: String): String =
    val v = value.trim
    val url = "^(https?://[^/?#]+)".r.findFirstMatchIn(v).map(_.group(1))
    url match
      case Some(host) => s"$host/$mark"
      case None       => if v.length >= 16 then mark + v.takeRight(4) else mark

  def isMasked(value: String): Boolean = value.contains(mark)

  /** The channel as answers show it. */
  def masked(c: AlertChannel): AlertChannel =
    c.copy(url = c.url.map(mask), token = c.token.map(mask), secret = c.secret.map(_ => mark))

  /** A changed channel: masked or missing secrets keep what `old` has; "" removes one. */
  def merge(next: AlertChannel, old: Option[AlertChannel]): AlertChannel =
    def keep(n: Option[String], o: Option[String]): Option[String] =
      n match
        case None                    => o
        case Some(v) if isMasked(v)  => o
        case Some(v) if v.trim.isEmpty => None
        case Some(v)                 => Some(v.trim)
    next.copy(
      url = keep(next.url, old.flatMap(_.url)),
      token = keep(next.token, old.flatMap(_.token)),
      secret = keep(next.secret, old.flatMap(_.secret)))

  /** Every secret of a channel, for cleaning texts. */
  def of(c: AlertChannel): List[String] =
    List(c.url, c.token, c.secret).flatten.filter(_.length >= 6)

  /** The text with every secret (and every URL path, which may hold a token) replaced. */
  def redact(text: String, secrets: List[String]): String =
    val plain = secrets.sortBy(-_.length).foldLeft(text)((t, s) => t.replace(s, mark))
    "(https?://[^/\\s\"']+)/[^\\s\"']*".r.replaceAllIn(plain, m =>
      java.util.regex.Matcher.quoteReplacement(s"${m.group(1)}/$mark"))
