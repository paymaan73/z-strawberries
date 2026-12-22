// Secret redaction for every text the server stores or shows (docs/errors.md, "Redaction"):
// job errors, side effect names, timeline lines, recorded calls, circuit errors, alert
// messages, logs and audit records. A webhook URL like https://app/hook?token=abc must not
// carry its token into any of them. Pure and cheap: a text without "://" and "=" is
// returned as it is.
package zstrawberries.engine

import java.util.regex.Matcher

object Redact:
  /** What a secret is replaced with. */
  val mark = "***"

  /** Query parameter names whose values are secrets: the name contains one of these words
    * (case-insensitive), so client_secret, X-Amz-Signature and auth_token count too. */
  private val secretName =
    "(?i)(token|key|secret|sig|signature|password|pass|auth|credential|api_key|access_token)".r

  // name=value after ?, & or ; (a query string, also outside a full URL).
  private val param = "([?&;])([A-Za-z0-9_.\\-\\[\\]%]+)=([^&;#\\s\"'<>]*)".r

  // scheme://user:password@host (user info in any URL scheme: https, redis, amqp, ...).
  private val userInfo = "([A-Za-z][A-Za-z0-9+.\\-]*://)[^/\\s@?#\"'<>]+@".r

  /** The text with secret query values replaced by *** and URL user info by ***@. */
  def text(value: String): String =
    if value == null || value.isEmpty then value
    else if !value.contains("://") && !value.contains('=') then value
    else
      val noUser = userInfo.replaceAllIn(value, m => Matcher.quoteReplacement(m.group(1) + mark + "@"))
      param.replaceAllIn(noUser, m =>
        val name = m.group(2)
        val keep =
          if secretName.findFirstIn(name).isDefined && m.group(3).nonEmpty then mark
          else m.group(3)
        Matcher.quoteReplacement(s"${m.group(1)}$name=$keep"))

  def option(value: Option[String]): Option[String] = value.map(text)
