// Which host a call goes to, and how a failed call failed: what the circuit breakers
// (Circuits) learn from the HTTP side effects of jobs. Pure.
package zstrawberries.engine

import zstrawberries.model.FailureKind

/** An HTTP answer that was not 2xx. Handlers that use their own HTTP client may fail with
  * it too, so the circuit breakers see the status. */
final class HttpStatusError(val status: Int, message: String) extends RuntimeException(message)

object HostNames:
  private val url  = "(?i)\\bhttps?://([^/\\s?#]+)".r
  private val name = "[a-z0-9]([a-z0-9-]{0,62})(\\.[a-z0-9]([a-z0-9-]{0,62}))*".r

  /** A host name in lowercase, without port or user, if `text` is one. */
  def normal(text: String): Option[String] =
    val host = text.trim.toLowerCase.reverse.takeWhile(_ != '@').reverse
      .replaceAll(":[0-9]*$", "").stripSuffix(".")
    Option.when(host.length <= 253 && name.matches(host))(host)

  /** The host of the first http:// or https:// URL in `text` (a side effect's name, like
    * "POST https://api.stripe.com/v1/charges"). */
  def inText(text: String): Option[String] =
    url.findFirstMatchIn(text).flatMap(m => normal(m.group(1)))

  /** How a call failed, from its error (and the errors that caused it). */
  def classify(error: Throwable): FailureKind =
    causes(error).iterator.map(kindOf).collectFirst { case Some(k) => k }
      .getOrElse(FailureKind.Other)

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10).toList

  private def kindOf(e: Throwable): Option[FailureKind] =
    val cls = e.getClass.getName
    e match
      case h: HttpStatusError =>
        Some(
          if h.status == 429 then FailureKind.TooManyRequests
          else if h.status >= 500 then FailureKind.ServerError
          else if h.status >= 400 then FailureKind.ClientError
          else FailureKind.Other)
      case _: java.util.concurrent.TimeoutException | _: java.net.SocketTimeoutException =>
        Some(FailureKind.Timeout)
      case _: java.net.http.HttpTimeoutException => Some(FailureKind.Timeout)
      case _ if cls.contains("Timeout")          => Some(FailureKind.Timeout)
      case _: java.net.ConnectException | _: java.net.UnknownHostException |
          _: java.net.NoRouteToHostException | _: java.net.PortUnreachableException |
          _: java.nio.channels.ClosedChannelException | _: javax.net.ssl.SSLException =>
        Some(FailureKind.Connection)
      case _: java.io.IOException if cls.startsWith("java.net.") || cls.startsWith("io.netty.") =>
        Some(FailureKind.Connection)
      case _ if cls.contains("Connect") || cls.contains("ChannelClosed") =>
        Some(FailureKind.Connection)
      case _ => None
