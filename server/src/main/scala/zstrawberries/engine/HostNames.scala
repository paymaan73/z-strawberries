// Which host a call goes to, and how a failed call failed: what the circuit breakers
// (Circuits) learn from the HTTP side effects of jobs. Pure.
package zstrawberries.engine

import zstrawberries.model.FailureKind

/** An HTTP answer that was not 2xx. Handlers that use their own HTTP client may fail with
  * it too, so the circuit breakers see the status. `body` and `headers` (names in lowercase)
  * are the answer's, when known: a webhook reads the app's failure from them. */
final class HttpStatusError(val status: Int, message: String, val body: String = "",
    val headers: Map[String, String] = Map.empty) extends RuntimeException(message)

object HostNames:
  private val url  = "(?i)\\bhttps?://([^/\\s?#]+)".r
  private val name = "[a-z0-9]([a-z0-9-]{0,62})(\\.[a-z0-9]([a-z0-9-]{0,62}))*".r

  /** The prefix of a circuit that is keyed by a service instead of a host. */
  val servicePrefix = "service:"

  private val serviceName = "[a-z0-9][a-z0-9._-]{0,62}".r

  /** The circuit key of a service ("service:urmcore"), if `name` is a usable service name:
    * letters, digits, ".", "_" and "-", at most 63 characters, compared in lowercase. */
  def service(name: String): Option[String] =
    val n = name.trim.toLowerCase.stripPrefix(servicePrefix)
    Option.when(serviceName.matches(n))(servicePrefix + n)

  def isService(key: String): Boolean = key.startsWith(servicePrefix)

  /** A host name in lowercase, without port or user, if `text` is one; or a service key
    * ("service:urmcore"), which names a circuit like a host does. */
  def normal(text: String): Option[String] =
    if text.trim.toLowerCase.startsWith(servicePrefix) then service(text)
    else host(text)

  private def host(text: String): Option[String] =
    val host = text.trim.toLowerCase.reverse.takeWhile(_ != '@').reverse
      .replaceAll(":[0-9]*$", "").stripSuffix(".")
    Option.when(host.length <= 253 && name.matches(host))(host)

  /** The host of the first http:// or https:// URL in `text` (a side effect's name, like
    * "POST https://api.stripe.com/v1/charges"). */
  def inText(text: String): Option[String] =
    url.findFirstMatchIn(text).flatMap(m => host(m.group(1)))

  /** How a call failed, from its error (and the errors that caused it). */
  def classify(error: Throwable): FailureKind =
    causes(error).iterator.map(kindOf).collectFirst { case Some(k) => k }
      .getOrElse(FailureKind.Other)

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10).toList

  private def kindOf(e: Throwable): Option[FailureKind] =
    val cls = e.getClass.getName
    e match
      // What an app said in the failure format (a pull worker's fail call, a webhook's JSON
      // answer): a permanent failure (retry: false) is the caller's, like a 4xx; any other is
      // the service's. Against a host a webhook's answer does not count (JobContext.track).
      case a: AppError =>
        Some(if a.failure.retry then FailureKind.ServerError else FailureKind.ClientError)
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
