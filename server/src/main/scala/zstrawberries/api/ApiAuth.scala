// API keys. With no keys configured the API is open, which is fine on a laptop. With keys,
// every API, /events and /metrics request must carry one of them, either as
// "Authorization: Bearer KEY" or in the zs_api_key cookie that the dashboard sets at sign-in.
// The docs, the dashboard files and the demo's /fake routes stay public.
package zstrawberries.api

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import zio.*
import zio.http.*

object ApiAuth:
  val cookieName = "zs_api_key"

  def protect[R](keys: Set[String])(routes: Routes[R, Response]): Routes[R, Response] =
    if keys.isEmpty then routes
    else routes.transform { handle =>
      Handler.fromFunctionHandler[Request] { req =>
        if presented(req).exists(key => matches(keys, key)) then handle
        else Handler.succeed(unauthorized)
      }
    }

  // The key from the Authorization header, or else from the dashboard's cookie.
  private def presented(req: Request): Option[String] =
    val bearer = req.rawHeader("Authorization").collect {
      case value if value.regionMatches(true, 0, "Bearer ", 0, 7) => value.drop(7).trim
    }
    bearer.orElse(cookie(req))

  private def cookie(req: Request): Option[String] =
    req.rawHeader("Cookie").toList
      .flatMap(_.split(';').map(_.trim))
      .collectFirst { case c if c.startsWith(s"$cookieName=") => c.drop(cookieName.length + 1) }
      .map(value => URLDecoder.decode(value, UTF_8))

  // Compares against every key in constant time, so the answer time does not leak a key.
  private def matches(keys: Set[String], key: String): Boolean =
    val sent = key.getBytes(UTF_8)
    keys.foldLeft(false)((found, k) => MessageDigest.isEqual(k.getBytes(UTF_8), sent) || found)

  private val unauthorized: Response =
    Response.json("""{"message":"missing or invalid API key"}""")
      .status(Status.Unauthorized)
      .addHeader("WWW-Authenticate", "Bearer")
