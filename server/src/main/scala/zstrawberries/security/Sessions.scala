// Dashboard sessions after an SSO login. The session lives in the zs_session cookie, sealed
// with AES-256-GCM (encrypted and authenticated), so any cluster node that has the same
// secret reads it and nobody can read or change it. The cookie is HttpOnly, SameSite=Lax and
// Secure when the server is reached over https. Its CSRF token, an HMAC of the session id,
// is in the zs_csrf cookie, which the dashboard reads and sends back as X-CSRF-Token.
package zstrawberries.security

import java.nio.file.{Files, Paths}
import java.nio.file.attribute.PosixFilePermissions
import zio.*
import zio.http.*
import zio.json.*

final case class Session(
    id: String,
    email: String,
    name: String,
    groups: List[String],
    issuedAt: Long,
    expiresAt: Long
) derives JsonCodec

/** What the login keeps between the redirect to the provider and the callback. */
final case class LoginState(
    state: String,
    nonce: String,
    verifier: String,
    returnTo: String,
    expiresAt: Long
) derives JsonCodec

final class Sessions(secret: Array[Byte], val hours: Int, secure: Boolean):
  import Sessions.*
  private val sealKey = Crypto.derive(secret, "z-strawberries session seal")
  private val macKey  = Crypto.derive(secret, "z-strawberries session csrf")

  def seal(s: Session): String = Crypto.seal(sealKey, sessionCookie, s.toJson)

  def open(value: String, now: Long): Option[Session] =
    Crypto.open(sealKey, sessionCookie, value).flatMap(_.fromJson[Session].toOption)
      .filter(_.expiresAt > now)

  def sealLogin(l: LoginState): String = Crypto.seal(sealKey, loginCookie, l.toJson)

  def openLogin(value: String, now: Long): Option[LoginState] =
    Crypto.open(sealKey, loginCookie, value).flatMap(_.fromJson[LoginState].toOption)
      .filter(_.expiresAt > now)

  def csrfFor(sessionId: String): String =
    Crypto.base64Url(Crypto.hmac(macKey, s"csrf:$sessionId"))

  def newSession(email: String, name: String, groups: List[String], now: Long): Session =
    Session(Crypto.randomToken(18), email, name, groups, now, now + hours * 3600000L)

  /** The cookies that start a session. */
  def start(s: Session): List[Cookie.Response] =
    val age = Duration.fromMillis(s.expiresAt - s.issuedAt)
    List(
      cookie(sessionCookie, seal(s), age, httpOnly = true),
      cookie(csrfCookie, csrfFor(s.id), age, httpOnly = false))

  /** The cookies that end it (and a login in progress). */
  def end: List[Cookie.Response] =
    List(sessionCookie, csrfCookie).map(n => cookie(n, "", Duration.Zero, n == sessionCookie)) :+
      loginCookieFor("", Duration.Zero)

  def loginCookieFor(value: String, age: Duration): Cookie.Response =
    Cookie.Response(loginCookie, value, path = Some(Path.root / "auth"), isSecure = secure,
      isHttpOnly = true, maxAge = Some(age), sameSite = Some(Cookie.SameSite.Lax))

  private def cookie(name: String, value: String, age: Duration, httpOnly: Boolean) =
    Cookie.Response(name, value, path = Some(Path.root), isSecure = secure,
      isHttpOnly = httpOnly, maxAge = Some(age), sameSite = Some(Cookie.SameSite.Lax))

object Sessions:
  val sessionCookie = "zs_session"
  val csrfCookie    = "zs_csrf"
  val loginCookie   = "zs_login"
  val csrfHeader    = "X-CSRF-Token"

  /** A cookie's value from a request. */
  def cookie(req: Request, name: String): Option[String] =
    req.rawHeader("Cookie").toList
      .flatMap(_.split(';').map(_.trim))
      .collectFirst { case c if c.startsWith(s"$name=") => c.drop(name.length + 1) }
      .filter(_.nonEmpty)

  /** The secret from the configuration, or else one kept in <data dir>/security/session.key
    * (made on the first start, readable by this user only). A cluster needs the same secret
    * on every node, so there it must be configured. */
  def secret(configured: Option[Array[Byte]], dataDir: String,
      cipher: zstrawberries.store.LineCipher = zstrawberries.store.LineCipher.off)
      : Task[Array[Byte]] =
    configured match
      case Some(s) => ZIO.succeed(s)
      case None =>
        ZIO.attemptBlocking {
          val file = Paths.get(dataDir, "security", "session.key")
          if !Files.exists(file) then
            Files.createDirectories(file.getParent)
            // Encrypted with the active key when encryption at rest is on.
            Files.writeString(file, cipher.seal(Crypto.randomToken(48)))
            try Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"))
            catch case _: UnsupportedOperationException => ()
          cipher.open(Files.readString(file).trim)
            .fold(e => throw IllegalStateException(s"$file: ${e.message}"), identity)
            .trim.getBytes(java.nio.charset.StandardCharsets.UTF_8)
        }
