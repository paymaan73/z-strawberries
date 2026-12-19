// An OpenID Connect relying party: the authorization code flow with PKCE (S256), for any
// provider with discovery (Google, Okta, Azure AD / Entra ID, Keycloak and others). The ID
// token is checked here: signature against the provider's keys, issuer, audience, expiry and
// the nonce of this login. The provider's documents are fetched once and kept (the keys are
// fetched again when a token names a key we do not have, at most once a minute).
package zstrawberries.security

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json

final case class Discovery(
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
    end_session_endpoint: Option[String] = None,
    token_endpoint_auth_methods_supported: Option[List[String]] = None
) derives JsonCodec

/** Who signed in, from a checked ID token. */
final case class Identity(subject: String, email: String, name: String, groups: List[String])

final class Oidc(config: SsoConfig, client: Client, discovered: Ref[Option[Discovery]],
    keys: Ref[(List[Json.Obj], Long)]):
  import Oidc.*

  def discovery: IO[String, Discovery] =
    discovered.get.flatMap {
      case Some(d) => ZIO.succeed(d)
      case None =>
        for
          text <- fetch(Request.get(s"${config.issuer}/.well-known/openid-configuration"))
          d    <- ZIO.fromEither(text.fromJson[Discovery])
                    .mapError(e => s"unreadable discovery document: $e")
          _    <- ZIO.unless(d.issuer.stripSuffix("/") == config.issuer)(ZIO.fail(
                    s"the provider calls itself '${d.issuer}', not '${config.issuer}'"))
          _    <- discovered.set(Some(d))
        yield d
    }

  /** Where the browser goes to sign in. */
  def authorizeUrl(state: String, nonce: String, verifier: String): IO[String, String] =
    discovery.map { d =>
      val params = List(
        "response_type" -> "code",
        "client_id" -> config.clientId,
        "redirect_uri" -> config.redirectUrl,
        "scope" -> config.scopes,
        "state" -> state,
        "nonce" -> nonce,
        "code_challenge" -> challenge(verifier),
        "code_challenge_method" -> "S256")
      val sep = if d.authorization_endpoint.contains('?') then "&" else "?"
      d.authorization_endpoint + sep + form(params)
    }

  /** The ID token for an authorization code. */
  def exchange(code: String, verifier: String): IO[String, String] =
    for
      d      <- discovery
      basic   = config.clientSecret.isDefined && d.token_endpoint_auth_methods_supported
                  .forall(_.contains("client_secret_basic"))
      fields  = List("grant_type" -> "authorization_code", "code" -> code,
                  "redirect_uri" -> config.redirectUrl, "code_verifier" -> verifier,
                  "client_id" -> config.clientId) ++
                  config.clientSecret.filterNot(_ => basic).map("client_secret" -> _)
      auth    = config.clientSecret.filter(_ => basic).map { s =>
                  val pair = s"${enc(config.clientId)}:${enc(s)}"
                  "Basic " + java.util.Base64.getEncoder.encodeToString(pair.getBytes(UTF_8))
                }
      request = Request.post(d.token_endpoint, Body.fromString(form(fields)))
                  .addHeader("Content-Type", "application/x-www-form-urlencoded")
                  .addHeader("Accept", "application/json")
      request2 = auth.fold(request)(a => request.addHeader("Authorization", a))
      text   <- fetch(request2)
      json   <- ZIO.fromEither(text.fromJson[Json.Obj]).mapError(_ => "unreadable token answer")
      token  <- ZIO.fromOption(Jwt.str(json, "id_token")).orElseFail("no id_token in the answer")
    yield token

  /** The person in a valid ID token of this login. */
  def identify(idToken: String, nonce: String, now: Long): IO[String, Identity] =
    for
      d    <- discovery
      jwt  <- ZIO.fromEither(Jwt.parse(idToken))
      _    <- verified(jwt)
      c     = jwt.claims
      _    <- ZIO.fromEither(checkClaims(c, d.issuer, config.clientId, nonce, now))
      email = Jwt.str(c, config.emailClaim).map(_.trim.toLowerCase).getOrElse("")
      _    <- ZIO.when(email.isEmpty || !email.contains('@'))(
                ZIO.fail(s"the ID token has no email in '${config.emailClaim}'"))
      // Accounts the provider says are unverified are refused; Azure AD sends no such claim.
      _    <- ZIO.when(c.get("email_verified").contains(Json.Bool(false)) ||
                c.get("email_verified").contains(Json.Str("false")))(
                ZIO.fail("the provider has not verified this email address"))
      groups = c.get(config.groupsClaim).toList.flatMap {
                 case Json.Arr(items) => items.toList.collect { case Json.Str(g) => g }
                 case Json.Str(g)     => List(g)
                 case _               => Nil
               }
    yield Identity(Jwt.str(c, "sub").getOrElse(""), email,
      Jwt.str(c, "name").getOrElse(email), groups)

  def logoutUrl: UIO[Option[String]] =
    discovered.get.map(_.flatMap(_.end_session_endpoint))

  // Known keys first; an unknown key id fetches the set again (keys rotate), once a minute.
  private def verified(jwt: Jwt): IO[String, Unit] =
    keys.get.flatMap { (known, fetched) =>
      Jwt.verify(jwt, known) match
        case Right(()) => ZIO.unit
        case Left(problem) =>
          Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS).flatMap { now =>
            if now - fetched < 60000 && known.nonEmpty then ZIO.fail(problem)
            else loadKeys(now).flatMap(fresh => ZIO.fromEither(Jwt.verify(jwt, fresh)))
          }
    }

  private def loadKeys(now: Long): IO[String, List[Json.Obj]] =
    for
      d    <- discovery
      text <- fetch(Request.get(d.jwks_uri))
      set  <- ZIO.fromEither(text.fromJson[Json.Obj]).mapError(_ => "unreadable key set")
      list  = set.get("keys").toList.flatMap {
                case Json.Arr(items) => items.toList.collect { case o: Json.Obj => o }
                case _               => Nil
              }
      _    <- keys.set((list, now))
    yield list

  private def fetch(request: Request): IO[String, String] =
    ZIO.scoped(client.request(request).flatMap(r => r.body.asString.map(r.status -> _)))
      .timeoutFail(new RuntimeException("no answer within 10 s"))(10.seconds)
      .mapError(e => s"could not reach the provider: ${Option(e.getMessage).getOrElse(e.toString)}")
      .flatMap { (status, body) =>
        if status.isSuccess then ZIO.succeed(body)
        else ZIO.fail(s"the provider answered ${status.code} for ${request.url.path.encode}")
      }

object Oidc:
  /** Clock skew allowed between the provider and this server. */
  val skewMillis = 120000L

  def make(config: SsoConfig, client: Client): UIO[Oidc] =
    for
      d <- Ref.make(Option.empty[Discovery])
      k <- Ref.make((List.empty[Json.Obj], 0L))
    yield Oidc(config, client, d, k)

  /** The issuer must be https, except on this machine (tests and local providers). */
  def checkIssuer(issuer: String): Either[String, Unit] =
    val host = URL.decode(issuer).toOption.flatMap(_.host).getOrElse("")
    if issuer.startsWith("https://") then Right(())
    else if issuer.startsWith("http://") && Set("localhost", "127.0.0.1")(host) then Right(())
    else Left(s"ZSTRAWBERRIES_SSO_ISSUER must be an https URL: $issuer")

  def checkClaims(c: Json.Obj, issuer: String, clientId: String, nonce: String, now: Long)
      : Either[String, Unit] =
    val audiences = c.get("aud").toList.flatMap {
      case Json.Str(a)     => List(a)
      case Json.Arr(items) => items.toList.collect { case Json.Str(a) => a }
      case _               => Nil
    }
    if !Jwt.str(c, "iss").contains(issuer) then Left("the token is from another issuer")
    else if !audiences.contains(clientId) then Left("the token is for another client")
    else if audiences.size > 1 && Jwt.str(c, "azp").exists(_ != clientId) then
      Left("the token was issued to another client (azp)")
    else if !Jwt.num(c, "exp").exists(_ * 1000 > now - skewMillis) then Left("the token expired")
    else if Jwt.num(c, "iat").exists(_ * 1000 > now + skewMillis) then
      Left("the token was issued in the future")
    else if !Jwt.str(c, "nonce").exists(Crypto.same(_, nonce)) then
      Left("the token's nonce does not belong to this login")
    else Right(())

  /** The PKCE challenge of a verifier: Base64url(SHA-256(verifier)). */
  def challenge(verifier: String): String =
    Crypto.base64Url(Crypto.sha256(verifier.getBytes(UTF_8)))

  private def enc(s: String) = URLEncoder.encode(s, UTF_8)

  def form(params: List[(String, String)]): String =
    params.map((k, v) => s"${enc(k)}=${enc(v)}").mkString("&")
