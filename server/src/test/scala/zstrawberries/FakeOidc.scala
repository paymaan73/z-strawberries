// A small OpenID Connect provider for the tests, on a local port: discovery, a JWKS with one
// RSA key, an authorize endpoint that answers at once with a code, and a token endpoint that
// checks the client secret and the PKCE verifier and signs an ID token. `misbehave` makes the
// next tokens wrong in one way (another nonce, audience, signer...).
package zstrawberries

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{KeyPairGenerator, Signature}
import java.security.interfaces.RSAPublicKey
import zio.*
import zio.http.*
import zio.json.*
import zio.json.ast.Json
import zstrawberries.security.{Crypto, Oidc}

final case class Misbehave(
    email: String = "ana@example.com",
    groups: List[String] = Nil,
    emailVerified: Option[Boolean] = Some(true),
    nonce: Option[String] = None,     // another nonce than the one asked for
    audience: Option[String] = None,
    expiresIn: Long = 300,
    otherSigner: Boolean = false,     // signed by a key that is not in the key set
    algNone: Boolean = false
)

final class FakeOidc(val port: Int, codes: Ref[Map[String, (String, String, String)]],
    val behave: Ref[Misbehave]):
  val issuer = s"http://127.0.0.1:$port"
  val clientId = "zs-test"
  val clientSecret = "s3cret"
  private val keys  = KeyPairGenerator.getInstance("RSA").tap(_.initialize(2048)).generateKeyPair()
  private val other = KeyPairGenerator.getInstance("RSA").tap(_.initialize(2048)).generateKeyPair()

  extension [A](a: A) private def tap(f: A => Unit): A = { f(a); a }

  private def b64(bytes: Array[Byte]) = Crypto.base64Url(bytes)
  private def unsigned(big: java.math.BigInteger) =
    val b = big.toByteArray
    if b.head == 0 then b.tail else b

  def jwks: Json =
    val pub = keys.getPublic.asInstanceOf[RSAPublicKey]
    Json.Obj("keys" -> Json.Arr(Json.Obj("kty" -> Json.Str("RSA"), "kid" -> Json.Str("k1"),
      "use" -> Json.Str("sig"), "alg" -> Json.Str("RS256"),
      "n" -> Json.Str(b64(unsigned(pub.getModulus))),
      "e" -> Json.Str(b64(unsigned(pub.getPublicExponent))))))

  def token(nonce: String, b: Misbehave): String =
    val now    = java.lang.System.currentTimeMillis / 1000
    val header = Json.Obj("alg" -> Json.Str(if b.algNone then "none" else "RS256"),
      "kid" -> Json.Str("k1"), "typ" -> Json.Str("JWT"))
    val claims = Json.Obj(
      "iss" -> Json.Str(issuer), "sub" -> Json.Str("user-1"),
      "aud" -> Json.Str(b.audience.getOrElse(clientId)),
      "exp" -> Json.Num(now + b.expiresIn), "iat" -> Json.Num(now),
      "nonce" -> Json.Str(b.nonce.getOrElse(nonce)), "email" -> Json.Str(b.email),
      "name" -> Json.Str("Ana"), "groups" -> Json.Arr(b.groups.map(Json.Str(_))*)
    ).merge(b.emailVerified.fold(Json.Obj())(v => Json.Obj("email_verified" -> Json.Bool(v))))
    val signed = s"${b64(header.toJson.getBytes(UTF_8))}.${b64(claims.toJson.getBytes(UTF_8))}"
    if b.algNone then s"$signed."
    else
      val s = Signature.getInstance("SHA256withRSA")
      s.initSign(if b.otherSigner then other.getPrivate else keys.getPrivate)
      s.update(signed.getBytes(UTF_8))
      s"$signed.${b64(s.sign())}"

  private def form(text: String): Map[String, String] =
    text.split('&').toList.flatMap(_.split("=", 2) match
      case Array(k, v) =>
        Some(java.net.URLDecoder.decode(k, UTF_8) -> java.net.URLDecoder.decode(v, UTF_8))
      case _           => None).toMap

  private def error(code: String) =
    Response.json(Json.Obj("error" -> Json.Str(code)).toJson).status(Status.BadRequest)

  val routes: Routes[Any, Response] = Routes(
    Method.GET / ".well-known" / "openid-configuration" -> handler(Response.json(Json.Obj(
      "issuer" -> Json.Str(issuer),
      "authorization_endpoint" -> Json.Str(s"$issuer/authorize"),
      "token_endpoint" -> Json.Str(s"$issuer/token"),
      "jwks_uri" -> Json.Str(s"$issuer/jwks"),
      "end_session_endpoint" -> Json.Str(s"$issuer/logout"),
      "token_endpoint_auth_methods_supported" -> Json.Arr(Json.Str("client_secret_basic"))
    ).toJson)),
    Method.GET / "jwks" -> handler(Response.json(jwks.toJson)),
    Method.GET / "authorize" -> handler { (req: Request) =>
      val q = (n: String) => req.queryParam(n).getOrElse("")
      if q("client_id") != clientId || q("code_challenge_method") != "S256" then
        ZIO.succeed(error("invalid_request"))
      else
        val code = Crypto.randomToken(16)
        codes.update(_ + (code -> (q("nonce"), q("code_challenge"), q("redirect_uri")))).as(
          Response.redirect(
            URL.decode(s"${q("redirect_uri")}?code=$code&state=${q("state")}").toOption.get))
    },
    Method.POST / "token" -> handler { (req: Request) =>
      for
        text  <- req.body.asString.orDie
        f      = form(text)
        basic  = req.rawHeader("Authorization").getOrElse("")
        okAuth = basic == "Basic " + java.util.Base64.getEncoder.encodeToString(
                   s"$clientId:$clientSecret".getBytes(UTF_8))
        found <- codes.modify(m => (m.get(f.getOrElse("code", "")), m - f.getOrElse("code", "")))
        b     <- behave.get
      yield found match
        case _ if !okAuth => error("invalid_client")
        case None         => error("invalid_grant")
        case Some((nonce, challenge, redirect)) =>
          val verifier = f.getOrElse("code_verifier", "")
          if Oidc.challenge(verifier) != challenge then error("invalid_grant")
          else if f.get("redirect_uri").forall(_ != redirect) then error("invalid_grant")
          else Response.json(Json.Obj("id_token" -> Json.Str(token(nonce, b)),
            "access_token" -> Json.Str("at"), "token_type" -> Json.Str("Bearer")).toJson)
    }
  )

object FakeOidc:
  def start: ZIO[Scope & Client, Throwable, FakeOidc] =
    for
      port     <- ClusterSpec.freePort
      codes    <- Ref.make(Map.empty[String, (String, String, String)])
      behave   <- Ref.make(Misbehave())
      provider  = FakeOidc(port, codes, behave)
      _        <- Server.serve(provider.routes).provide(Server.defaultWithPort(port)).forkScoped
      client   <- ZIO.service[Client]
      _        <- ZIO.scoped(client.request(Request.get(s"${provider.issuer}/jwks")))
                    .retry(Schedule.spaced(100.millis) && Schedule.recurs(100))
    yield provider
