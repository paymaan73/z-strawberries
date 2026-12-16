// Reading and checking a signed JWT (an OpenID Connect ID token) against the provider's JSON
// Web Key Set, with the JDK only. RS256/384/512 and ES256/384 are accepted; "none" and the
// HMAC algorithms never are (a provider's public key must not double as a shared secret).
package zstrawberries.security

import java.math.BigInteger
import java.nio.charset.StandardCharsets.UTF_8
import java.security.{AlgorithmParameters, KeyFactory, PublicKey, Signature}
import java.security.spec.{ECGenParameterSpec, ECParameterSpec, ECPoint, ECPublicKeySpec,
  RSAPublicKeySpec}
import zio.json.*
import zio.json.ast.Json

final case class Jwt(header: Json.Obj, claims: Json.Obj, signed: String, signature: Array[Byte]):
  def alg: String = Jwt.str(header, "alg").getOrElse("")
  def kid: Option[String] = Jwt.str(header, "kid")

object Jwt:
  private val algorithms = Map(
    "RS256" -> "SHA256withRSA", "RS384" -> "SHA384withRSA", "RS512" -> "SHA512withRSA",
    "ES256" -> "SHA256withECDSAinP1363Format", "ES384" -> "SHA384withECDSAinP1363Format")

  def str(o: Json.Obj, name: String): Option[String] = o.get(name).collect { case Json.Str(s) => s }

  def num(o: Json.Obj, name: String): Option[Long] =
    o.get(name).collect { case Json.Num(n) => n.longValue }

  def parse(token: String): Either[String, Jwt] =
    token.split('.') match
      case Array(h, p, s) =>
        def obj(part: String) =
          Crypto.fromBase64Url(part).map(b => String(b, UTF_8)).toRight("not Base64")
            .flatMap(_.fromJson[Json.Obj])
        for
          header <- obj(h).left.map(e => s"unreadable token header: $e")
          claims <- obj(p).left.map(e => s"unreadable token claims: $e")
          sig    <- Crypto.fromBase64Url(s).toRight("unreadable token signature")
        yield Jwt(header, claims, s"$h.$p", sig)
      case _ => Left("not a signed JWT")

  /** Checks the signature with the key the token names (kid) from the key set. */
  def verify(jwt: Jwt, keys: List[Json.Obj]): Either[String, Unit] =
    for
      javaAlg <- algorithms.get(jwt.alg).toRight(s"token algorithm '${jwt.alg}' is not accepted")
      family   = if jwt.alg.startsWith("RS") then "RSA" else "EC"
      usable   = keys.filter(k => str(k, "kty").contains(family) &&
                   str(k, "use").forall(_ == "sig") && str(k, "alg").forall(_ == jwt.alg))
      jwk     <- (jwt.kid match
                   case Some(id) => usable.find(k => str(k, "kid").contains(id))
                   case None     => Option.when(usable.size == 1)(usable.head)
                 ).toRight(s"no signing key '${jwt.kid.getOrElse("")}' in the provider's key set")
      key     <- publicKey(jwk)
      _       <- Either.cond(signatureOk(javaAlg, key, jwt), (),
                   "the token's signature is not valid")
    yield ()

  private def signatureOk(javaAlg: String, key: PublicKey, jwt: Jwt): Boolean =
    try
      val v = Signature.getInstance(javaAlg)
      v.initVerify(key)
      v.update(jwt.signed.getBytes(UTF_8))
      v.verify(jwt.signature)
    catch case _: java.security.GeneralSecurityException => false

  def publicKey(jwk: Json.Obj): Either[String, PublicKey] =
    def big(name: String) =
      str(jwk, name).flatMap(Crypto.fromBase64Url).map(BigInteger(1, _))
        .toRight(s"key without '$name'")
    try
      str(jwk, "kty") match
        case Some("RSA") =>
          for n <- big("n"); e <- big("e")
          yield KeyFactory.getInstance("RSA").generatePublic(RSAPublicKeySpec(n, e))
        case Some("EC") =>
          val curve = str(jwk, "crv") match
            case Some("P-256") => Right("secp256r1")
            case Some("P-384") => Right("secp384r1")
            case other         => Left(s"unsupported curve ${other.getOrElse("")}")
          for
            c <- curve
            x <- big("x")
            y <- big("y")
          yield
            val params = AlgorithmParameters.getInstance("EC")
            params.init(ECGenParameterSpec(c))
            val spec = params.getParameterSpec(classOf[ECParameterSpec])
            KeyFactory.getInstance("EC").generatePublic(ECPublicKeySpec(ECPoint(x, y), spec))
        case other => Left(s"unsupported key type ${other.getOrElse("")}")
    catch case e: java.security.GeneralSecurityException => Left(s"unusable key: ${e.getMessage}")
