// Named API keys. A token is "zsk_<id>_<secret>": the id finds the key, the secret is 32
// random bytes. Only the SHA-256 of the token is stored (a token has 256 bits of entropy, so a
// slow password hash adds nothing), and hashes are compared in constant time.
package zstrawberries.security

import zstrawberries.model.*
import zstrawberries.model.ApiError.*

object ApiKeys:
  val tokenPrefix = "zsk_"

  /** A new token for the key `id`. */
  def newToken(id: String): String = s"$tokenPrefix${id}_${Crypto.randomToken(32)}"

  def newId: String = Crypto.randomHex(6)

  def hashOf(token: String): String = Crypto.sha256Hex(token)

  /** The key id inside a token, if it looks like one of ours. */
  def idOf(token: String): Option[String] =
    if !token.startsWith(tokenPrefix) then None
    else
      val rest = token.drop(tokenPrefix.length)
      val id   = rest.takeWhile(_ != '_')
      Option.when(id.nonEmpty && id.length < rest.length && id.forall(isHex))(id)

  private def isHex(c: Char) = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')

  /** The key a token belongs to, when the token is valid now. */
  def check(state: SecurityState, token: String, now: Long): Option[StoredKey] =
    idOf(token).flatMap(state.keys.get).filter { k =>
      val hash    = hashOf(token)
      val current = Crypto.same(k.hash, hash)
      val old     = k.previousHash.exists(Crypto.same(_, hash)) &&
        k.info.previousValidUntil.exists(_ > now)
      (current || old) && k.info.revokedAt.isEmpty && k.info.expiresAt.forall(_ > now)
    }

  def principal(k: StoredKey): Principal =
    Principal(k.info.id, k.info.name, "key", k.info.grants, expiresAt = k.info.expiresAt)

  def validate(req: NewApiKey, projects: Set[String]): Either[ApiError, Unit] =
    val name = req.name.trim
    if name.isEmpty || name.length > 80 then Left(BadRequest("name must be 1 to 80 characters"))
    else if req.grants.isEmpty then Left(BadRequest("give the key at least one grant"))
    else if req.expiresInDays.exists(d => d < 1 || d > 3650) then
      Left(BadRequest("expiresInDays is 1 to 3650"))
    else grantsValid(req.grants, projects)

  def grantsValid(grants: List[Grant], projects: Set[String]): Either[ApiError, Unit] =
    grants.flatMap(_.project).find(p => !projects.contains(p)) match
      case Some(p) => Left(NotFound(s"no project '$p'"))
      case None    => Right(())

  def create(req: NewApiKey, by: String, now: Long): (StoredKey, String) =
    val id    = newId
    val token = newToken(id)
    val info  = ApiKeyInfo(id, req.name.trim, s"$tokenPrefix$id", req.grants.distinct, now, by,
      expiresAt = req.expiresInDays.map(d => now + d * 86400000L))
    (StoredKey(info, hashOf(token)), token)

  /** A new secret for the same key; the old one stays valid for `grace` seconds. */
  def rotate(k: StoredKey, graceSeconds: Int, now: Long): (StoredKey, String) =
    val token = newToken(k.info.id)
    val keep  = graceSeconds > 0
    val info  = k.info.copy(rotatedAt = Some(now),
      previousValidUntil = Option.when(keep)(now + graceSeconds * 1000L))
    (StoredKey(info, hashOf(token), Option.when(keep)(k.hash)), token)
