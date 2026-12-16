// Where the encryption keys come from (docs/encryption.md). Keys are AES-256 keys (32 bytes,
// written as base64), each with an id. One of them is active: new lines are encrypted with
// it. The others stay for reading lines written before a rotation.
//
//   ZSTRAWBERRIES_ENCRYPTION           on | off (default off): encrypt new lines
//   ZSTRAWBERRIES_ENCRYPTION_KEYS      id:base64,id:base64 (the first is active by default)
//   ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE file with one id:base64 per line (# comments), e.g. a
//                                      mounted Kubernetes secret
//   ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND  a command that prints id:base64 lines, run once at
//                                      start: the hook for a KMS or Vault (it can unwrap data
//                                      keys with `aws kms decrypt`, `vault kv get`, ...)
//   ZSTRAWBERRIES_ENCRYPTION_KEY_ID    the active key id
//
// A key provider of your own (a KMS client) implements KeyProvider and is passed to
// LineCipher; nothing else in the store knows where keys come from.
package zstrawberries.store

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Base64
import javax.crypto.SecretKey
import javax.crypto.spec.SecretKeySpec
import scala.jdk.CollectionConverters.*

/** The keys at hand. `key` must answer every id ever used, or old lines can not be read. */
trait KeyProvider:
  def activeKeyId: String
  def key(id: String): Option[SecretKey]
  def keyIds: List[String]

/** Keys known when the server starts (from the environment, a file or a command). */
final class StaticKeys(keys: Map[String, SecretKey], val activeKeyId: String) extends KeyProvider:
  require(keys.contains(activeKeyId), s"the active key '$activeKeyId' is not among the keys")
  def key(id: String): Option[SecretKey] = keys.get(id)
  def keyIds: List[String]               = keys.keys.toList.sorted
  override def toString: String = s"StaticKeys(${keyIds.mkString(", ")}; active $activeKeyId)"

object EncryptionKeys:
  private val idPattern = "[A-Za-z0-9._-]{1,64}".r

  /** Parses "id:base64" entries in order. Errors name the entry by its id or position, never
    * by its key. */
  def parse(entries: List[String]): Either[String, List[(String, SecretKey)]] =
    val cleaned = entries.map(_.takeWhile(_ != '#').trim).filter(_.nonEmpty)
    cleaned.zipWithIndex.foldLeft[Either[String, List[(String, SecretKey)]]](Right(Nil)) {
      case (Left(e), _) => Left(e)
      case (Right(done), (entry, i)) =>
        entry.split(":", 2) match
          case Array(id, b64) if idPattern.matches(id.trim) =>
            val bytes =
              try Some(Base64.getDecoder.decode(b64.trim))
              catch case _: IllegalArgumentException => None
            bytes match
              case None => Left(s"encryption key '${id.trim}' is not valid base64")
              case Some(b) if b.length != 32 =>
                Left(s"encryption key '${id.trim}' has ${b.length} bytes; AES-256 needs 32 " +
                  "(make one with: openssl rand -base64 32)")
              case Some(b) if done.exists(_._1 == id.trim) =>
                Left(s"encryption key id '${id.trim}' is listed twice")
              case Some(b) => Right(done :+ (id.trim -> SecretKeySpec(b, "AES")))
          case _ =>
            Left(s"encryption key entry ${i + 1} must be ID:BASE64 (id: letters, digits, . _ -)")
    }

  /** Reads the keys and the switch from the environment; LineCipher.off without any key. */
  def fromEnv(env: Map[String, String] = sys.env): Either[String, LineCipher] =
    val on = env.get("ZSTRAWBERRIES_ENCRYPTION").map(_.trim.toLowerCase) match
      case Some("on" | "true" | "yes" | "1")              => Right(true)
      case None | Some("" | "off" | "false" | "no" | "0") => Right(false)
      case Some(other) => Left(s"ZSTRAWBERRIES_ENCRYPTION must be on or off, not '$other'")
    for
      write <- on
      listed = env.get("ZSTRAWBERRIES_ENCRYPTION_KEYS").toList.flatMap(_.split(',').toList)
      fromFile <- env.get("ZSTRAWBERRIES_ENCRYPTION_KEYS_FILE").filter(_.trim.nonEmpty)
        .fold[Either[String, List[String]]](Right(Nil))(readFile)
      fromCmd <- env.get("ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND").filter(_.trim.nonEmpty)
        .fold[Either[String, List[String]]](Right(Nil))(runCommand)
      keys <- parse(listed ++ fromFile ++ fromCmd)
      active = env.get("ZSTRAWBERRIES_ENCRYPTION_KEY_ID").map(_.trim).filter(_.nonEmpty)
        .orElse(keys.headOption.map(_._1))
      _ <- Either.cond(
        !write || keys.nonEmpty,
        (),
        "ZSTRAWBERRIES_ENCRYPTION is on but no key is configured " +
          "(ZSTRAWBERRIES_ENCRYPTION_KEYS, _KEYS_FILE or _KEYS_COMMAND)"
      )
      _ <- active.filter(id => keys.nonEmpty && !keys.exists(_._1 == id))
        .fold[Either[String, Unit]](Right(()))(id =>
          Left(s"ZSTRAWBERRIES_ENCRYPTION_KEY_ID names '$id', which is not a configured key")
        )
    yield
      if keys.isEmpty then LineCipher.off
      else LineCipher(Some(StaticKeys(keys.toMap, active.get)), write)

  private def readFile(path: String): Either[String, List[String]] =
    try Right(Files.readAllLines(Path.of(path.trim), UTF_8).asScala.toList)
    catch
      case e: Exception =>
        Left(s"could not read the encryption keys file $path: ${e.getClass.getSimpleName}")

  // The command's output holds keys, so neither it nor its error output is ever logged.
  private def runCommand(command: String): Either[String, List[String]] =
    try
      val process =
        ProcessBuilder("sh", "-c", command).redirectError(ProcessBuilder.Redirect.DISCARD).start()
      val out  = String(process.getInputStream.readAllBytes(), UTF_8)
      val code = process.waitFor()
      if code == 0 then Right(out.linesIterator.toList)
      else Left(s"ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND exited with code $code")
    catch
      case e: Exception =>
        Left(s"could not run ZSTRAWBERRIES_ENCRYPTION_KEYS_COMMAND: ${e.getClass.getSimpleName}")
