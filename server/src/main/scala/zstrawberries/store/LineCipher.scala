// Encryption at rest of log lines (docs/encryption.md). Every line the log store writes (a
// segment line, a snapshot line, a Raft batch) holds one change as JSON, with the job's
// payload, its saved steps and its errors. With encryption on, a line is written as
//
//   enc1:<key id>:<base64 of 12-byte IV + AES-256-GCM ciphertext + 16-byte tag>
//
// The key id is also bound into the tag (as associated data), so a line can not be passed
// off as one of another key. Plain JSON lines start with '{' or '[', so old plain lines and
// new encrypted lines can be mixed in one file: turning encryption on for an existing data
// dir needs no migration, and old keys stay usable for reading after a rotation.
package zstrawberries.store

import java.nio.charset.StandardCharsets.UTF_8
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec

/** Why an encrypted line could not be read. Messages never contain key material. */
enum OpenError:
  case UnknownKey(keyId: String) // the key id is not configured
  case Damaged(keyId: String)    // wrong key for that id, or the line was changed or cut off

  def message: String = this match
    case UnknownKey(id) =>
      s"a line is encrypted with key '$id', which is not configured " +
        "(add it to ZSTRAWBERRIES_ENCRYPTION_KEYS or the keys file; old keys must stay for reading)"
    case Damaged(id) =>
      s"a line encrypted with key '$id' could not be decrypted: the key with that id is not " +
        "the one it was written with, or the file is damaged"

/** Encrypts lines for writing (when `writes`) and reads both plain and encrypted lines. */
final class LineCipher private (keys: Option[KeyProvider], val writes: Boolean):
  import LineCipher.*

  /** The key id new lines get, when encryption is on. */
  def activeKeyId: Option[String] = if writes then keys.map(_.activeKeyId) else None

  /** True when lines can be decrypted at all (some key is configured). */
  def canRead: Boolean = keys.isDefined

  /** The line as it goes to disk: encrypted when on, unchanged when off. */
  def seal(plain: String): String = if writes then sealWith(keys.get, plain) else plain

  /** Encrypts even when writing is off (when a caller decides by itself, e.g. by the cluster
    * version). Needs a configured key. */
  def sealAlways(plain: String): String =
    sealWith(keys.getOrElse(throw IllegalStateException("no encryption key configured")), plain)

  /** The plain text of a line; plain lines come back unchanged. */
  def open(line: String): Either[OpenError, String] =
    if !isSealed(line) then Right(line)
    else
      val rest  = line.substring(prefix.length)
      val colon = rest.indexOf(':')
      val id    = if colon < 0 then rest else rest.substring(0, colon)
      // No colon: the line was cut off inside the key id (a crash), not an unknown key.
      val key = if colon < 0 then Left(OpenError.Damaged(id))
      else keys.flatMap(_.key(id)).toRight(OpenError.UnknownKey(id))
      key.flatMap { key =>
        try
          val bytes = Base64.getDecoder.decode(rest.substring(colon + 1))
          if bytes.length < ivBytes + tagBytes then Left(OpenError.Damaged(id))
          else
            val c = ciphers.get
            c.init(Cipher.DECRYPT_MODE, key, GCMParameterSpec(tagBytes * 8, bytes, 0, ivBytes))
            c.updateAAD(aad(id))
            Right(String(c.doFinal(bytes, ivBytes, bytes.length - ivBytes), UTF_8))
        catch case _: Exception => Left(OpenError.Damaged(id))
      }

  private def sealWith(provider: KeyProvider, plain: String): String =
    val id = provider.activeKeyId
    val key =
      provider.key(id).getOrElse(throw IllegalStateException(s"active key '$id' is missing"))
    val iv = new Array[Byte](ivBytes)
    random.nextBytes(iv)
    val c = ciphers.get
    c.init(Cipher.ENCRYPT_MODE, key, GCMParameterSpec(tagBytes * 8, iv))
    c.updateAAD(aad(id))
    val sealedBytes = c.doFinal(plain.getBytes(UTF_8))
    val out         = new Array[Byte](ivBytes + sealedBytes.length)
    System.arraycopy(iv, 0, out, 0, ivBytes)
    System.arraycopy(sealedBytes, 0, out, ivBytes, sealedBytes.length)
    prefix + id + ":" + Base64.getEncoder.encodeToString(out)

object LineCipher:
  val prefix           = "enc1:"
  private val ivBytes  = 12
  private val tagBytes = 16
  private val random   = SecureRandom()
  // A Cipher is not thread safe and costly to look up: one per thread.
  private val ciphers = ThreadLocal.withInitial(() => Cipher.getInstance("AES/GCM/NoPadding"))

  private def aad(keyId: String): Array[Byte] = s"z-strawberries/at-rest/1/$keyId".getBytes(UTF_8)

  def isSealed(line: String): Boolean = line.startsWith(prefix)

  /** No encryption and no keys: every line is plain; an encrypted line is an error. */
  val off: LineCipher = new LineCipher(None, writes = false)

  /** Reads with `keys`; encrypts new lines only when `write` is true. With write off and keys
    * set, old encrypted lines stay readable while new ones are plain (turning it off). */
  def apply(keys: Option[KeyProvider], write: Boolean): LineCipher =
    require(!write || keys.isDefined, "encryption needs a key")
    new LineCipher(keys, write)
