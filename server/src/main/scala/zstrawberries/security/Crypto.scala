// The small set of crypto the access control needs, on the JDK only: random tokens, SHA-256,
// HMAC, constant-time comparison and AES-256-GCM sealed values (for session cookies).
package zstrawberries.security

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{MessageDigest, SecureRandom}
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

object Crypto:
  private val random = SecureRandom()
  private val b64url = Base64.getUrlEncoder.withoutPadding
  private val b64urlDecoder = Base64.getUrlDecoder

  def randomBytes(n: Int): Array[Byte] =
    val bytes = new Array[Byte](n)
    random.nextBytes(bytes)
    bytes

  /** n random bytes as URL-safe Base64 (no padding). */
  def randomToken(n: Int = 32): String = b64url.encodeToString(randomBytes(n))

  def randomHex(n: Int): String = hex(randomBytes(n))

  def base64Url(bytes: Array[Byte]): String = b64url.encodeToString(bytes)

  def fromBase64Url(text: String): Option[Array[Byte]] =
    try Some(b64urlDecoder.decode(text)) catch case _: IllegalArgumentException => None

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  def sha256(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)

  def sha256Hex(text: String): String = hex(sha256(text.getBytes(UTF_8)))

  def hmac(key: Array[Byte], data: String): Array[Byte] =
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(SecretKeySpec(key, "HmacSHA256"))
    mac.doFinal(data.getBytes(UTF_8))

  /** Equal or not, in a time that does not depend on where they differ. */
  def same(a: String, b: String): Boolean =
    MessageDigest.isEqual(a.getBytes(UTF_8), b.getBytes(UTF_8))

  /** Encrypts and authenticates `plain`; `context` binds it to one use (a cookie's name), so
    * a value sealed for one purpose can not be replayed as another. */
  def seal(key: Array[Byte], context: String, plain: String): String =
    val iv     = randomBytes(12)
    val cipher = Cipher.getInstance("AES/GCM/NoPadding")
    cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(128, iv))
    cipher.updateAAD(context.getBytes(UTF_8))
    base64Url(iv ++ cipher.doFinal(plain.getBytes(UTF_8)))

  /** The plain text of a sealed value, or None when it was changed, sealed with another key
    * or for another context. */
  def open(key: Array[Byte], context: String, value: String): Option[String] =
    fromBase64Url(value).filter(_.length > 12 + 16).flatMap { bytes =>
      try
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"),
          GCMParameterSpec(128, bytes.take(12)))
        cipher.updateAAD(context.getBytes(UTF_8))
        Some(String(cipher.doFinal(bytes.drop(12)), UTF_8))
      catch case _: java.security.GeneralSecurityException => None
    }

  /** A 32-byte key for one purpose, derived from a secret. */
  def derive(secret: Array[Byte], purpose: String): Array[Byte] = hmac(secret, purpose)
