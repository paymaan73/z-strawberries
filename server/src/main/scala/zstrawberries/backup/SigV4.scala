// AWS Signature Version 4 for S3 requests, the signing every S3-compatible store accepts.
// See https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
package zstrawberries.backup

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

object SigV4:
  val emptySha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

  /** The Authorization header for a request. `headers` are the headers to sign (host,
    * x-amz-date, x-amz-content-sha256 and any x-amz-* ones), `amzDate` is yyyyMMdd'T'HHmmss'Z'. */
  def authorization(
      method: String,
      path: String,                  // already encoded, e.g. /bucket/a/b.log
      query: List[(String, String)], // not encoded
      headers: Map[String, String],
      payloadSha256: String,
      amzDate: String,
      region: String,
      accessKey: String,
      secretKey: String
  ): String =
    val date  = amzDate.take(8)
    val scope = s"$date/$region/s3/aws4_request"
    val lower =
      headers.map((k, v) => k.toLowerCase -> v.trim.replaceAll(" +", " ")).toList.sortBy(_._1)
    val signed = lower.map(_._1).mkString(";")
    val canonical = List(
      method,
      path,
      canonicalQuery(query),
      lower.map((k, v) => s"$k:$v\n").mkString,
      signed,
      payloadSha256
    ).mkString("\n")
    val toSign = s"AWS4-HMAC-SHA256\n$amzDate\n$scope\n${hex(sha256(canonical.getBytes(UTF_8)))}"
    val key = List(date, region, "s3", "aws4_request")
      .foldLeft(s"AWS4$secretKey".getBytes(UTF_8))((k, part) => hmac(k, part))
    val signature = hex(hmac(key, toSign))
    s"AWS4-HMAC-SHA256 Credential=$accessKey/$scope, SignedHeaders=$signed, Signature=$signature"

  def canonicalQuery(query: List[(String, String)]): String =
    query.map((k, v) => encode(k) -> encode(v)).sorted.map((k, v) => s"$k=$v").mkString("&")

  /** URI encoding as SigV4 wants it: everything but A-Z a-z 0-9 - . _ ~ (and / in paths). */
  def encode(text: String, keepSlash: Boolean = false): String =
    val out = StringBuilder()
    text.getBytes(UTF_8).foreach { b =>
      val c = (b & 0xff).toChar
      if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
        c == '-' || c == '.' || c == '_' || c == '~' || (keepSlash && c == '/')
      then out += c
      else out ++= f"%%${b & 0xff}%02X"
    }
    out.result()

  def sha256(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)

  def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  private def hmac(key: Array[Byte], text: String): Array[Byte] =
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(SecretKeySpec(key, "HmacSHA256"))
    mac.doFinal(text.getBytes(UTF_8))
