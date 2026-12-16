// A small S3 client: put, get, list and delete objects, signed with SigV4. Enough for
// backups, with no SDK to pull in; works with AWS S3, MinIO, Cloudflare R2 and others.
// Requests that fail with a network error or a 5xx answer are tried again (3 times).
package zstrawberries.backup

import java.io.ByteArrayInputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration as JDuration, ZoneOffset, ZonedDateTime}
import java.time.format.DateTimeFormatter
import javax.xml.parsers.DocumentBuilderFactory
import zio.*

/** One object in a listing. */
final case class S3Object(key: String, size: Long)

/** An S3 answer other than 2xx; `code` is S3's error code (NoSuchKey, AccessDenied, ...). */
final class S3Error(val status: Int, val code: String, message: String) extends Exception(message)

final class S3Client(settings: S3Settings, http: HttpClient):
  import S3Client.*

  def put(key: String, file: Path, sha256: String): Task[Unit] =
    call("PUT", key, Nil, sha256, HttpRequest.BodyPublishers.ofFile(file)).unit

  def putBytes(key: String, bytes: Array[Byte]): Task[Unit] =
    call(
      "PUT",
      key,
      Nil,
      SigV4.hex(SigV4.sha256(bytes)),
      HttpRequest.BodyPublishers.ofByteArray(bytes)
    ).unit

  def getBytes(key: String): Task[Array[Byte]] = call("GET", key, Nil).map(_.body)

  /** Downloads an object into `to` (replaced if it exists). */
  def download(key: String, to: Path): Task[Unit] =
    retried(
      ZIO.attemptBlocking {
        val response = http.send(
          request("GET", key, Nil, SigV4.emptySha256, HttpRequest.BodyPublishers.noBody()),
          HttpResponse.BodyHandlers.ofFile(to)
        )
        if response.statusCode / 100 != 2 then
          val text =
            try Files.readString(to, UTF_8)
            catch case _: Exception => ""
          Files.deleteIfExists(to)
          throw errorOf("GET", key, response.statusCode, text)
      },
      s"GET $key"
    )

  def delete(key: String): Task[Unit] = call("DELETE", key, Nil).unit

  /** Every object whose key starts with `prefix`, in key order (all pages). */
  def list(prefix: String): Task[List[S3Object]] =
    def page(token: Option[String], acc: List[S3Object]): Task[List[S3Object]] =
      val query =
        List("list-type" -> "2", "prefix" -> prefix) ++ token.map("continuation-token" -> _)
      call("GET", "", query).flatMap { r =>
        ZIO.attempt(parseList(r.body)).flatMap { (objects, next) =>
          next match
            case Some(t) => page(Some(t), acc ++ objects)
            case None    => ZIO.succeed(acc ++ objects)
        }
      }
    page(None, Nil)

  private final case class Answer(status: Int, body: Array[Byte])

  private def call(
      method: String,
      key: String,
      query: List[(String, String)],
      sha256: String = SigV4.emptySha256,
      body: HttpRequest.BodyPublisher = HttpRequest.BodyPublishers.noBody()
  ): Task[Answer] =
    retried(
      ZIO.attemptBlocking {
        val response = http.send(
          request(method, key, query, sha256, body),
          HttpResponse.BodyHandlers.ofByteArray()
        )
        if response.statusCode / 100 != 2 then
          throw errorOf(method, key, response.statusCode, String(response.body, UTF_8))
        Answer(response.statusCode, response.body)
      },
      s"$method $key"
    )

  private def request(
      method: String,
      key: String,
      query: List[(String, String)],
      sha256: String,
      body: HttpRequest.BodyPublisher
  ): HttpRequest =
    val base = settings.endpoint
    val host = if settings.pathStyle then base.getHost else s"${settings.bucket}.${base.getHost}"
    val port = base.getPort
    val defaultP = if base.getScheme == "https" then 443 else 80
    // The Host header Java sends: the port only when it is not the scheme's default.
    val hostHeader = if port == -1 || port == defaultP then host else s"$host:$port"
    val basePath   = Option(base.getRawPath).getOrElse("").stripSuffix("/")
    val keyPath    = SigV4.encode(key, keepSlash = true)
    val path = basePath + (if settings.pathStyle then s"/${settings.bucket}" else "") +
      (if key.isEmpty then "/" else s"/$keyPath")
    val qs       = SigV4.canonicalQuery(query)
    val portPart = if port == -1 then "" else s":$port"
    val uri =
      URI.create(s"${base.getScheme}://$host$portPart$path" + (if qs.isEmpty then "" else s"?$qs"))
    val amzDate = ZonedDateTime.now(ZoneOffset.UTC).format(amzFormat)
    val signed =
      Map("host" -> hostHeader, "x-amz-date" -> amzDate, "x-amz-content-sha256" -> sha256) ++
        settings.sessionToken.map("x-amz-security-token" -> _)
    val auth = SigV4.authorization(
      method,
      path,
      query,
      signed,
      sha256,
      amzDate,
      settings.region,
      settings.accessKey,
      settings.secretKey
    )
    val builder = HttpRequest.newBuilder(uri).timeout(JDuration.ofMinutes(10))
      .method(method, body).header("Authorization", auth)
    signed.removed("host").foreach((k, v) => builder.header(k, v))
    builder.build()

  private def errorOf(method: String, key: String, status: Int, body: String): S3Error =
    val code    = between(body, "<Code>", "</Code>").getOrElse(status.toString)
    val message = between(body, "<Message>", "</Message>").getOrElse("")
    S3Error(
      status,
      code,
      s"S3 $method ${if key.isEmpty then settings.bucket else key}: $status $code" +
        (if message.isEmpty then "" else s": $message")
    )

object S3Client:
  private val amzFormat = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")

  def make(settings: S3Settings): S3Client =
    S3Client(
      settings,
      HttpClient.newBuilder().connectTimeout(JDuration.ofSeconds(10))
        .version(HttpClient.Version.HTTP_1_1)
        .followRedirects(HttpClient.Redirect.NEVER).build()
    )

  // Network errors and 5xx are worth another try; 4xx (denied, missing) are not.
  private def retried[A](work: Task[A], what: String): Task[A] =
    work.retry(
      Schedule.recurs(3) && Schedule.exponential(500.millis) && Schedule.recurWhile[Throwable] {
        case e: S3Error             => e.status >= 500
        case _: java.io.IOException => true
        case _                      => false
      }
    )

  private def between(text: String, open: String, close: String): Option[String] =
    val i = text.indexOf(open)
    val j = if i < 0 then -1 else text.indexOf(close, i)
    Option.when(i >= 0 && j > i)(text.substring(i + open.length, j))

  /** The objects of one ListObjectsV2 page and the token of the next page. */
  private[backup] def parseList(xml: Array[Byte]): (List[S3Object], Option[String]) =
    val factory = DocumentBuilderFactory.newInstance()
    // No DTDs or external entities: the answer comes from the network.
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true)
    factory.setExpandEntityReferences(false)
    val doc   = factory.newDocumentBuilder().parse(ByteArrayInputStream(xml))
    val items = doc.getElementsByTagName("Contents")
    val objects = (0 until items.getLength).toList.map { i =>
      val e = items.item(i).asInstanceOf[org.w3c.dom.Element]
      def text(tag: String) =
        Option(e.getElementsByTagName(tag).item(0)).map(_.getTextContent).getOrElse("")
      S3Object(text("Key"), text("Size").toLongOption.getOrElse(0L))
    }
    def top(tag: String) = Option(doc.getElementsByTagName(tag).item(0)).map(_.getTextContent.trim)
    val next = if top("IsTruncated").contains("true") then top("NextContinuationToken") else None
    (objects, next)
