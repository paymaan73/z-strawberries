// A small SMTP client for the email channel: plain, STARTTLS or SSL, AUTH PLAIN, one plain
// text message (UTF-8, base64) to a few recipients. No mail library: the protocol needed
// here is a dozen lines of conversation.
package zstrawberries.alerts

import java.io.{BufferedReader, InputStreamReader, OutputStream}
import java.net.{InetSocketAddress, Socket}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import javax.net.ssl.{SSLSocket, SSLSocketFactory}
import zio.*

object Smtp:
  /** Sends one message; fails with the server's answer when a step is refused. */
  def send(cfg: SmtpConfig, to: List[String], subject: String, body: String,
      timeout: Duration): Task[Unit] =
    ZIO.attemptBlockingInterrupt(sendNow(cfg, to, subject, body, timeout.toMillis.toInt))

  private def sendNow(cfg: SmtpConfig, to: List[String], subject: String, body: String,
      timeoutMs: Int): Unit =
    val clean = to.map(_.trim).filter(_.nonEmpty)
    require(clean.nonEmpty, "no recipients")
    clean.foreach(a => require(validAddress(a), s"not an email address: $a"))
    require(validAddress(cfg.from), s"ZSTRAWBERRIES_SMTP_FROM is not an email address")
    val ssl = SSLSocketFactory.getDefault.asInstanceOf[SSLSocketFactory]
    val raw = Socket()
    raw.connect(InetSocketAddress(cfg.host, cfg.port), timeoutMs)
    raw.setSoTimeout(timeoutMs)
    var socket: Socket =
      if cfg.tls == "ssl" then
        val s = ssl.createSocket(raw, cfg.host, cfg.port, true).asInstanceOf[SSLSocket]
        s.startHandshake(); s
      else raw
    try
      var conv = Conversation(socket)
      conv.expect(220)
      val hello = conv.command("EHLO z-strawberries", List(250))
      if cfg.tls == "starttls" then
        require(hello.exists(_.toUpperCase.contains("STARTTLS")),
          "the SMTP server does not offer STARTTLS (set ZSTRAWBERRIES_SMTP_TLS)")
        conv.command("STARTTLS", List(220))
        val s = ssl.createSocket(socket, cfg.host, cfg.port, true).asInstanceOf[SSLSocket]
        s.startHandshake()
        socket = s
        conv = Conversation(socket)
        conv.command("EHLO z-strawberries", List(250))
      for user <- cfg.user do
        val token = Base64.getEncoder.encodeToString(
          s"\u0000$user\u0000${cfg.password.getOrElse("")}".getBytes(UTF_8))
        conv.command(s"AUTH PLAIN $token", List(235), "AUTH PLAIN ****")
      conv.command(s"MAIL FROM:<${cfg.from}>", List(250))
      clean.foreach(a => conv.command(s"RCPT TO:<$a>", List(250, 251)))
      conv.command("DATA", List(354))
      conv.write(message(cfg.from, clean, subject, body) + "\r\n.\r\n")
      conv.expect(250)
      // The message is accepted: a server that hangs up on QUIT is no failure.
      try conv.command("QUIT", List(221)) catch case _: Exception => ()
    finally socket.close()

  private def validAddress(a: String): Boolean =
    a.matches("[^\\s<>@,;:\"]+@[^\\s<>@,;:\"]+")

  /** Headers and a base64 body: no line in it can start with a dot or be too long. */
  def message(from: String, to: List[String], subject: String, body: String): String =
    val date = java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC)
      .format(java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME)
    val id = s"<${java.util.UUID.randomUUID}@z-strawberries>"
    val encoded = Base64.getMimeEncoder(76, "\r\n".getBytes(UTF_8))
      .encodeToString(body.replace("\r\n", "\n").replace("\n", "\r\n").getBytes(UTF_8))
    List(
      s"From: $from",
      s"To: ${to.mkString(", ")}",
      s"Subject: ${header(subject)}",
      s"Date: $date",
      s"Message-ID: $id",
      "MIME-Version: 1.0",
      "Content-Type: text/plain; charset=UTF-8",
      "Content-Transfer-Encoding: base64",
      "",
      encoded
    ).mkString("\r\n")

  // Non-ASCII subjects as an encoded word; never a line break (no header injection).
  private def header(text: String): String =
    val one = text.replaceAll("[\r\n]+", " ")
    if one.forall(c => c >= ' ' && c < 127) then one
    else s"=?UTF-8?B?${Base64.getEncoder.encodeToString(one.getBytes(UTF_8))}?="

  private final class Conversation(socket: Socket):
    private val in = BufferedReader(InputStreamReader(socket.getInputStream, UTF_8))
    private val out: OutputStream = socket.getOutputStream

    def write(text: String): Unit = { out.write(text.getBytes(UTF_8)); out.flush() }

    /** The reply's lines; a line "250-..." goes on, "250 ..." ends it. */
    def expect(codes: Int*): List[String] =
      val lines = Iterator.continually(in.readLine())
        .takeWhile(_ != null).span(l => l.length >= 4 && l.charAt(3) == '-')
      val all = lines._1.toList ++ lines._2.take(1).toList
      val code = all.lastOption.flatMap(_.take(3).toIntOption).getOrElse(0)
      if !codes.contains(code) then
        throw RuntimeException(s"SMTP answered: ${all.lastOption.getOrElse("(nothing)")}")
      all

    /** Sends a line; `shown` is how it appears in an error (never with a password). */
    def command(line: String, codes: List[Int], shown: String = ""): List[String] =
      write(line + "\r\n")
      try expect(codes*)
      catch
        case e: RuntimeException =>
          throw RuntimeException(s"${if shown.isEmpty then line else shown}: ${e.getMessage}")
