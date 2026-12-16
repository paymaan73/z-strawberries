// Helpers for the alert and Slack tests: a fake HTTP receiver (webhooks, Slack, Teams), a
// fake SMTP server, and an engine with alerting on. Nothing is sent outside this machine.
package zstrawberries

import java.io.{BufferedReader, InputStreamReader, PrintWriter}
import java.net.ServerSocket
import java.nio.charset.StandardCharsets.UTF_8
import zio.*
import zio.http.*
import zstrawberries.alerts.*
import zstrawberries.engine.*
import zstrawberries.model.*
import zstrawberries.store.*

object AlertTestKit:
  final case class Seen(path: String, headers: Map[String, String], body: String)

  /** A local HTTP server that records every request. It answers with the next status of
    * `codes` (then 200) and `answer` as the body. */
  final case class Fake(url: String, seen: Ref[Vector[Seen]], codes: Ref[List[Int]],
      answer: Ref[String]):
    def bodies: UIO[Vector[String]] = seen.get.map(_.map(_.body))
    def waitFor(n: Int, what: String = "requests"): Task[Vector[Seen]] =
      seen.get.filterOrFail(_.size >= n)(RuntimeException(s"not $n $what yet"))
        .retry(Schedule.spaced(50.millis) && Schedule.recurs(200))

  def fakeHttp: ZIO[Scope, Throwable, Fake] =
    for
      seen   <- Ref.make(Vector.empty[Seen])
      codes  <- Ref.make(List.empty[Int])
      answer <- Ref.make("""{"ok":true}""")
      routes  = Routes(Method.ANY / trailing -> Handler.fromFunctionZIO[Request] { req =>
                  for
                    body <- req.body.asString.orDie
                    hs    = req.headers.toList.map(h => h.headerName.toLowerCase -> h.renderedValue)
                    _    <- seen.update(_ :+ Seen(req.path.encode, hs.toMap, body))
                    code <- codes.modify { case h :: t => (h, t); case Nil => (200, Nil) }
                    text <- answer.get
                  yield Response(status = Status.fromInt(code), body = Body.fromString(text))
                })
      env    <- Server.defaultWith(_.port(0)).build
      _      <- env.get[Server].install(routes)
      port   <- env.get[Server].port
    yield Fake(s"http://127.0.0.1:$port", seen, codes, answer)

  /** A fake SMTP server (no TLS) that keeps every message it accepted. */
  final case class FakeSmtp(port: Int, messages: Ref[Vector[String]])

  def fakeSmtp: ZIO[Scope, Throwable, FakeSmtp] =
    for
      messages <- Ref.make(Vector.empty[String])
      server   <- ZIO.acquireRelease(ZIO.attempt(ServerSocket(0)))(s => ZIO.succeed(s.close()))
      runtime  <- ZIO.runtime[Any]
      _        <- ZIO.attemptBlockingCancelable {
                    while !server.isClosed do
                      val s = server.accept()
                      val in = BufferedReader(InputStreamReader(s.getInputStream, UTF_8))
                      val out = PrintWriter(s.getOutputStream, true)
                      def say(line: String) = { out.print(line + "\r\n"); out.flush() }
                      say("220 fake ESMTP")
                      var data = false
                      val text = StringBuilder()
                      var line = in.readLine()
                      while line != null do
                        if data then
                          if line == "." then
                            data = false
                            val m = text.toString
                            Unsafe.unsafe(implicit u => runtime.unsafe.run(messages.update(_ :+ m)))
                            say("250 queued")
                          else text.append(line).append("\n")
                        else if line.startsWith("EHLO") then
                          say("250-fake"); say("250 AUTH PLAIN")
                        else if line.startsWith("AUTH") then say("235 ok")
                        else if line == "DATA" then { data = true; say("354 go on") }
                        else if line == "QUIT" then { say("221 bye"); line = null }
                        else say("250 ok")
                        if line != null then line = in.readLine()
                      s.close()
                  }(ZIO.succeed(server.close())).catchAll(_ => ZIO.unit).forkScoped
    yield FakeSmtp(server.getLocalPort, messages)

  val config = AlertConfig(on = true, every = 100.millis, publicUrl = "http://zs.test",
    smtp = None, slackApi = "http://127.0.0.1:1", slackInteractive = true, writeButtons = false,
    retries = 4, retryBase = 50.millis, sendTimeout = 3.seconds)

  /** ok succeeds; boom fails with card_declined (3 tries a job); slow sleeps 20 s. */
  val setup = Setup(
    List(QueueConfig("payments", maxAttempts = 1, backoffMillis = 10), QueueConfig("emails")),
    List(JobHandler("ok", _ => ZIO.unit),
      JobHandler("boom", ctx => ctx.fail("card_declined", "card 4242 was declined")),
      JobHandler("slow", _ => ZIO.sleep(20.seconds))),
    Nil)

  /** An engine on `store` with alerting on, and the Alerting. */
  def engine(store: JobStore, cfg: AlertConfig = config, s: Setup = setup)
      : ZIO[Scope & Client, Throwable, (Engine, Alerting)] =
    for
      client <- ZIO.service[Client]
      a      <- Alerting.make(cfg, client)
      calls  <- Ref.make(Vector.empty[String])
      db     <- AppDb.make(s"alerts-${java.util.UUID.randomUUID}")
      tools   = Tools(FakeHttp(calls), db, "http://fake", started = a.attach)
      e      <- Engine.make(s).provideSome[Scope](ZLayer.succeed(store), ZLayer.succeed(tools))
    yield (e, a)

  def save(store: JobStore, changes: AlertChange*): Task[Unit] =
    ZIO.foreachDiscard(changes)(store.saveAlert)

  def webhook(fake: Fake, secret: Option[String] = Some("s3cret-key")): AlertChannel =
    AlertChannel("hook", ChannelKind.Webhook, url = Some(s"${fake.url}/hook"), secret = secret)

  /** Waits until the store's incidents pass the check. */
  def incidents(store: JobStore)(ok: List[Incident] => Boolean): Task[List[Incident]] =
    store.alerts.map(_.sorted).filterOrFail(ok)(RuntimeException("incidents not there yet"))
      .retry(Schedule.spaced(50.millis) && Schedule.recurs(300))
