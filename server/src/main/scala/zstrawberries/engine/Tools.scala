// What a handler may use to talk to the outside world: HTTP calls and the app's database.
package zstrawberries.engine

import zio.*
import zio.http.*
import zstrawberries.telemetry.Telemetry

/** The answer to an HTTP call: status, body and headers (names in lowercase). */
final case class HttpReply(status: Int, body: String, headers: Map[String, String] = Map.empty):
  def header(name: String): Option[String] = headers.get(name.toLowerCase)

trait HttpCalls:
  /** POSTs `body` to `url` and returns the response body. Fails on a non-2xx status (with
    * an HttpStatusError). */
  def post(url: String, body: String): Task[String]

  /** POSTs `body` with extra request headers and returns the whole answer. Fails on a
    * non-2xx status with an HttpStatusError that carries the answer's body and headers.
    * Headers are not part of what a replay matches a call by (docs/replay.md), so signing
    * headers with a fresh timestamp do not stop a recorded call from answering. An
    * implementation without headers of its own answers through `post`. */
  def send(url: String, body: String, headers: List[(String, String)]): Task[HttpReply] =
    post(url, body).map(HttpReply(200, _))

  /** Reads `url` with a GET and hands its body to `use` as a stream, with its size when the
    * answer says it (Content-Length), so a large file is never held in memory. Fails on a
    * non-2xx status with an HttpStatusError. Not recorded for replays (a file is too large
    * to keep); an implementation that can not read URLs fails. */
  def download[A](url: String)(use: (Option[Long], java.io.InputStream) => Task[A]): Task[A] =
    ZIO.fail(UnsupportedOperationException(s"these HTTP calls can not read ${Redact.text(url)}"))

/** The real HTTP calls, made with the zio-http Client. A request without a Content-Type of
  * its own is sent as application/json (handlers post JSON; a Rails app parses a body
  * without one as a form). Error texts name the URL with its secrets redacted. */
final class ZioHttpCalls(client: Client) extends HttpCalls:
  def post(url: String, body: String): Task[String] = send(url, body, Nil).map(_.body)

  override def send(url: String, body: String, headers: List[(String, String)]): Task[HttpReply] =
    for
      // The trace context of the side effect this call runs in, so the receiver (a
      // webhook) joins the job's trace. Empty when tracing is off.
      trace    <- Telemetry.outgoingHeaders
      typed     = headers.exists(_._1.equalsIgnoreCase("Content-Type"))
      all       = (if typed then Nil else List("Content-Type" -> ZioHttpCalls.json)) ++ headers ++
                    trace.toList
      request   = Request.post(url, Body.fromString(body))
                    .addHeaders(Headers(all.map((k, v) => Header.Custom(k, v))))
      response <- client.batched(request)
      text     <- response.body.asString
      answer    = HttpReply(response.status.code, text,
                    response.headers.toList.map(h => h.headerName.toLowerCase -> h.renderedValue).toMap)
      _        <- ZIO.when(!response.status.isSuccess)(
                    ZIO.fail(HttpStatusError(response.status.code,
                      s"POST ${Redact.text(url)} -> ${response.status.code}: ${Redact.text(text.take(8000))}",
                      text, answer.headers))
                  )
    yield answer

  override def download[A](url: String)(use: (Option[Long], java.io.InputStream) => Task[A]): Task[A] =
    ZIO.scoped {
      for
        target   <- ZIO.fromEither(URL.decode(url))
                      .mapError(e => IllegalArgumentException(s"not a URL: ${Redact.text(url)}"))
        trace    <- Telemetry.outgoingHeaders
        request   = Request.get(target).addHeaders(Headers(trace.toList.map((k, v) => Header.Custom(k, v))))
        response <- client.request(request)
        _        <- ZIO.when(!response.status.isSuccess)(
                      response.body.asString.orElseSucceed("").flatMap(text =>
                        ZIO.fail(HttpStatusError(response.status.code,
                          s"GET ${Redact.text(url)} -> ${response.status.code}: ${Redact.text(text.take(2000))}",
                          text.take(8000), Map.empty))))
        size      = response.header(Header.ContentLength).map(_.length)
        in       <- response.body.asStream.toInputStream
        result   <- use(size, in)
      yield result
    }

object ZioHttpCalls:
  val json = "application/json; charset=utf-8"

/** Everything handlers get besides the job itself. `baseUrl` points at this server. `work`
  * is the server's quiet switch, shared by all its engines. `project` and `node` name the
  * engine in metrics and on the Busy page. `clusterVersion` is the version every cluster
  * node has reached (see cluster/Protocol); a single server has reached every version.
  * `started` runs in the scope of every engine once it is up (alerting, docs/alerts.md).
  * `recordCalls` keeps every outside call of a job with its answer, for replays
  * (docs/replay.md). `webhookSecret` signs webhook calls of projects without a secret of
  * their own (ZSTRAWBERRIES_WEBHOOK_SECRET, docs/rails.md). */
final case class Tools(http: HttpCalls, appDb: AppDb, baseUrl: String, scripts: ScriptConfig = ScriptConfig.off,
    work: WorkSwitch = WorkSwitch(), project: String = "default", node: String = Tools.singleNode,
    clusterVersion: () => Int = () => Int.MaxValue,
    started: Engine => URIO[Scope, Unit] = _ => ZIO.unit,
    telemetry: Telemetry = Telemetry.off, recordCalls: Boolean = true,
    schemas: zstrawberries.schemas.SchemaConfig =
      zstrawberries.schemas.SchemaConfig.fromEnv(sys.env.get),
    webhookSecret: Option[String] = Tools.webhookSecretFromEnv(sys.env.get),
    uploads: Uploads = Uploads.fromEnv(sys.env.get)):
  def labels: JobMetrics.Labels = JobMetrics.Labels(project, node)

object Tools:
  /** The HTTP client of the jobs' outside calls (`ctx.http`, the `webhook` handler). It has
    * no idle timeout (zio-http's default client gives up after 50 s without a byte), so a
    * call may take as long as its attempt: the queue's `timeoutSeconds` bounds it, and the
    * runner interrupts it then. Connecting gives up after `connectSeconds`. */
  val connectSeconds = 10L

  val jobClient: ZLayer[Any, Throwable, Client] =
    (ZLayer.succeed(ZClient.Config.default.copy(idleTimeout = None,
      connectionTimeout = Some(connectSeconds.seconds))) ++
      ZLayer.succeed(zio.http.netty.NettyConfig.defaultWithFastShutdown) ++
      DnsResolver.default) >>> Client.live

  /** The node name of a single server, in metrics and on the Busy page. */
  val singleNode = "single"

  /** ZSTRAWBERRIES_WEBHOOK_SECRET: the default webhook signing secret, if set. */
  def webhookSecretFromEnv(env: String => Option[String]): Option[String] =
    env("ZSTRAWBERRIES_WEBHOOK_SECRET").map(_.trim).filter(_.nonEmpty)

  /** ZSTRAWBERRIES_RECORD_CALLS=off (or false, 0) turns call recording off; on by default. */
  def recordCallsFromEnv(env: Map[String, String]): Boolean =
    !env.get("ZSTRAWBERRIES_RECORD_CALLS").map(_.trim.toLowerCase).exists(Set("off", "false", "0"))

  def layer(baseUrl: String, scripts: ScriptConfig = ScriptConfig.off,
      telemetry: Telemetry = Telemetry.off, recordCalls: Boolean = true): ZLayer[Client & AppDb, Nothing, Tools] =
    ZLayer.fromFunction((client: Client, db: AppDb) =>
      Tools(ZioHttpCalls(client), db, baseUrl, scripts, WorkSwitch(), telemetry = telemetry))
