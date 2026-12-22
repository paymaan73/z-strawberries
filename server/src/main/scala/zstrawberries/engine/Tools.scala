// What a handler may use to talk to the outside world: HTTP calls and the app's database.
package zstrawberries.engine

import zio.*
import zio.http.*
import zstrawberries.telemetry.Telemetry

trait HttpCalls:
  /** POSTs `body` to `url` and returns the response body. Fails on a non-2xx status (with
    * an HttpStatusError). */
  def post(url: String, body: String): Task[String]

/** The real HTTP calls, made with the zio-http Client. */
final class ZioHttpCalls(client: Client) extends HttpCalls:
  def post(url: String, body: String): Task[String] =
    for
      // The trace context of the side effect this call runs in, so the receiver (a
      // webhook) joins the job's trace. Empty when tracing is off.
      trace    <- Telemetry.outgoingHeaders
      request   = Request.post(url, Body.fromString(body))
                    .addHeaders(Headers(trace.toList.map((k, v) => Header.Custom(k, v))))
      response <- client.batched(request)
      text     <- response.body.asString
      _        <- ZIO.when(!response.status.isSuccess)(
                    ZIO.fail(HttpStatusError(response.status.code,
                      s"POST $url -> ${response.status.code}: $text"))
                  )
    yield text

/** Everything handlers get besides the job itself. `baseUrl` points at this server. `work`
  * is the server's quiet switch, shared by all its engines. `project` and `node` name the
  * engine in metrics and on the Busy page. `clusterVersion` is the version every cluster
  * node has reached (see cluster/Protocol); a single server has reached every version.
  * `started` runs in the scope of every engine once it is up (alerting, docs/alerts.md).
  * `recordCalls` keeps every outside call of a job with its answer, for replays
  * (docs/replay.md). */
final case class Tools(http: HttpCalls, appDb: AppDb, baseUrl: String, scripts: ScriptConfig = ScriptConfig.off,
    work: WorkSwitch = WorkSwitch(), project: String = "default", node: String = Tools.singleNode,
    clusterVersion: () => Int = () => Int.MaxValue,
    started: Engine => URIO[Scope, Unit] = _ => ZIO.unit,
    telemetry: Telemetry = Telemetry.off, recordCalls: Boolean = true,
    schemas: zstrawberries.schemas.SchemaConfig =
      zstrawberries.schemas.SchemaConfig.fromEnv(sys.env.get)):
  def labels: JobMetrics.Labels = JobMetrics.Labels(project, node)

object Tools:
  /** The node name of a single server, in metrics and on the Busy page. */
  val singleNode = "single"

  /** ZSTRAWBERRIES_RECORD_CALLS=off (or false, 0) turns call recording off; on by default. */
  def recordCallsFromEnv(env: Map[String, String]): Boolean =
    !env.get("ZSTRAWBERRIES_RECORD_CALLS").map(_.trim.toLowerCase).exists(Set("off", "false", "0"))

  def layer(baseUrl: String, scripts: ScriptConfig = ScriptConfig.off,
      telemetry: Telemetry = Telemetry.off, recordCalls: Boolean = true): ZLayer[Client & AppDb, Nothing, Tools] =
    ZLayer.fromFunction((client: Client, db: AppDb) =>
      Tools(ZioHttpCalls(client), db, baseUrl, scripts, WorkSwitch(), telemetry = telemetry))
