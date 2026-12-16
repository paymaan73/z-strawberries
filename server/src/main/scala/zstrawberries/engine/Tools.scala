// What a handler may use to talk to the outside world: HTTP calls and the app's database.
package zstrawberries.engine

import zio.*
import zio.http.*

trait HttpCalls:
  /** POSTs `body` to `url` and returns the response body. Fails on a non-2xx status. */
  def post(url: String, body: String): Task[String]

/** The real HTTP calls, made with the zio-http Client. */
final class ZioHttpCalls(client: Client) extends HttpCalls:
  def post(url: String, body: String): Task[String] =
    for
      response <- client.batched(Request.post(url, Body.fromString(body)))
      text     <- response.body.asString
      _        <- ZIO.when(!response.status.isSuccess)(
                    ZIO.fail(RuntimeException(s"POST $url -> ${response.status.code}: $text"))
                  )
    yield text

/** Everything handlers get besides the job itself. `baseUrl` points at this server. `work`
  * is the server's quiet switch, shared by all its engines. */
final case class Tools(http: HttpCalls, appDb: AppDb, baseUrl: String, scripts: ScriptConfig = ScriptConfig.off,
    work: WorkSwitch = WorkSwitch())

object Tools:
  def layer(baseUrl: String, scripts: ScriptConfig = ScriptConfig.off): ZLayer[Client & AppDb, Nothing, Tools] =
    ZLayer.fromFunction((client: Client, db: AppDb) => Tools(ZioHttpCalls(client), db, baseUrl, scripts, WorkSwitch()))
