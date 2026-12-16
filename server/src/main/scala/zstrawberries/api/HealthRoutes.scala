// Probes for load balancers and Kubernetes. Public (no API key) and cheap: they carry no
// job data and read only this process's own state.
//   GET /livez   200 while the process serves HTTP. Restart it when this fails.
//   GET /readyz  200 when this node can take API traffic, 503 (same JSON) when it can not:
//                cluster nodes while starting, catching up or draining, and every server
//                while it stops after a stop signal. Take it out of rotation when it fails.
// Quiet mode alone keeps a server ready: it still accepts jobs and answers the API.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.json.*

/** What GET /readyz answers. `version` is the cluster protocol version of this build. */
final case class Readiness(
    node: String,
    version: Int,
    ready: Boolean,
    reason: String,
    draining: Boolean = false,
    stopping: Boolean = false
) derives JsonCodec

object HealthRoutes:
  def routes(readiness: UIO[Readiness]): Routes[Any, Response] =
    Routes(
      Method.GET / "livez" -> handler(Response.json("""{"live":true}""")),
      Method.GET / "readyz" -> handler(readiness.map { r =>
        Response.json(r.toJson).status(if r.ready then Status.Ok else Status.ServiceUnavailable)
      })
    )
