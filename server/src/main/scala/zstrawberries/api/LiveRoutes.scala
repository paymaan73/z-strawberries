// Monitoring routes: live job events (Server-Sent Events) and /metrics for Prometheus.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.metrics.connectors.prometheus.PrometheusPublisher
import zstrawberries.engine.Engine

object LiveRoutes:
  def routes(engine: Engine): Routes[PrometheusPublisher, Response] =
    Routes(
      // GET /events          -> every timeline event, live
      // GET /events?job=ID   -> only the events of one job
      Method.GET / "events" -> handler { (req: Request) =>
        val only   = req.queryParam("job")
        val events = engine.recorder.liveEvents.filter(e => only.forall(_ == e.jobId))
        Response.fromServerSentEvents(events.map(e => ServerSentEvent(e)))
      },
      Method.GET / "metrics" -> handler {
        ZIO.serviceWithZIO[PrometheusPublisher](_.get).map(text => Response.text(text))
      }
    )
