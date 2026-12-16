// Monitoring routes: live job events (Server-Sent Events) and /metrics for Prometheus.
package zstrawberries.api

import zio.*
import zio.http.*
import zio.metrics.connectors.prometheus.PrometheusPublisher
import zio.stream.ZStream
import zstrawberries.engine.Engine
import zstrawberries.model.TimelineEvent

object LiveRoutes:
  def routes(engine: Engine): Routes[PrometheusPublisher, Response] = events(engine) ++ metrics

  // GET /events          -> every timeline event, live
  // GET /events?job=ID   -> only the events of one job
  def events(engine: Engine): Routes[Any, Response] = eventsFrom(engine.recorder.liveEvents)

  def eventsFrom(live: ZStream[Any, Nothing, TimelineEvent]): Routes[Any, Response] =
    Routes(
      Method.GET / "events" -> handler { (req: Request) =>
        val only   = req.queryParam("job")
        val events = live.filter(e => only.forall(_ == e.jobId))
        Response.fromServerSentEvents(events.map(e => ServerSentEvent(e)))
      }
    )

  /** GET /system: answered by the node itself, also in a cluster. */
  def system(monitor: SystemMonitor): Routes[Any, Response] =
    Routes(Endpoints.system.implement(_ => monitor.info))

  /** GET /quiet, POST /quiet and POST /resume: this server's quiet switch. The state also
    * lists the paused queues of every project (project/queue). */
  def quiet(work: zstrawberries.engine.WorkSwitch,
      paused: UIO[List[zstrawberries.model.PausedQueue]] = ZIO.succeed(Nil))
      : Routes[Any, Response] =
    val state =
      for
        on      <- work.isQuiet
        running <- work.running
        queues  <- paused
      yield zstrawberries.model.QuietState(on, running, queues.map(p => s"${p.project}/${p.queue}"))
    Routes(
      Endpoints.quietState.implement(_ => state),
      Endpoints.quiet.implement(_ => work.quiet *> ZIO.logInfo("quiet: no new job starts") *> state),
      Endpoints.resume.implement(_ => work.resume *> ZIO.logInfo("resumed: jobs start again") *> state)
    )

  /** POST /console: a command line tool command, run by this node against itself. */
  def console(self: String, serverKey: Option[String], project: String): Routes[zio.http.Client, Response] =
    Routes(Endpoints.console.implement(req => zstrawberries.cli.Cli.console(req.line, self, serverKey, project)))

  val metrics: Routes[PrometheusPublisher, Response] =
    Routes(
      Method.GET / "metrics" -> handler {
        ZIO.serviceWithZIO[PrometheusPublisher](_.get).map(text => Response.text(text))
      }
    )
