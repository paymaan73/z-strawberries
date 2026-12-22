// Alerting on this server: one ProjectAlerts per running engine. An engine runs only on its
// project's leader (or the single server), so every project's rules run in exactly one
// place, and they stop with the engine (a handover, a lost lease, a restart). The next
// leader picks up the incidents and undelivered messages from the replicated log.
package zstrawberries.alerts

import zio.*
import zio.http.Client
import zstrawberries.engine.{AppDb, Engine, ScriptConfig, Tools, WorkSwitch, ZioHttpCalls}
import zstrawberries.model.ClusterOverview

final class Alerting(
    val config: AlertConfig,
    val senders: Senders,
    view: Ref[Option[UIO[Option[ClusterOverview]]]],
    version: Ref[() => Int],
    runners: Ref[Map[String, ProjectAlerts]]
):
  /** Starts alerting for an engine; it stops when the engine's scope closes. */
  def attach(engine: Engine): URIO[Scope, Unit] =
    ZIO.when(config.on) {
      for
        pa <- ProjectAlerts.make(engine, this)
        _  <- runners.update(_.updated(engine.project, pa))
        _  <- ZIO.addFinalizer(runners.update(m =>
                if m.get(engine.project).exists(_ eq pa) then m - engine.project else m))
        // Forked last: on stop it is interrupted first, while the store can still write.
        _  <- pa.run.forkScoped
      yield ()
    }.unit

  /** The runner of a project, if it runs on this server. */
  def runner(project: String): UIO[Option[ProjectAlerts]] = runners.get.map(_.get(project))

  /** Cluster mode: how to see every node and project (for the cluster rules), and the
    * protocol version every node has reached. */
  def useCluster(overview: UIO[Option[ClusterOverview]], clusterVersion: () => Int): UIO[Unit] =
    view.set(Some(overview)) *> version.set(clusterVersion)

  def clusterView: UIO[Option[ClusterOverview]] =
    view.get.flatMap(_.fold(ZIO.none)(identity))

  def isCluster: UIO[Boolean] = view.get.map(_.isDefined)

  /** Alert changes are written only once every cluster node knows them (Protocol). */
  def mayWrite: UIO[Boolean] = reached(zstrawberries.cluster.Protocol.alerts)

  /** Has every cluster node reached this protocol version? (A single server has.) */
  def reached(needed: Int): UIO[Boolean] = version.get.map(_() >= needed)

object Alerting:
  def make(config: AlertConfig, client: Client): UIO[Alerting] =
    for
      view    <- Ref.make(Option.empty[UIO[Option[ClusterOverview]]])
      version <- Ref.make[() => Int](() => Int.MaxValue)
      runners <- Ref.make(Map.empty[String, ProjectAlerts])
    yield Alerting(config, Senders(client, config), view, version, runners)

  /** The server's Tools, with alerting started on every engine, and the Alerting itself. */
  def withTools(baseUrl: String, scripts: ScriptConfig,
      telemetry: zstrawberries.telemetry.Telemetry = zstrawberries.telemetry.Telemetry.off)
      : ZLayer[Client & AppDb, Nothing, Tools & Alerting] =
    ZLayer.scopedEnvironment(
      for
        client <- ZIO.service[Client]
        // Jobs call out with their own client: bounded by the attempt's timeout only.
        jobs   <- Tools.jobClient.build.map(_.get[Client]).orDie
        db     <- ZIO.service[AppDb]
        a      <- make(AlertConfig.fromEnv(baseUrl), client)
        _      <- ZIO.logInfo(if !a.config.on then "alerts: off (ZSTRAWBERRIES_ALERTS=off)"
                    else s"alerts: rules run every ${a.config.every.toSeconds} s; email " +
                      (if a.config.smtp.isDefined then "on"
                       else "off (no ZSTRAWBERRIES_SMTP_HOST)"))
      yield ZEnvironment[Tools, Alerting](
        Tools(ZioHttpCalls(jobs), db, baseUrl, scripts, WorkSwitch(), started = a.attach,
          telemetry = telemetry, recordCalls = Tools.recordCallsFromEnv(sys.env)), a))
