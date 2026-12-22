// Starts z-strawberries: log store, engine, demo handlers, HTTP API, dashboard and metrics.
// With arguments it is the command line tool instead: `z-strawberries jobs`, `... help`.
// With ZSTRAWBERRIES_CLUSTER set, the server runs as one node of a Raft cluster (see cluster/).
package zstrawberries

import zio.*
import zio.http.*
import zio.metrics.connectors.MetricsConfig
import zio.metrics.connectors.prometheus
import zstrawberries.ai.{AiConfig, AiSetup, ContextStore}
import zstrawberries.alerts.{AlertRoutes, Alerting}
import zstrawberries.schemas.SchemaRoutes
import zstrawberries.api.*
import zstrawberries.cli.Cli
import zstrawberries.cluster.*
import zstrawberries.engine.*
import zstrawberries.examples.*
import zstrawberries.backup.BackupSource
import zstrawberries.model.{ClusterOverview, PausedQueue}
import zstrawberries.security.{Security, SecurityConfig, SecurityStore, FileSecurityStore}
import zstrawberries.slack.{SlackAudit, SlackConfig, SlackRoutes}
import zstrawberries.store.LogStore
import zstrawberries.telemetry.HttpTracing

object Main extends ZIOAppDefault:
  val config = AppConfig.fromEnv

  override val bootstrap = Logging.layer(config.logLevel) ++ zstrawberries.engine.ResourceUse.layer

  // The routes every node serves itself: docs, dashboard files and the demo's fake services.
  private def localRoutes(fake: FakeWorld) =
    ApiRoutes.docs ++ StaticRoutes.routes(config.dashboardJs) ++ fake.routes

  // The console's commands call this node itself, on the loopback address.
  private val self = s"http://127.0.0.1:${config.port}"

  private val setup = DemoSetup.setup(config.baseUrl)

  // What every project serves: its jobs, queues, topics, backup, live events, console and
  // uploaded files.
  private def projectRoutes(alerting: Alerting, key: Option[String], uploads: Uploads)(name: String,
      engine: Engine): ProjectRoutes.Answer =
    WriteGate.guard(engine.store)(
      ProjectRoutes.answer(ApiRoutes.routes(engine) ++ ApiRoutes.backups(engine) ++ LiveRoutes.events(engine) ++
        LiveRoutes.console(self, key, name) ++
        AlertRoutes.routes(engine, alerting) ++ SchemaRoutes.routes(engine) ++
        FileRoutes.routes(uploads, name)))

  // Request bodies stream, so an upload (POST /files) goes to disk as it arrives; every other
  // body is read whole first, up to ZSTRAWBERRIES_MAX_BODY_MB, as before.
  private def bodies[R](routes: Routes[R, Response]): Routes[R, Response] =
    FileRoutes.limitBodies(config.maxBodyMb.toLong * 1024 * 1024)(routes)

  // Access control (docs/security.md): API keys, roles, SSO and the audit log.
  private def security(store: SecurityStore, node: String, cluster: Boolean, ops: Ops) =
    for
      cfg    <- ZIO.fromEither(SecurityConfig.from(sys.env.get, config.apiKeys, config.port, node))
                  .mapError(IllegalArgumentException(_))
      client <- ZIO.service[Client]
      sec    <- Security.make(cfg, store, client, config.dataDir, cluster, ops.cipher)
    yield sec

  private def names(projects: ProjectDirectory[?]): UIO[Set[String]] =
    projects.org.map(_.projects.map(_.name).toSet)

  // A stop signal (SIGTERM, Ctrl-C) does not cut running jobs off: the server goes quiet
  // (no new job starts), waits up to ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS for the running
  // ones while it still answers the API, and only then stops. A job still running after
  // that is interrupted and runs again on the next start, from its last saved step.
  private def stopGently(work: WorkSwitch): UIO[Unit] =
    for
      busy <- work.running
      _    <- ZIO.logInfo(s"stopping: quiet, waiting up to ${timeout.toSeconds} s for $busy running job(s)")
      left <- work.drain(timeout)
      _    <- if left == 0 then ZIO.logInfo("stopping: no job is running")
              else ZIO.logWarning(s"stopping: $left job(s) still running after ${timeout.toSeconds} s are " +
                "interrupted; they run again on the next start, from their last saved step")
    yield ()

  private def timeout = Duration.fromSeconds(config.shutdownTimeoutSeconds.toLong)

  // The paused queues of every project of a single server, from their engines.
  private def pausedIn(engines: UIO[List[(String, Engine)]]): UIO[List[PausedQueue]] =
    engines.flatMap(ZIO.foreach(_)((name, e) =>
      e.queues.paused.map(_.map((q, at) => PausedQueue(name, q, at))))).map(_.flatten)

  // In a cluster a stop signal hands every project this node leads to another node instead
  // (see NodeControl): each project waits only for its own running jobs, then its new leader
  // starts at once. Projects led by other nodes are not touched.
  private def stopNode(control: NodeControl, work: WorkSwitch): UIO[Unit] =
    for
      leads <- control.leading
      _     <- ZIO.logInfo(s"stopping: handing over ${leads.size} project(s) this node leads " +
                 s"(running jobs may take up to ${timeout.toSeconds} s to end)")
      _     <- control.stop
      left  <- work.drain(5.seconds)
      _     <- if left == 0 then ZIO.logInfo("stopping: this node leads nothing and runs no job")
               else ZIO.logWarning(s"stopping: $left job(s) still running are interrupted; " +
                 "they run again on the new leader, from their last saved step")
    yield ()

  // The app waits for the gentle stop above, with room to close everything after it.
  override def gracefulShutdownTimeout: Duration =
    Duration.fromSeconds(config.shutdownTimeoutSeconds.toLong + 30)

  private val org = ZIO.fromEither(Projects.checkOrg(config.org)).mapError(IllegalArgumentException(_))

  private def warnIfOpen(sec: Security) =
    if !sec.config.open then ZIO.unit
    else ZIO.logWarning("No API keys set: anyone who can reach this port can use " +
      "the API. Set ZSTRAWBERRIES_API_KEYS or ZSTRAWBERRIES_API_KEYS_FILE (or SSO).")

  /** One server that owns all jobs, stored in append-only logs under the data dir: the
    * built-in project's in the data dir itself, every other project's in its own folder. */
  def single(ops: Ops) =
    for
      engine   <- ZIO.service[Engine]
      tools    <- ZIO.service[Tools]
      fake     <- ZIO.serviceWithZIO[AppDb](FakeWorld.make)
      monitor  <- SystemMonitor.make(ZIO.succeed("single server"), config.dataDir)
      stopping <- Ref.make(false)
      alerting <- ZIO.service[Alerting]
      _        <- org
      sec      <- FileSecurityStore.make(config.dataDir, cipher = ops.cipher)
                    .flatMap(security(_, "single", cluster = false, ops))
      key       = sec.serverKey
      projects <- Projects.make(config.org, config.orgTitle, config.store.copy(cipher = ops.cipher),
                    setup.handlers, engine, projectRoutes(alerting, key, tools.uploads))
      _        <- tools.uploads.cleanHourly.forkScoped
      source    = BackupSource.DataDir(java.nio.file.Path.of(config.dataDir))
      offsite  <- ops.offsite(source, config.dataDir, config.org, Tools.singleNode, "files")
      _        <- ZIO.foreachDiscard(offsite)(_.schedule(ZIO.succeed(true)).forkScoped)
      paused    = pausedIn(projects.engines)
      busy      = BusyRoutes.routes(BusyRoutes.Local(Tools.singleNode, projects.engines, paused))
      node      = LiveRoutes.system(monitor) ++ LiveRoutes.quiet(tools.work, paused) ++ busy
      parts    <- AiSetup.parts(AiConfig.fromEnv, projects, node, key,
                    ContextStore.of(engine.store))
      ai        = AiSetup.routesOf(parts, ApiDocs.version)
      slack    <- SlackRoutes.make(
                    SlackConfig.fromEnv(config.baseUrl).copy(restricted = !sec.config.open),
                    parts, SlackAudit.to(sec))
      locked    = HttpTracing.trace(ops.telemetry)(sec.protect(
                    ProjectRoutes.manage(projects) ++ LiveRoutes.metrics ++ node ++ ai ++
                      OffsiteRoutes.routes(offsite) ++ sec.routes(names(projects)) ++
                      ProjectRoutes.dispatch(projects)))
      _      <- ZIO.logInfo(s"z-strawberries on ${config.baseUrl}  (docs: ${config.baseUrl}/docs)")
      _      <- warnIfOpen(sec)
      ready     = stopping.get.map(s => Readiness("single", zstrawberries.cluster.Protocol.version, !s,
                    if s then "stopping" else "ready", stopping = s))
      // The Slack app's routes are public: Slack signs its requests instead (docs/slack.md).
      _      <- Server.serve(bodies(locked ++ sec.public ++ sec.signed(slack) ++ localRoutes(fake) ++
                  HealthRoutes.routes(ready)))
                  .onInterrupt(stopping.set(true) *> stopGently(tools.work))
    yield ()

  /** One node of a cluster. Every project is its own Raft group: its own replicated log and
    * memory on every node, and its own leader, which alone runs its jobs. Leaders are spread
    * over the nodes, so every node is the master of some projects (multi-master). */
  def clustered(nodeId: String, members: String, ops: Ops) =
    for
      _        <- org
      cluster  <- ZIO.fromEither(ClusterConfig.parse(nodeId, members)).mapError(IllegalArgumentException(_))
      server   <- ClusterServer.make(cluster, config.dataDir, config.keepFinished, ops.cipher)
      sec      <- ClusterSecurity.store(server)
                    .flatMap(security(_, cluster.self.id, cluster = true, ops))
      key       = sec.serverKey
      tools    <- ZIO.service[Tools]
      alerting <- ZIO.service[Alerting]
      fake     <- ZIO.serviceWithZIO[AppDb](FakeWorld.make)
      projects <- ClusterProjects.make(config.org, config.orgTitle, server, setup, tools, config.batchSize,
                    config.store.batchWait,
                    (name, member) => ClusterRoutes.project(name, member,
                      LiveRoutes.console(self, key, name),
                      e => AlertRoutes.routes(e, alerting) ++ SchemaRoutes.routes(e),
                      FileRoutes.routes(tools.uploads, name)),
                    ClusterSettings(lease = Duration.fromMillis(config.leaderLeaseMs.toLong),
                      handoverWait = timeout, rebalance = config.rebalance))
      _        <- tools.uploads.cleanHourly.forkScoped
      client   <- ZIO.service[Client]
      control  <- NodeControl.make(projects, PeerProbe.http(client))
      monitor  <- SystemMonitor.make(
                    projects.member(Projects.builtInName).flatMap {
                      case Some(m) => m.node.status.map(s => s"cluster node ${cluster.self.id} (${s.role.toLowerCase} of default)")
                      case None    => ZIO.succeed(s"cluster node ${cluster.self.id}")
                    },
                    config.dataDir)
      // A cluster backs up every project's replicated state; only the node that leads the
      // project list does it on schedule, so there is one backup per period.
      states    = projects.all.map(_.toList.map((name, m) => name -> m.node.machine.current))
      source    = BackupSource.States(states, ZIO.succeed(server.registry.current), ops.cipher)
      offsite  <- ops.offsite(source, config.dataDir, config.org, cluster.self.id, "states")
      _        <- ZIO.foreachDiscard(offsite)(_.schedule(server.metaLeaderReady).forkScoped)
      extras    = ClusterRoutes.Extras(monitor, tools.work)
      others    = cluster.peers.filterNot(_.id == cluster.self.id).map(p => p.id -> p.httpUrl)
      here      = BusyRoutes.Local(cluster.self.id, projects.engines, projects.pausedQueues)
      busy      = BusyRoutes.routes(here, Some(BusyRoutes.Peers(others, client, key)))
      quiet     = LiveRoutes.quiet(tools.work, projects.pausedQueues)
      status    = ClusterRoutes.status(projects, control, extras)
      node      = LiveRoutes.system(monitor) ++ quiet ++ status ++ busy
      overview  = ClusterRoutes.overview(projects, control, extras, client, key)
      // The cluster alert rules (node not ready, project without leader) see this view.
      _        <- alerting.useCluster(clusterView(overview),
                    () => server.registry.current.clusterVersion)
      parts    <- AiSetup.parts(AiConfig.fromEnv, projects, node, key,
                    ClusterContext.store(projects, client, key))
      ai        = AiSetup.routesOf(parts, ApiDocs.version)
      slack    <- SlackRoutes.make(
                    SlackConfig.fromEnv(config.baseUrl).copy(restricted = !sec.config.open),
                    parts, SlackAudit.to(sec))
      locked    = HttpTracing.trace(ops.telemetry)(sec.protect(
                    ClusterRoutes.manage(projects) ++ node ++ overview ++
                      ClusterRoutes.drain(projects, control) ++ LiveRoutes.metrics ++ ai ++
                      OffsiteRoutes.routes(offsite) ++ sec.routes(names(projects)) ++
                      ProjectRoutes.dispatch(projects)))
      peers     = cluster.peers.map(_.id).mkString(", ")
      _        <- ZIO.logInfo(s"z-strawberries node ${cluster.self.id} of [$peers] on ${config.baseUrl}, organization ${config.org}")
      _        <- warnIfOpen(sec)
      // The stop handler wraps the race, not the server inside it: a race does not wait for
      // its interrupted sides, so a handler in there would still be handing over projects
      // while the Raft server is already being closed.
      _        <- Server.serve(bodies(locked ++ sec.public ++ sec.signed(slack) ++ localRoutes(fake) ++
                    HealthRoutes.routes(control.readiness)))
                    .raceFirst(refuseIfTooOld(server))
                    .onInterrupt(stopNode(control, tools.work))
    yield ()

  // GET /cluster/overview, asked in-process (it asks the other nodes itself).
  private def clusterView(overview: Routes[Any, Response]): UIO[Option[ClusterOverview]] =
    ZIO.scoped(overview.runZIO(Request.get(URL.root / "cluster" / "overview"))
      .flatMap(_.body.asString.orElseSucceed(""))
      .map(text => zio.json.DecoderOps(text).fromJson[ClusterOverview].toOption))

  // A node older than the cluster must not run: it would not understand everything in the
  // logs (see cluster/Protocol). No engine starts on it meanwhile.
  private def refuseIfTooOld(server: ClusterServer): Task[Nothing] =
    ZIO.succeed(Protocol.tooOld(server.registry.current.clusterVersion)).flatMap {
      case Some(problem) => ZIO.logError(problem) *> ZIO.fail(IllegalStateException(problem))
      case None          => ZIO.sleep(1.second) *> refuseIfTooOld(server)
    }

  private def common(ops: Ops) =
    ZLayer.make[Server & Client & AppDb & Tools & Alerting & prometheus.PrometheusPublisher](
      // On stop, open requests get 2 s (not 10) to finish: API calls are short, and the
      // live event streams never end by themselves, so dashboards see the stop at once.
      Server.defaultWith(_.port(config.port).gracefulShutdownTimeout(2.seconds)
        .enableRequestStreaming), // bodies stream; `bodies` reads all but uploads whole
      Client.default,
      AppDb.layer,
      // Tools that start alerting on engines, and trace jobs when tracing is on.
      Alerting.withTools(config.baseUrl, config.scripts, ops.telemetry),
      prometheus.publisherLayer,
      prometheus.prometheusLayer,
      ZLayer.succeed(MetricsConfig(1.second))
    )

  def run =
    getArgs.map(_.toList).flatMap {
      case Nil | List("serve") => server
      case args =>
        Cli.run(args, config.baseUrl, config.apiKeys.headOption)
          .provide(Client.default)
          .flatMap(code => exit(ExitCode(code)))
    }

  // Encryption, tracing and backup settings are read first: a wrong one stops the start.
  private def server =
    ZIO.scoped(Ops.load(config.nodeId.getOrElse(Tools.singleNode)).flatMap { ops =>
      (config.nodeId, config.cluster) match
        case (Some(id), Some(members)) =>
          ZIO.scoped(clustered(id, members, ops)).provide(common(ops))
        case (None, None) =>
          ZIO.scoped(single(ops)).provide(
            common(ops),
            LogStore.layer(config.store.copy(cipher = ops.cipher)),
            Engine.layer(setup)
          )
        case _ => ZIO.fail(IllegalArgumentException(
          "set both ZSTRAWBERRIES_NODE_ID and ZSTRAWBERRIES_CLUSTER, or neither"))
    })
