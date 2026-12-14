// Starts z-strawberries: log store, engine, demo handlers, HTTP API, dashboard and metrics.
// With arguments it is the command line tool instead: `z-strawberries jobs`, `... help`.
// With ZSTRAWBERRIES_CLUSTER set, the server runs as one node of a Raft cluster (see cluster/).
package zstrawberries

import zio.*
import zio.http.*
import zio.metrics.connectors.MetricsConfig
import zio.metrics.connectors.prometheus
import zstrawberries.api.*
import zstrawberries.cli.Cli
import zstrawberries.cluster.*
import zstrawberries.engine.*
import zstrawberries.examples.*
import zstrawberries.store.LogStore

object Main extends ZIOAppDefault:
  val config = AppConfig.fromEnv

  override val bootstrap = Logging.layer(config.logLevel)

  // The routes every node serves itself: docs, dashboard files and the demo's fake services.
  private def localRoutes(fake: FakeWorld) =
    ApiRoutes.docs ++ StaticRoutes.routes(config.dashboardJs) ++ fake.routes

  // The console's commands call this node itself, on the loopback address.
  private val console = LiveRoutes.console(s"http://127.0.0.1:${config.port}", config.apiKeys.headOption)

  private val warnIfOpen =
    if config.apiKeys.nonEmpty then ZIO.logInfo(s"API keys: ${config.apiKeys.size}")
    else ZIO.logWarning("No API keys set: anyone who can reach this port can use " +
      "the API. Set ZSTRAWBERRIES_API_KEYS or ZSTRAWBERRIES_API_KEYS_FILE.")

  /** One server that owns all jobs, stored in the append-only log under the data dir. */
  val single =
    for
      engine  <- ZIO.service[Engine]
      fake    <- ZIO.serviceWithZIO[AppDb](FakeWorld.make)
      monitor <- SystemMonitor.make(ZIO.succeed("single server"), config.dataDir)
      locked   = ApiAuth.protect(config.apiKeys)(
                   ApiRoutes.routes(engine) ++ ApiRoutes.backups(engine) ++ LiveRoutes.routes(engine) ++ LiveRoutes.system(monitor) ++ console)
      _      <- ZIO.logInfo(s"z-strawberries on ${config.baseUrl}  (docs: ${config.baseUrl}/docs)")
      _      <- warnIfOpen
      _      <- Server.serve(locked ++ localRoutes(fake))
    yield ()

  /** One node of a cluster: Raft replicates every change; only the leader runs jobs. */
  def clustered(nodeId: String, members: String) =
    for
      cluster <- ZIO.fromEither(ClusterConfig.parse(nodeId, members)).mapError(IllegalArgumentException(_))
      node    <- RaftNode.make(cluster, config.dataDir, config.keepFinished)
      tools   <- ZIO.service[Tools]
      fake    <- ZIO.serviceWithZIO[AppDb](FakeWorld.make)
      setup    = DemoSetup.setup(config.baseUrl)
      leader  <- LeaderEngine.make(node, setup, tools, config.batchSize, config.store.batchWait)
      monitor <- SystemMonitor.make(
                   node.status.map(s => s"cluster node ${cluster.self.id} (${s.role.toLowerCase})"),
                   config.dataDir)
      locked   = ApiAuth.protect(config.apiKeys)(
                   ClusterRoutes.routes(node, leader) ++ LiveRoutes.metrics ++ LiveRoutes.system(monitor) ++ console)
      peers    = cluster.peers.map(_.id).mkString(", ")
      _       <- ZIO.logInfo(s"z-strawberries node ${cluster.self.id} of [$peers] on ${config.baseUrl}")
      _       <- warnIfOpen
      _       <- Server.serve(locked ++ localRoutes(fake))
    yield ()

  private val common =
    ZLayer.make[Server & Client & AppDb & Tools & prometheus.PrometheusPublisher](
      // On stop, open requests get 2 s (not 10) to finish: API calls are short, and the
      // live event streams never end by themselves, so dashboards see the stop at once.
      Server.defaultWith(_.port(config.port).gracefulShutdownTimeout(2.seconds)
        .disableRequestStreaming(config.maxBodyMb * 1024 * 1024)), // whole bodies, up to the limit
      Client.default,
      AppDb.layer,
      Tools.layer(config.baseUrl),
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

  private def server =
    (config.nodeId, config.cluster) match
      case (Some(id), Some(members)) => ZIO.scoped(clustered(id, members)).provide(common)
      case (None, None) =>
        ZIO.scoped(single).provide(
          common,
          LogStore.layer(config.store),
          Engine.layer(DemoSetup.setup(config.baseUrl))
        )
      case _ => ZIO.fail(IllegalArgumentException(
        "set both ZSTRAWBERRIES_NODE_ID and ZSTRAWBERRIES_CLUSTER, or neither"))
