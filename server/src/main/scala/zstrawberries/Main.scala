// Starts z-strawberries: log store, engine, demo handlers, HTTP API, dashboard and metrics.
// With arguments it is the command line tool instead: `z-strawberries jobs`, `... help`.
package zstrawberries

import zio.*
import zio.http.*
import zio.metrics.connectors.MetricsConfig
import zio.metrics.connectors.prometheus
import zstrawberries.api.*
import zstrawberries.cli.Cli
import zstrawberries.engine.*
import zstrawberries.examples.*
import zstrawberries.store.LogStore

object Main extends ZIOAppDefault:
  val config = AppConfig.fromEnv

  override val bootstrap = Logging.layer(config.logLevel)

  val app =
    for
      engine <- ZIO.service[Engine]
      db     <- ZIO.service[AppDb]
      fake   <- FakeWorld.make(db)
      locked  = ApiAuth.protect(config.apiKeys)(ApiRoutes.routes(engine) ++ LiveRoutes.routes(engine))
      routes  = locked ++ ApiRoutes.docs ++ StaticRoutes.routes(config.dashboardJs) ++ fake.routes
      _      <- ZIO.logInfo(s"z-strawberries on ${config.baseUrl}  (docs: ${config.baseUrl}/docs)")
      _      <- if config.apiKeys.nonEmpty then ZIO.logInfo(s"API keys: ${config.apiKeys.size}")
                else ZIO.logWarning("No API keys set: anyone who can reach this port can use " +
                  "the API. Set ZSTRAWBERRIES_API_KEYS or ZSTRAWBERRIES_API_KEYS_FILE.")
      _      <- Server.serve(routes)
    yield ()

  def run =
    getArgs.map(_.toList).flatMap {
      case Nil | List("serve") => server
      case args =>
        Cli.run(args, config.baseUrl, config.apiKeys.headOption)
          .provide(Client.default)
          .flatMap(code => exit(ExitCode(code)))
    }

  private def server =
    app.provide(
      Server.defaultWithPort(config.port),
      Client.default,
      AppDb.layer,
      Tools.layer(config.baseUrl),
      LogStore.layer(config.store),
      Engine.layer(DemoSetup.setup(config.baseUrl)),
      prometheus.publisherLayer,
      prometheus.prometheusLayer,
      ZLayer.succeed(MetricsConfig(1.second))
    )
