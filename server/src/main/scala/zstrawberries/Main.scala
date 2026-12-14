// Starts z-strawberries: log store, engine, demo handlers, HTTP API, dashboard and metrics.
package zstrawberries

import zio.*
import zio.http.*
import zio.metrics.connectors.MetricsConfig
import zio.metrics.connectors.prometheus
import zstrawberries.api.*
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
      routes  = ApiRoutes.routes(engine) ++ LiveRoutes.routes(engine) ++
                  StaticRoutes.routes(config.dashboardJs) ++ fake.routes
      _      <- ZIO.logInfo(s"z-strawberries on ${config.baseUrl}  (docs: ${config.baseUrl}/docs)")
      _      <- Server.serve(routes)
    yield ()

  def run =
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
