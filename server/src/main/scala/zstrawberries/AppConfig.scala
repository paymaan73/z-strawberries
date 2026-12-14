// Server settings, read from environment variables (with defaults for local runs).
package zstrawberries

import zio.*
import zstrawberries.store.LogStoreConfig

final case class AppConfig(
    port: Int,
    dataDir: String,
    keepFinished: Int,
    batchSize: Int,
    batchWaitMs: Int,
    logLevel: String,
    dashboardJs: String
):
  def baseUrl: String = s"http://localhost:$port"

  def store: LogStoreConfig =
    LogStoreConfig.default(dataDir).copy(
      keepFinished = keepFinished,
      batchSize = batchSize,
      batchWait = Duration.fromMillis(batchWaitMs)
    )

object AppConfig:
  // Where `sbt dashboard/fastLinkJS` writes the compiled dashboard.
  private val defaultDashboardJs = "dashboard/target/scala-3.3.7/dashboard-fastopt/main.js"

  private def env(name: String, default: String): String = sys.env.getOrElse(name, default)

  def fromEnv: AppConfig = AppConfig(
    port = env("ZSTRAWBERRIES_PORT", "8080").toInt,
    dataDir = env("ZSTRAWBERRIES_DATA_DIR", "./data"),
    keepFinished = env("ZSTRAWBERRIES_KEEP_FINISHED", "10000").toInt,
    batchSize = env("ZSTRAWBERRIES_BATCH_SIZE", "2000").toInt,
    batchWaitMs = env("ZSTRAWBERRIES_BATCH_WAIT_MS", "5").toInt,
    logLevel = env("ZSTRAWBERRIES_LOG_LEVEL", "INFO"),
    dashboardJs = env("ZSTRAWBERRIES_DASHBOARD_JS", defaultDashboardJs)
  )
