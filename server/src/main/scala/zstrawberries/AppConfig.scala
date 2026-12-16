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
    dashboardJs: String,
    apiKeys: Set[String],
    maxBodyMb: Int,         // the largest request body, for example a backup to restore
    nodeId: Option[String], // cluster mode: this node's id
    cluster: Option[String], // cluster mode: id=host:raftPort:httpPort,...
    leaderLeaseMs: Int,      // cluster mode: a leader runs jobs only while the majority confirms it
    shutdownTimeoutSeconds: Int, // on a stop signal: how long running jobs may take to end
    rebalance: Boolean,      // cluster mode: move leaders back to their preferred node (auto) or not (off)
    org: String,             // the organization this server belongs to (fixed at build or start)
    orgTitle: String,
    scripts: zstrawberries.engine.ScriptConfig // script workers: on or off, and the program per language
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

  // Keys from ZSTRAWBERRIES_API_KEYS (comma separated) and from the file named by
  // ZSTRAWBERRIES_API_KEYS_FILE (one per line, # starts a comment), e.g. a Docker secret.
  private def apiKeys: Set[String] =
    val listed = env("ZSTRAWBERRIES_API_KEYS", "").split(',').toList
    val fromFile = sys.env.get("ZSTRAWBERRIES_API_KEYS_FILE").toList.flatMap { path =>
      val source = scala.io.Source.fromFile(path)
      try source.getLines().toList.map(_.takeWhile(_ != '#')) finally source.close()
    }
    (listed ++ fromFile).map(_.trim).filter(_.nonEmpty).toSet

  def fromEnv: AppConfig = AppConfig(
    port = env("ZSTRAWBERRIES_PORT", "8080").toInt,
    dataDir = env("ZSTRAWBERRIES_DATA_DIR", "./data"),
    keepFinished = env("ZSTRAWBERRIES_KEEP_FINISHED", "10000").toInt,
    batchSize = env("ZSTRAWBERRIES_BATCH_SIZE", "2000").toInt,
    batchWaitMs = env("ZSTRAWBERRIES_BATCH_WAIT_MS", "5").toInt,
    logLevel = env("ZSTRAWBERRIES_LOG_LEVEL", "INFO"),
    dashboardJs = env("ZSTRAWBERRIES_DASHBOARD_JS", defaultDashboardJs),
    apiKeys = apiKeys,
    maxBodyMb = env("ZSTRAWBERRIES_MAX_BODY_MB", "256").toInt,
    nodeId = sys.env.get("ZSTRAWBERRIES_NODE_ID").filter(_.nonEmpty),
    cluster = sys.env.get("ZSTRAWBERRIES_CLUSTER").filter(_.nonEmpty),
    leaderLeaseMs = env("ZSTRAWBERRIES_LEADER_LEASE_MS", "5000").toInt,
    shutdownTimeoutSeconds = env("ZSTRAWBERRIES_SHUTDOWN_TIMEOUT_SECONDS", "25").toInt,
    rebalance = env("ZSTRAWBERRIES_REBALANCE", "auto").trim.toLowerCase != "off",
    org = env("ZSTRAWBERRIES_ORG", "default").trim,
    orgTitle = sys.env.get("ZSTRAWBERRIES_ORG_TITLE").map(_.trim).filter(_.nonEmpty)
      .getOrElse(env("ZSTRAWBERRIES_ORG", "default").trim),
    scripts = scriptConfig
  )

  // Scripts run code that API callers send, so they are off unless asked for.
  private def scriptConfig: zstrawberries.engine.ScriptConfig =
    import zstrawberries.model.ScriptLanguage.*
    val on = env("ZSTRAWBERRIES_SCRIPTS", "off").trim.toLowerCase match
      case "on" | "true" | "yes" | "1" => true
      case _                           => false
    zstrawberries.engine.ScriptConfig(on, Map(
      JavaScript -> env("ZSTRAWBERRIES_NODE", "node"),
      Python     -> env("ZSTRAWBERRIES_PYTHON", "python3"),
      Ruby       -> env("ZSTRAWBERRIES_RUBY", "ruby")
    ))
