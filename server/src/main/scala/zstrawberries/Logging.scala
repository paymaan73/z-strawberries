// Log output: level, time, the annotations (job_id!) and the message, one line each.
package zstrawberries

import zio.*
import zio.logging.*

object Logging:
  private val format =
    LogFormat.timestamp.fixed(32) |-| LogFormat.level.fixed(5) |-|
      LogFormat.allAnnotations |-| LogFormat.line |-| LogFormat.cause

  def layer(level: String): ZLayer[Any, Nothing, Unit] =
    val minimum = LogLevel.levels.find(_.label.equalsIgnoreCase(level)).getOrElse(LogLevel.Info)
    val config  = ConsoleLoggerConfig(format, LogFilter.LogLevelByNameConfig(minimum))
    Runtime.removeDefaultLoggers >>> consoleLogger(config)
