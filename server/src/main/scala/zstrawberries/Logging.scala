// Log output: level, time, the annotations (job_id!) and the message, one line each.
package zstrawberries

import zio.*
import zio.logging.*
import zio.logging.slf4j.bridge.Slf4jBridge

object Logging:
  private val format =
    LogFormat.timestamp.fixed(32) |-| LogFormat.level.fixed(5) |-|
      LogFormat.allAnnotations |-| LogFormat.line |-| LogFormat.cause

  def layer(level: String): ZLayer[Any, Nothing, Unit] =
    val minimum = LogLevel.levels.find(_.label.equalsIgnoreCase(level)).getOrElse(LogLevel.Info)
    val config  = ConsoleLoggerConfig(format, LogFilter.LogLevelByNameConfig(minimum))
    // Libraries that log through SLF4J go to the same output.
    Runtime.removeDefaultLoggers >>> consoleLogger(config) >+> Slf4jBridge.initialize
