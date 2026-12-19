// The operations features a server starts with, read from the environment once: encryption
// at rest (docs/encryption.md), tracing and metrics export (docs/tracing.md) and off-site
// backups (docs/backups.md). A wrong setting stops the start with a clear message.
package zstrawberries

import java.nio.file.Path
import zio.*
import zstrawberries.backup.{BackupSource, OffsiteBackups, S3Settings}
import zstrawberries.store.{EncryptionKeys, LineCipher}
import zstrawberries.telemetry.Telemetry

final case class Ops(cipher: LineCipher, telemetry: Telemetry, s3: Option[S3Settings]):
  /** Off-site backups from `source`, when a bucket is configured. */
  def offsite(
      source: BackupSource,
      dataDir: String,
      org: String,
      node: String,
      mode: String
  ): UIO[Option[OffsiteBackups]] =
    ZIO.foreach(s3)(settings =>
      OffsiteBackups.make(
        settings,
        source,
        Path.of(dataDir),
        org,
        node,
        api.ApiDocs.version,
        mode,
        cipher.activeKeyId
      )
        .tap(_ =>
          ZIO.logInfo(s"off-site backups to ${settings.target}" +
            (if settings.everyMinutes > 0 then s" every ${settings.everyMinutes} min"
             else " on demand") +
            s", keeping ${settings.keep}")
        )
    )

object Ops:
  /** Reads the settings; the telemetry SDK is shut down (and flushed) with the scope. */
  def load(node: String): ZIO[Scope, IllegalArgumentException, Ops] =
    for
      cipher <- ZIO.fromEither(EncryptionKeys.fromEnv()).mapError(IllegalArgumentException(_))
      s3     <- ZIO.fromEither(S3Settings.fromEnv()).mapError(IllegalArgumentException(_))
      tel <-
        ZIO.acquireRelease(ZIO.succeed(Telemetry.fromEnv(api.ApiDocs.version, node)))(_.shutdown)
      _ <- ZIO.when(cipher.writes)(ZIO.logInfo(
        s"encryption at rest: on, new lines use key ${cipher.activeKeyId.getOrElse("?")}"
      ))
      _ <- ZIO.when(!cipher.writes && cipher.canRead)(ZIO.logInfo(
        "encryption at rest: off for new lines; encrypted old lines stay readable"
      ))
      _ <- ZIO.when(tel.enabled)(ZIO.logInfo("OpenTelemetry: on (tracing and metrics over OTLP)"))
    yield Ops(cipher, tel, s3)
