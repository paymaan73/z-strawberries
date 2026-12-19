// GET /backups and POST /backups: off-site backups to S3 (docs/backups.md). Node routes,
// behind the API keys like the rest of the API.
package zstrawberries.api

import zio.*
import zio.http.*
import zstrawberries.backup.OffsiteBackups
import zstrawberries.model.{OffsiteFailure, OffsiteStatus}

object OffsiteRoutes:
  private val notConfigured = OffsiteFailure.Refused(
    "off-site backups are not configured: set ZSTRAWBERRIES_BACKUP_S3_BUCKET " +
      "and the S3 credentials " +
      "(docs/backups.md)"
  )

  def routes(backups: Option[OffsiteBackups]): Routes[Any, Response] =
    Routes(
      Endpoints.offsiteStatus.implement(_ =>
        backups.fold(ZIO.succeed(OffsiteStatus(enabled = false)))(_.status)
      ),
      Endpoints.offsiteNow.implement(_ =>
        backups match
          case None => ZIO.fail(notConfigured)
          // A daemon fiber: a caller that hangs up does not cut the upload off half-way.
          case Some(b) =>
            b.now.forkDaemon.flatMap(_.join).mapError { message =>
              if message.contains("running already") then OffsiteFailure.Refused(message)
              else OffsiteFailure.Failed(message)
            }
      )
    )
