// `z-strawberries backups ...`: off-site backups to S3 (docs/backups.md).
//   backups [list]                     the server's backup settings and its backups
//   backups now                        back up now (on the server)
//   backups verify ID|latest           download a backup here and check it
//   backups restore ID|latest --to DIR rebuild a data directory from a backup
// verify and restore run on this computer, with the same S3_* and encryption variables as the
// server; they never touch a running server.
package zstrawberries.cli

import java.nio.file.Path
import zio.*
import zio.json.*
import zstrawberries.backup.{BackupRestore, S3Client, S3Settings}
import zstrawberries.model.{OffsiteBackup, OffsiteStatus}
import zstrawberries.store.EncryptionKeys

object BackupCli:
  def command(
      api: CliApi,
      words: List[String],
      o: Map[String, String],
      json: Boolean,
      flags: Set[String]
  ): IO[CliError, String] =
    words match
      case Nil | List("list") =>
        api.get("/backups").flatMap(t =>
          if json then ZIO.succeed(t) else api.as[OffsiteStatus](t).map(status)
        )
      case List("now") =>
        api.post("/backups").flatMap(t =>
          if json then ZIO.succeed(t) else api.as[OffsiteBackup](t).map(done)
        )
      case List("verify", id) =>
        local(o) { (s3, settings, cipher, org) =>
          for
            key    <- BackupRestore.find(s3, settings, org, id, o.get("node"))
            report <- BackupRestore.verify(s3, key, cipher)
          yield s"backup ${report.manifest.id} is intact: ${files(report)}\n${jobs(report)}"
        }
      case List("restore", id) =>
        o.get("to") match
          case None =>
            ZIO.fail(CliError("backups restore: give the new data directory with --to DIR", 2))
          case Some(to) =>
            local(o) { (s3, settings, cipher, org) =>
              for
                key <- BackupRestore.find(s3, settings, org, id, o.get("node"))
                report <-
                  BackupRestore.restore(s3, key, Path.of(to), cipher, check = !flags("no-check"))
              yield s"backup ${report.manifest.id} (node ${report.manifest.node}) " +
                s"restored into $to: " +
                s"${files(report)}\n${jobs(report)}\n" +
                s"Start a server with ZSTRAWBERRIES_DATA_DIR=$to " +
                "(and the same encryption keys)."
            }
      case _ =>
        ZIO.fail(CliError(
          "usage: backups [list] | backups now | backups verify ID|latest [--node N] | " +
            "backups restore ID|latest --to DIR [--node N] [--no-check]",
          2
        ))

  // verify and restore read the bucket themselves, with the server's environment variables.
  private def local(o: Map[String, String])(
      work: (S3Client, S3Settings, zstrawberries.store.LineCipher, String) => IO[String, String]
  ): IO[CliError, String] =
    for
      settings <- ZIO.fromEither(S3Settings.fromEnv()).mapError(CliError(_, 2))
        .someOrFail(CliError(
          "set ZSTRAWBERRIES_BACKUP_S3_BUCKET and the S3 credentials " +
            "(the same variables as the server; docs/backups.md)",
          2
        ))
      cipher <- ZIO.fromEither(EncryptionKeys.fromEnv()).mapError(CliError(_, 2))
      org = o.getOrElse("org", sys.env.getOrElse("ZSTRAWBERRIES_ORG", "default"))
      out <- work(S3Client.make(settings), settings, cipher, org).mapError(CliError(_, 1))
    yield out

  private def files(r: BackupRestore.Report): String =
    val bytes = r.manifest.files.map(_.size).sum
    s"${r.manifest.files.size} files, ${bytes / 1024} KB, every SHA-256 checked"

  private def jobs(r: BackupRestore.Report): String =
    if r.jobs.isEmpty then "log not replayed (--no-check)"
    else r.jobs.toList.sortBy(_._1).map((p, n) => s"  project $p: $n jobs").mkString("\n")

  private def time(ms: Long): String =
    java.time.Instant.ofEpochMilli(ms).toString.take(19).replace('T', ' ')

  private def done(b: OffsiteBackup): String =
    s"backup ${b.id} uploaded: ${b.files} files, ${b.bytes / 1024} KB"

  private def status(s: OffsiteStatus): String =
    if !s.enabled then
      "off-site backups are not configured (ZSTRAWBERRIES_BACKUP_S3_BUCKET; docs/backups.md)"
    else
      val schedule = if s.everyMinutes > 0 then s"every ${s.everyMinutes} min" else "on demand only"
      val head = List(
        s"target     ${s.target.getOrElse("")}",
        s"schedule   $schedule, keep ${s.keep}" + (if s.keepDays > 0 then
                                                     s", at most ${s.keepDays} days"
                                                   else ""),
        s"encrypted  ${if s.encrypted then "yes" else "no"}",
        s"last ok    ${s.lastSuccess.fold("never (since start)")(time)}" + (if s.running then
                                                                              " (one is running)"
                                                                            else "")
      ) ++ s.lastError.map(e => s"last error $e")
      val rows = s.backups.map(b =>
        List(
          b.id,
          time(b.createdAt),
          b.files.toString,
          s"${b.bytes / 1024} KB",
          if b.complete then "complete" else "incomplete"
        )
      )
      (head :+ "" :+ (if rows.isEmpty then "no backups yet"
                      else Table.render(List("ID", "TIME (UTC)", "FILES", "SIZE", "STATE"), rows)))
        .mkString("\n")
