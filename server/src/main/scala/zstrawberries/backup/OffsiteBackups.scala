// Off-site backups to S3 (docs/backups.md): on a schedule, on demand (POST /backups, the
// dashboard's Back up now, `z-strawberries backups now`), with retention.
//
// A backup is staged (see BackupSource), every file is checksummed (SHA-256) and uploaded,
// and the manifest, listing every file with its size and checksum, is uploaded last: a
// backup without a manifest is incomplete and is never restored. Keys:
//
//   <prefix>/<org>/<node>/<backup id>/files/<path in the data dir>
//   <prefix>/<org>/<node>/<backup id>/manifest.json
//
// Lines in the files are encrypted when encryption at rest is on, so backups are too.
package zstrawberries.backup

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import zio.*
import zio.json.*
import zio.metrics.*
import zstrawberries.model.{OffsiteBackup, OffsiteStatus}

/** The manifest of a backup. `listSha256` is the SHA-256 of the file list ("path size sha256"
  * lines), so a changed list is noticed as well as a changed file. */
final case class BackupManifest(
    format: Int,
    id: String,
    createdAt: Long,
    appVersion: String,
    org: String,
    node: String,
    mode: String,                    // "files" (a single server) or "states" (a cluster node)
    encryptionKeyId: Option[String], // the active key when it was made, if encryption was on
    files: List[BackupFile],
    listSha256: String
) derives JsonCodec

object BackupManifest:
  val format = 1

  def listSha256(files: List[BackupFile]): String =
    SigV4.hex(
      SigV4.sha256(files.map(f => s"${f.path} ${f.size} ${f.sha256}\n").mkString.getBytes(UTF_8))
    )

final class OffsiteBackups(
    settings: S3Settings,
    s3: S3Client,
    source: BackupSource,
    dataDir: Path,
    org: String,
    node: String,
    appVersion: String,
    mode: String,
    encryptionKeyId: Option[String],
    lock: Semaphore,
    last: Ref[(Option[Long], Option[String])] // last success, last error
):
  import OffsiteBackups.*

  /** Keys of this node's backups start with this. */
  val nodePrefix: String = s"${settings.prefix}/$org/$node/"

  /** Makes a backup now; fails with a message if one is running already. */
  def now: IO[String, OffsiteBackup] =
    lock.tryWithPermit(run.tapError(fail)).flatMap {
      case Some(backup) => ZIO.succeed(backup)
      case None         => ZIO.fail("a backup is running already")
    }

  def status: UIO[OffsiteStatus] =
    for
      busy    <- lock.available.map(_ == 0)
      outcome <- last.get
      list    <- backups.either
    yield OffsiteStatus(
      true,
      Some(settings.target),
      settings.everyMinutes,
      settings.keep,
      settings.keepDays,
      encryptionKeyId.isDefined,
      busy,
      outcome._1,
      outcome._2.orElse(list.left.toOption.map(e => s"could not list the backups: $e")),
      list.getOrElse(Nil)
    )

  /** This node's backups, newest first. */
  def backups: IO[String, List[OffsiteBackup]] =
    s3.list(nodePrefix).mapError(messageOf).map(objects =>
      OffsiteBackups.group(nodePrefix, node, objects)
    )

  /** Backs up every `everyMinutes` (nothing when 0), while `mayRun` (in a cluster: only the
    * node that leads the project list backs up, so there is one backup per period). */
  def schedule(mayRun: UIO[Boolean]): URIO[Any, Unit] =
    ZIO.when(settings.everyMinutes > 0)(
      (ZIO.sleep(settings.everyMinutes.minutes) *>
        ZIO.whenZIO(mayRun)(
          now.catchAll(e => ZIO.logWarning(s"scheduled backup failed: $e"))
        )).forever
    ).unit

  private def run: IO[String, OffsiteBackup] =
    val work =
      for
        start <- Clock.instant
        id    <- Random.nextIntBounded(1 << 16).map(n => f"${idFormat.format(start)}-$n%04x")
        stage = dataDir.resolve(BackupSource.stagingDir).resolve(id)
        result <- ZIO.acquireReleaseWith(ZIO.succeed(stage))(dir =>
          ZIO.attemptBlocking(BackupSource.clear(dir)).ignore
        )(dir => upload(id, start, dir))
        _   <- retention.catchAll(e => ZIO.logWarning(s"backup retention: $e"))
        end <- Clock.instant
        _   <- last.set((Some(end.toEpochMilli), None))
        _   <- lastSuccess.set(end.getEpochSecond.toDouble) *> lastBytes.set(result.bytes.toDouble)
        _ <- ZIO.logInfo(
          s"backup $id: ${result.files} files, ${result.bytes / 1024} KB to ${settings.target} " +
            s"in ${end.toEpochMilli - start.toEpochMilli} ms"
        )
      yield result
    work.mapError(messageOf)

  private def upload(id: String, start: Instant, dir: Path): Task[OffsiteBackup] =
    for
      _     <- ZIO.attemptBlocking(Files.createDirectories(dir))
      _     <- source.stage(dir)
      files <- ZIO.attemptBlocking(BackupSource.describe(dir))
      base = s"$nodePrefix$id/"
      _ <- ZIO.foreachParDiscard(files)(f =>
        s3.put(s"${base}files/${f.path}", dir.resolve(f.path), f.sha256)
      )
        .withParallelism(4)
      manifest = BackupManifest(
        BackupManifest.format,
        id,
        start.toEpochMilli,
        appVersion,
        org,
        node,
        mode,
        encryptionKeyId,
        files,
        BackupManifest.listSha256(files)
      )
      _ <- s3.putBytes(s"${base}manifest.json", manifest.toJsonPretty.getBytes(UTF_8))
    yield OffsiteBackup(
      id,
      node,
      start.toEpochMilli,
      files.size,
      files.map(_.size).sum,
      complete = true
    )

  // Keep the newest `keep` complete backups, none older than `keepDays` (but always the
  // newest), and drop incomplete ones older than a day (failed uploads).
  private def retention: Task[Unit] =
    for
      now     <- Clock.currentTime(java.util.concurrent.TimeUnit.MILLISECONDS)
      objects <- s3.list(nodePrefix)
      all    = OffsiteBackups.group(nodePrefix, node, objects)
      doomed = OffsiteBackups.expired(all, settings.keep, settings.keepDays, now)
      _ <- ZIO.foreachDiscard(doomed) { b =>
        val keys = objects.map(_.key).filter(_.startsWith(s"$nodePrefix${b.id}/"))
        ZIO.foreachParDiscard(keys)(s3.delete).withParallelism(4) *>
          ZIO.logInfo(s"backup ${b.id} deleted (retention)")
      }
    yield ()

  private def fail(message: String): UIO[Unit] =
    last.update((ok, _) => (ok, Some(message))) *> failures.increment *>
      ZIO.logWarning(s"backup to ${settings.target} failed: $message")

object OffsiteBackups:
  private val idFormat =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)
  private val lastSuccess = Metric.gauge("zstrawberries_backup_last_success_timestamp_seconds")
  private val lastBytes   = Metric.gauge("zstrawberries_backup_last_bytes")
  private val failures    = Metric.counter("zstrawberries_backup_failures_total")

  def make(
      settings: S3Settings,
      source: BackupSource,
      dataDir: Path,
      org: String,
      node: String,
      appVersion: String,
      mode: String,
      encryptionKeyId: Option[String]
  ): UIO[OffsiteBackups] =
    for
      lock <- Semaphore.make(1)
      last <- Ref.make((Option.empty[Long], Option.empty[String]))
    yield OffsiteBackups(
      settings,
      S3Client.make(settings),
      source,
      dataDir,
      org,
      node,
      appVersion,
      mode,
      encryptionKeyId,
      lock,
      last
    )

  def messageOf(e: Throwable): String = Option(e.getMessage).getOrElse(e.getClass.getSimpleName)

  /** The backup time from an id like 20261216T101500Z-3f2a. */
  def timeOf(id: String): Option[Long] =
    scala.util.Try(Instant.from(idFormat.parse(id.takeWhile(_ != '-'))).toEpochMilli).toOption

  /** The backups under `prefix` (one node's), newest first, from a listing. */
  def group(prefix: String, node: String, objects: List[S3Object]): List[OffsiteBackup] =
    objects.filter(_.key.startsWith(prefix)).groupBy(_.key.drop(prefix.length).takeWhile(_ != '/'))
      .toList.flatMap { (id, items) =>
        timeOf(id).map { at =>
          val files = items.filter(_.key.contains("/files/"))
          OffsiteBackup(
            id,
            node,
            at,
            files.size,
            files.map(_.size).sum,
            items.exists(_.key.endsWith("/manifest.json"))
          )
        }
      }.sortBy(_.id)(Ordering[String].reverse) // ids start with the time

  /** The backups retention deletes. */
  def expired(all: List[OffsiteBackup], keep: Int, keepDays: Int, now: Long): List[OffsiteBackup] =
    val day             = 24L * 3600 * 1000
    val (done, partial) = all.partition(_.complete)
    val newest          = done.headOption.toList
    val tooMany         = done.drop(keep)
    val tooOld = if keepDays <= 0 then Nil else done.filter(_.createdAt < now - keepDays * day)
    val stale  = partial.filter(_.createdAt < now - day)
    (tooMany ++ tooOld).distinct.filterNot(newest.contains) ++ stale
