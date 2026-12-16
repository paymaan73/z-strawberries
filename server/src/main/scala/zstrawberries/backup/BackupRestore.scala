// Restore and verify of off-site backups (docs/backups.md). Runs in the command line tool,
// not in the server: `z-strawberries backups restore ID --to DIR` downloads a backup into
// a new data directory for a server to start from.
//
//   1. the manifest is read and its file list checked against its own checksum;
//   2. every file is downloaded into a temporary folder next to DIR, and its size and
//      SHA-256 compared with the manifest: one difference and nothing is restored;
//   3. every project's log is replayed with the encryption keys of this environment, so a
//      missing key shows now and not when the server starts (skip with --no-check);
//   4. the folder is renamed to DIR, which must not exist yet or be empty.
package zstrawberries.backup

import java.nio.file.{Files, Path, StandardCopyOption}
import zio.*
import zio.json.*
import zstrawberries.store.{LineCipher, Replay, SegmentFiles}

object BackupRestore:
  /** What a verify or restore found: the manifest and the jobs in every project. */
  final case class Report(manifest: BackupManifest, jobs: Map[String, Int])

  /** Finds a backup by id ("latest": the newest of `node`, else of any node) under the org. */
  def find(
      s3: S3Client,
      settings: S3Settings,
      org: String,
      id: String,
      node: Option[String]
  ): IO[String, String] =
    val base = s"${settings.prefix}/$org/"
    s3.list(base).mapError(OffsiteBackups.messageOf).flatMap { objects =>
      val manifests = objects.map(_.key).filter(_.endsWith("/manifest.json"))
        .filter(k => node.forall(n => k.startsWith(s"$base$n/")))
      val idOf = (k: String) => k.stripSuffix("/manifest.json").split('/').last
      val picked =
        if id == "latest" then manifests.sortBy(idOf).lastOption
        else manifests.find(k => idOf(k) == id)
      ZIO.fromOption(picked).orElseFail(
        if manifests.isEmpty then s"no complete backup under s3://${settings.bucket}/$base"
        else
          s"no complete backup '$id' under s3://${settings.bucket}/$base " +
            "(see: z-strawberries backups list)"
      )
    }

  def manifest(s3: S3Client, key: String): IO[String, BackupManifest] =
    for
      bytes <- s3.getBytes(key).mapError(OffsiteBackups.messageOf)
      m <- ZIO.fromEither(String(bytes, "UTF-8").fromJson[BackupManifest])
        .mapError(e => s"the manifest $key is damaged: $e")
      _ <- ZIO.when(m.format != BackupManifest.format)(
        ZIO.fail(s"backup format ${m.format} is not known to this version")
      )
      _ <- ZIO.when(BackupManifest.listSha256(m.files) != m.listSha256)(
        ZIO.fail(s"the manifest $key is damaged: its file list does not match its checksum")
      )
      _ <- ZIO.foreachDiscard(m.files)(f =>
        ZIO.when(!safe(f.path))(ZIO.fail(s"unsafe path in manifest: ${f.path}"))
      )
    yield m

  /** Downloads and checks a backup into `into` (an empty folder), then replays it. */
  def download(
      s3: S3Client,
      key: String,
      into: Path,
      cipher: LineCipher,
      check: Boolean
  ): IO[String, Report] =
    val base = key.stripSuffix("manifest.json")
    for
      m <- manifest(s3, key)
      _ <- ZIO.foreachParDiscard(m.files) { f =>
        val to = into.resolve(f.path)
        for
          _ <- ZIO.attemptBlocking(Files.createDirectories(to.getParent)).mapError(
            OffsiteBackups.messageOf
          )
          _    <- s3.download(s"${base}files/${f.path}", to).mapError(OffsiteBackups.messageOf)
          size <- ZIO.attemptBlocking(Files.size(to)).orDie
          sum  <- ZIO.attemptBlocking(BackupSource.sha256(to)).orDie
          _ <- ZIO.when(size != f.size || sum != f.sha256)(ZIO.fail(
            s"${f.path} is damaged: expected ${f.size} bytes " +
              s"with SHA-256 ${f.sha256.take(12)}..., " +
              s"got $size bytes with ${sum.take(12)}...; nothing was restored"
          ))
        yield ()
      }.withParallelism(4)
      jobs <- if check then replayAll(into, cipher) else ZIO.succeed(Map.empty[String, Int])
    yield Report(m, jobs)

  /** Restores into `target`, which must not exist or be empty. */
  def restore(
      s3: S3Client,
      key: String,
      target: Path,
      cipher: LineCipher,
      check: Boolean
  ): IO[String, Report] =
    for
      _ <- ZIO.attemptBlocking(Files.exists(target) && Files.list(target).iterator.hasNext).orDie
        .filterOrFail(!_)(s"$target is not empty: restore into a new folder")
      parent = target.toAbsolutePath.getParent
      temp <- ZIO.attemptBlocking {
        Files.createDirectories(parent)
        Files.createTempDirectory(parent, s".${target.getFileName}.restore-")
      }.mapError(OffsiteBackups.messageOf)
      report <- download(s3, key, temp, cipher, check)
        .tapError(_ => ZIO.attemptBlocking(BackupSource.clear(temp)).ignore)
      _ <- ZIO.attemptBlocking {
        Files.deleteIfExists(target)
        Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE)
      }.mapError(OffsiteBackups.messageOf)
    yield report

  /** Checks a backup without keeping it: download, checksums, replay; then deletes it. */
  def verify(s3: S3Client, key: String, cipher: LineCipher): IO[String, Report] =
    ZIO.acquireReleaseWith(
      ZIO.attemptBlocking(Files.createTempDirectory("zs-verify-")).mapError(
        OffsiteBackups.messageOf
      )
    )(dir =>
      ZIO.attemptBlocking(BackupSource.clear(dir)).ignore
    )(dir => download(s3, key, dir, cipher, check = true))

  // Replays the built-in project's log and every project's, as the server would.
  private def replayAll(dir: Path, cipher: LineCipher): IO[String, Map[String, Int]] =
    val projects =
      Option(dir.resolve("projects").toFile.listFiles).toList.flatten.filter(_.isDirectory)
        .map(f => f.getName -> f.toPath)
    ZIO.foreach(("default" -> dir) :: projects) { (name, path) =>
      Replay.run(SegmentFiles(path), Int.MaxValue, cipher).map(r => name -> r.state.jobs.size)
        .mapError(e => s"project $name can not be read: ${OffsiteBackups.messageOf(e)}")
    }.map(_.toMap)

  private def safe(path: String): Boolean =
    path.nonEmpty && !path.startsWith("/") && !path.contains("\\") &&
      !path.split('/').exists(p => p == ".." || p == "." || p.isEmpty)
