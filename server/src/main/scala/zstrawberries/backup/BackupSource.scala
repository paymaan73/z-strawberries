// What a backup contains, laid out as a single-server data directory, so a restore is a
// data directory a server starts from as is:
//
//   segment-*.log, snapshot-*.jsonl         the built-in project's log
//   projects.json                           the list of projects
//   projects/<name>/segment-*.log, ...      every other project's log
//
// A single server backs up its own files. Closed segments and snapshots never change, so
// they are hard-linked into a staging folder (no copy, and a compaction that deletes them
// meanwhile does no harm); the segment being written is copied up to its last full line.
// If a compaction removes a file before it was linked, staging starts over.
//
// A cluster node writes each project's replicated state as one snapshot instead: its Raft
// files are not a data directory and can not be copied safely while it runs.
package zstrawberries.backup

import java.io.{FileInputStream, FileOutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, NoSuchFileException, Path, StandardCopyOption}
import java.security.MessageDigest
import scala.jdk.CollectionConverters.*
import zio.*
import zio.json.*
import zstrawberries.engine.Projects
import zstrawberries.store.{LineCipher, LogEntry, MemoryState}

/** One file of a backup: its path in the data directory, size and SHA-256 (hex). */
final case class BackupFile(path: String, size: Long, sha256: String) derives JsonCodec

trait BackupSource:
  /** Fills the empty folder `into` with the files of a backup. */
  def stage(into: Path): Task[Unit]

object BackupSource:
  /** The files of a single server's data directory. */
  final class DataDir(dataDir: Path) extends BackupSource:
    def stage(into: Path): Task[Unit] =
      ZIO.attemptBlocking(copyAll(dataDir, into))
        .retry(
          Schedule.recurs(5) && Schedule.recurWhile[Throwable](_.isInstanceOf[NoSuchFileException])
        )
        .tapError(_ => ZIO.attemptBlocking(clear(into)).ignore)

  /** A cluster node: every project's state as a snapshot, and the project list. `states`
    * gives (project name, its state); `projects` is projects.json. */
  final class States(
      states: UIO[List[(String, MemoryState)]],
      projects: UIO[Projects.Saved],
      cipher: LineCipher
  ) extends BackupSource:
    def stage(into: Path): Task[Unit] =
      for
        all   <- states
        saved <- projects
        _ <- ZIO.attemptBlocking {
          all.foreach { (name, state) =>
            val dir =
              if name == Projects.builtInName then into else into.resolve("projects").resolve(name)
            Files.createDirectories(dir)
            val lines = LogEntry.fromState(state).map(e => cipher.seal(e.toJson))
            Files.write(dir.resolve("snapshot-000001.jsonl"), lines.toList.asJava, UTF_8)
          }
          Files.writeString(
            Projects.fileOf(into),
            saved.copy(clusterVersion = 0).toJsonPretty,
            UTF_8
          )
        }
      yield ()

  /** Name and folder of the staging area inside the data directory (same disk: links work). */
  val stagingDir = ".backup-staging"

  private def logName(name: String) =
    (name.startsWith("segment-") && name.endsWith(".log")) ||
      (name.startsWith("snapshot-") && name.endsWith(".jsonl"))

  // Every file of the data dir except the staging area, temp files and Raft storage.
  private def copyAll(from: Path, to: Path): Unit =
    clear(to)
    Files.createDirectories(to)
    val dirs = Files.walk(from).iterator.asScala.toList.filter(Files.isDirectory(_))
      .filterNot(d =>
        from.relativize(d).iterator.asScala.exists(p =>
          p.toString == stagingDir || p.toString == "raft"
        )
      )
    dirs.foreach { dir =>
      val files    = Files.list(dir).iterator.asScala.toList.filter(Files.isRegularFile(_))
      val names    = files.map(_.getFileName.toString)
      val segments = names.filter(n => n.startsWith("segment-") && n.endsWith(".log")).sorted
      val target   = to.resolve(from.relativize(dir).toString)
      Files.createDirectories(target)
      files.sortBy(_.getFileName.toString).foreach { file =>
        val name = file.getFileName.toString
        if !name.endsWith(".tmp") then
          if segments.lastOption.contains(name) then copyFullLines(file, target.resolve(name))
          else if logName(name) then link(file, target.resolve(name))
          else Files.copy(file, target.resolve(name), StandardCopyOption.REPLACE_EXISTING)
      }
    }

  // Closed segments and snapshots never change: a hard link is a free, stable copy.
  private def link(file: Path, to: Path): Unit =
    try Files.createLink(to, file)
    catch
      case _: UnsupportedOperationException | _: java.io.IOException if Files.exists(file) =>
        Files.copy(file, to, StandardCopyOption.REPLACE_EXISTING)

  // The segment being written: up to its last newline, so no half-written line is copied.
  private def copyFullLines(file: Path, to: Path): Unit =
    val in = FileInputStream(file.toFile)
    try
      val channel = in.getChannel
      val size    = channel.size
      var end     = size
      val one     = java.nio.ByteBuffer.allocate(1)
      var found   = false
      while end > 0 && !found do
        one.clear()
        channel.read(one, end - 1)
        if one.get(0) == '\n'.toByte then found = true else end -= 1
      val out = FileOutputStream(to.toFile)
      try channel.transferTo(0, end, out.getChannel)
      finally out.close()
    finally in.close()

  /** Deletes a folder and everything in it (nothing if it is not there). */
  def clear(dir: Path): Unit =
    if Files.exists(dir) then
      Files.walk(dir).iterator.asScala.toList.reverse.foreach(Files.deleteIfExists)

  /** The files under `dir` with their sizes and checksums, by path. */
  def describe(dir: Path): List[BackupFile] =
    Files.walk(dir).iterator.asScala.toList.filter(Files.isRegularFile(_)).map { file =>
      BackupFile(
        dir.relativize(file).iterator.asScala.mkString("/"),
        Files.size(file),
        sha256(file)
      )
    }.sortBy(_.path)

  def sha256(file: Path): String =
    val digest = MessageDigest.getInstance("SHA-256")
    val in     = FileInputStream(file.toFile)
    try
      val buffer = new Array[Byte](1 << 16)
      var n      = in.read(buffer)
      while n > 0 do
        digest.update(buffer, 0, n)
        n = in.read(buffer)
    finally in.close()
    zstrawberries.backup.SigV4.hex(digest.digest())
