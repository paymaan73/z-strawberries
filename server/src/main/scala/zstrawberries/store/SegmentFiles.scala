// The files of the log in the data dir: segment-000001.log, snapshot-000004.jsonl, ...
package zstrawberries.store

import java.io.FileOutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardCopyOption}
import scala.jdk.CollectionConverters.*
import zio.*

/** One open segment file that we append to. */
final class OpenSegment(val number: Int, val path: Path):
  private val out = FileOutputStream(path.toFile, true) // true = append

  /** Appends the lines and forces them to the disk (fsync) before returning. */
  def appendAndSync(text: String): Unit =
    out.write(text.getBytes(UTF_8))
    out.getChannel.force(false)

  def size: Long   = out.getChannel.size
  def close(): Unit = out.close()

final class SegmentFiles(dir: Path):
  def segment(n: Int): Path  = dir.resolve(f"segment-$n%06d.log")
  def snapshot(n: Int): Path = dir.resolve(f"snapshot-$n%06d.jsonl")

  def segmentNumbers: Task[List[Int]]  = numbers("segment-", ".log")
  def snapshotNumbers: Task[List[Int]] = numbers("snapshot-", ".jsonl")

  def open(n: Int): Task[OpenSegment] = ZIO.attemptBlocking(OpenSegment(n, segment(n)))

  /** Reads a file line by line (plain blocking code); `use` gets every line. */
  def readLines(path: Path)(use: String => Unit): Unit =
    val lines = Files.lines(path, UTF_8)
    try lines.forEach(line => use(line))
    finally lines.close()

  /** Like readLines, and also tells `use` whether a line is the file's last one. */
  def readLinesWithLast(path: Path)(use: (String, Boolean) => Unit): Unit =
    val in = Files.newBufferedReader(path, UTF_8)
    try
      var line = in.readLine()
      while line != null do
        val next = in.readLine()
        use(line, next == null)
        line = next
    finally in.close()

  /** Writes a whole file safely: first to a temp file, then an atomic rename. */
  def writeAtomically(path: Path, lines: Iterator[String]): Task[Unit] =
    ZIO.attemptBlocking {
      val tmp = path.resolveSibling(s"${path.getFileName}.tmp")
      val out = FileOutputStream(tmp.toFile)
      try
        lines.foreach(line => out.write((line + "\n").getBytes(UTF_8)))
        out.getChannel.force(false)
      finally out.close()
      Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE)
    }.unit

  def deleteFile(path: Path): Task[Unit] = ZIO.attemptBlocking(Files.deleteIfExists(path)).unit

  private def numbers(prefix: String, suffix: String): Task[List[Int]] =
    ZIO.attemptBlocking {
      Files.createDirectories(dir)
      Files.list(dir).iterator.asScala.toList
        .map(_.getFileName.toString)
        .filter(name => name.startsWith(prefix) && name.endsWith(suffix))
        .map(name => name.drop(prefix.length).dropRight(suffix.length).toInt)
        .sorted
    }
