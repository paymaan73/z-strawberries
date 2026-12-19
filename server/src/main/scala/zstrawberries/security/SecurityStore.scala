// Where the access control state is kept. A single server keeps it in <data dir>/security:
// state.json (a snapshot) and changes.log (one JSON line per change since, audit records with
// their hashes as written). On start the snapshot is read, every line after it applied, and
// the audit chain checked: a changed record is reported (GET /audit/verify, the server log),
// never silently repaired. With encryption at rest on, every line and the snapshot are
// written encrypted like the job log (docs/encryption.md); plain ones stay readable. A cluster
// keeps it in the meta Raft group (ClusterSecurity).
package zstrawberries.security

import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardCopyOption, StandardOpenOption}
import zio.*
import zio.json.*
import zstrawberries.model.{ApiError, AuditRecord}
import zstrawberries.store.{LineCipher, OpenError}

trait SecurityStore:
  /** The state as this node knows it now. */
  def state: UIO[SecurityState]

  /** Commits a change; when it succeeds, `state` already shows it. */
  def change(c: SecurityChange): IO[ApiError, Unit]

  /** Adds audit entries to the chain. */
  def audit(entries: Chunk[AuditRecord]): Task[Unit]

/** One line of changes.log. */
enum SecurityLine derives JsonCodec:
  case Changed(change: SecurityChange)
  case Audited(record: AuditRecord)

final class FileSecurityStore private (dir: Path, ref: Ref[SecurityState], lock: Semaphore,
    lines: Ref[Int], compactAfter: Int, cipher: LineCipher) extends SecurityStore:
  import FileSecurityStore.*

  def state: UIO[SecurityState] = ref.get

  def change(c: SecurityChange): IO[ApiError, Unit] =
    c match
      case SecurityChange.AuditAppended(entries) => audit(Chunk.fromIterable(entries)).orDie
      case other =>
        lock.withPermit(write(List(SecurityLine.Changed(other)))(s =>
          SecurityState.applyChange(s, other))).orDie

  def audit(entries: Chunk[AuditRecord]): Task[Unit] =
    ZIO.when(entries.nonEmpty)(lock.withPermit {
      ref.get.flatMap { before =>
        val after = entries.foldLeft(before)(SecurityState.append)
        val added = after.audit.takeRight(entries.size).filter(_.seq >= before.nextSeq)
        write(added.toList.map(SecurityLine.Audited(_)))(_ => after)
      }
    }).unit

  // Appends the lines (and forces them to disk) before the new state is shown.
  private def write(next: List[SecurityLine])(update: SecurityState => SecurityState): Task[Unit] =
    for
      _ <- ZIO.attemptBlocking(append(dir.resolve(changesFile),
             next.map(l => cipher.seal(l.toJson))))
      s <- ref.updateAndGet(update)
      n <- lines.updateAndGet(_ + next.size)
      _ <- ZIO.when(n >= compactAfter)(compact(s))
    yield ()

  // A snapshot replaces the lines so far: written aside, then moved in one step.
  private def compact(s: SecurityState): Task[Unit] =
    ZIO.attemptBlocking {
      val tmp = dir.resolve(s"$stateFile.tmp")
      Files.writeString(tmp, cipher.seal(s.toJson), UTF_8)
      force(tmp)
      Files.move(tmp, dir.resolve(stateFile), StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING)
      Files.write(dir.resolve(changesFile), Array.emptyByteArray)
    } *> lines.set(0)

object FileSecurityStore:
  val stateFile   = "state.json"
  val changesFile = "changes.log"

  def make(dataDir: String, compactAfter: Int = 5000, cipher: LineCipher = LineCipher.off)
      : Task[FileSecurityStore] =
    for
      dir   <- ZIO.attemptBlocking(Files.createDirectories(Paths.get(dataDir, "security")))
      read  <- ZIO.attemptBlocking(load(dir, cipher))
      (s, n, cut) = read
      _     <- ZIO.when(cut)(ZIO.attemptBlocking(dropLastLine(dir.resolve(changesFile))) *>
                 ZIO.logWarning("security store: dropped a cut last line (a crash while writing)"))
      _     <- ZIO.foreachDiscard(s.problem)(p =>
                 ZIO.logError(s"audit log: the hash chain is broken: $p (see GET /audit/verify)"))
      ref   <- Ref.make(s)
      lock  <- Semaphore.make(1)
      lines <- Ref.make(n)
    yield FileSecurityStore(dir, ref, lock, lines, compactAfter, cipher)

  /** The state on disk, the number of lines after the snapshot, and whether the last line
    * was cut. */
  def load(dir: Path, cipher: LineCipher = LineCipher.off): (SecurityState, Int, Boolean) =
    val snap = dir.resolve(stateFile)
    // A missing key stops the start, as for the job log: nothing is skipped silently.
    def opened(text: String, where: String): Either[OpenError, String] =
      cipher.open(text.trim) match
        case Left(e @ OpenError.UnknownKey(_)) =>
          throw IllegalStateException(s"$where: ${e.message}")
        case other => other
    val base =
      if !Files.exists(snap) then SecurityState.empty
      else opened(Files.readString(snap, UTF_8), snap.toString)
        .fold(e => throw IllegalStateException(s"$snap: ${e.message}"), identity)
        .fromJson[SecurityState] match
        case Right(s) => s.copy(problem = s.verify.problem)
        case Left(e)  => throw IllegalStateException(s"$snap is not readable: $e")
    val file = dir.resolve(changesFile)
    val text =
      if Files.exists(file) then Files.readAllLines(file, UTF_8).toArray.toList.map(_.toString)
      else Nil
    val kept = text.filter(_.trim.nonEmpty)
    def read(line: String, i: Int): Either[String, SecurityLine] =
      opened(line, s"${file.getFileName} line ${i + 1}").left.map(_.message)
        .flatMap(_.fromJson[SecurityLine])
    val state = kept.zipWithIndex.foldLeft(base) { case (s, (line, i)) =>
      read(line, i) match
        case Right(SecurityLine.Changed(c)) => SecurityState.applyChange(s, c)
        case Right(SecurityLine.Audited(r)) => SecurityState.restore(s, r)
        // A crash while writing can leave a cut last line; anything else is a changed file.
        case Left(_) if i == kept.size - 1  => s
        case Left(e) => s.copy(problem = s.problem.orElse(Some(s"line ${i + 1} is unreadable: $e")))
    }
    val cut = kept.nonEmpty && read(kept.last, kept.size - 1).isLeft
    (state, if cut then kept.size - 1 else kept.size, cut)

  // Rewritten aside and moved in one step, so a crash leaves the old or the new file.
  private def dropLastLine(file: Path): Unit =
    val lines =
      Files.readAllLines(file, UTF_8).toArray.toList.map(_.toString).filter(_.trim.nonEmpty)
    val tmp   = file.resolveSibling(s"$changesFile.tmp")
    Files.writeString(tmp, lines.dropRight(1).map(_ + "\n").mkString, UTF_8)
    force(tmp)
    Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)

  private def append(file: Path, lines: List[String]): Unit =
    val ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
      StandardOpenOption.APPEND)
    try
      ch.write(java.nio.ByteBuffer.wrap(lines.map(_ + "\n").mkString.getBytes(UTF_8)))
      ch.force(false)
    finally ch.close()

  private def force(file: Path): Unit =
    val ch = FileChannel.open(file, StandardOpenOption.WRITE)
    try ch.force(true) finally ch.close()
