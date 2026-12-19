// Start-up: rebuild the state in memory from the newest snapshot plus the newer segments.
//
// Encrypted lines (see LineCipher) are decrypted on the way. A line that can not be read is
// skipped only where a crash can leave one: the last line of a segment, cut off half-way.
// Anywhere else, or with a key id that is not configured, the start fails with a clear
// message instead: skipping would silently lose jobs.
package zstrawberries.store

import zio.*
import zio.json.*

object Replay:
  final case class Result(
      state: MemoryState,
      lastFile: Int,
      goodLines: Long,
      badLines: Long,
      encryptedLines: Long = 0
  )

  /** Why the log can not be replayed (a missing or wrong encryption key). */
  final class Unreadable(message: String) extends Exception(message)

  def run(files: SegmentFiles, keepFinished: Int,
      cipher: LineCipher = LineCipher.off): Task[Result] =
    for
      snapshots <- files.snapshotNumbers
      segments  <- files.segmentNumbers
      snapshot   = snapshots.lastOption // covers every segment with a number <= it
      newer      = segments.filter(n => snapshot.forall(n > _))
      paths      = snapshot.map(files.snapshot).toList ++ newer.map(files.segment)
      lastFile   = (segments ++ snapshots).maxOption.getOrElse(0)
      result    <- ZIO.attemptBlocking {
                     // Plain loop with local variables: it runs once, at start-up.
                     var state     = MemoryState.empty(keepFinished)
                     var good      = 0L
                     var bad       = 0L
                     var opened    = 0L
                     var cutSealed = 0L
                     var cutKey    = ""
                     paths.foreach { path =>
                       val segment = path.getFileName.toString.startsWith("segment-")
                       files.readLinesWithLast(path) { (line, last) =>
                         cipher.open(line) match
                           case Left(OpenError.Damaged(id)) if last && segment =>
                             bad += 1 // a half-written last line after a crash
                             cutSealed += 1
                             cutKey = id
                           case Left(problem) =>
                             throw Unreadable(s"${path.getFileName}: ${problem.message}")
                           case Right(text) =>
                             if LineCipher.isSealed(line) then opened += 1
                             text.fromJson[LogEntry] match
                               case Right(entry) =>
                                 state = LogEntry.applyTo(state, entry)
                                 good += 1
                               case Left(_) => bad += 1 // e.g. a half-written last line
                       }
                     }
                     // Only cut-off encrypted lines and not one good one: the key is wrong.
                     if cutSealed > 0 && opened == 0 then
                       throw Unreadable(OpenError.Damaged(cutKey).message)
                     Result(state, lastFile, good, bad, opened)
                   }
    yield result
